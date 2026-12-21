import { Injectable, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { TelegramClient } from 'telegram';
import { StringSession } from 'telegram/sessions';
import { LoggerService } from '../common/logger.service';
import { ChannelPoolService } from './channel-pool.service';
import {
  TRENDING_BUDGET_MS,
  TRENDING_SNAPSHOT_TTL_MS,
  TRENDING_TOP_LIMIT,
  isTrendingSnapshotFresh
} from './trending';
import {
  buildTrendingSnapshot,
  isDeadlineError,
  runBeforeDeadline
} from './trending-builder';

export interface TrendingSnapshotMeta {
  lastRunAt: number | null;
  windowStart: string | null;
  channelsScanned: number;
  messagesScanned: number;
  titlesFound: number;
  budgetMs: number;
}

export interface TrendingSnapshotRow {
  workId: string;
  titleFa: string | null;
  titleEn: string | null;
  year: number | null;
  kind: string | null;
  score: number;
  mentionCount: number;
  channelCount: number;
  sampleLinks: string[];
  ambiguousTitle: boolean;
}

export interface TrendingSnapshot {
  meta: TrendingSnapshotMeta;
  rows: TrendingSnapshotRow[];
}

interface SocksProxyConfig {
  ip: string;
  port: number;
  socksType: 4 | 5;
}

function parseSocksProxy(proxyUrl: string | undefined): SocksProxyConfig | undefined {
  const raw = String(proxyUrl ?? '').trim();
  if (!raw) return undefined;
  const parsed = new URL(raw);
  const protocol = parsed.protocol.toLowerCase();
  if (protocol !== 'socks5:' && protocol !== 'socks4:') {
    throw new Error(`Unsupported SOCKS_PROXY protocol: ${parsed.protocol}`);
  }
  const port = Number(parsed.port || 1080);
  if (!Number.isFinite(port) || port <= 0) {
    throw new Error('Invalid SOCKS_PROXY port');
  }
  return {
    ip: parsed.hostname,
    port,
    socksType: protocol === 'socks4:' ? 4 : 5
  };
}

@Injectable()
export class TrendingService implements OnModuleDestroy {
  private client: TelegramClient | null = null;
  private clientPromise: Promise<TelegramClient> | null = null;
  private buildInFlight: Promise<TrendingSnapshot | null> | null = null;

  constructor(
    private readonly config: ConfigService,
    private readonly logger: LoggerService,
    private readonly channelPoolService: ChannelPoolService
  ) {}

  async onModuleDestroy(): Promise<void> {
    this.clientPromise = null;
    if (this.client) {
      try {
        await this.client.disconnect();
      } catch {
        // ignore shutdown cleanup failures
      }
      this.client = null;
    }
  }

  private async getQuery(): Promise<(sql: string, params?: unknown[]) => Promise<any[]>> {
    const dataSource = await this.channelPoolService.getDataSource();
    return (sql: string, params: unknown[] = []) => dataSource.query(sql, params);
  }

  private async ensureClient(deadlineAt: number): Promise<TelegramClient> {
    if (this.client) return this.client;
    if (this.clientPromise) return this.clientPromise;
    const promise = this.createClient(deadlineAt);
    this.clientPromise = promise;
    try {
      const client = await promise;
      this.client = client;
      return client;
    } finally {
      if (this.clientPromise === promise) this.clientPromise = null;
    }
  }

  private async createClient(deadlineAt: number): Promise<TelegramClient> {
    const apiId = Number(this.config.get<number>('apiId') || 0);
    const apiHash = this.config.get<string>('apiHash') || '';
    const sessionString = this.config.get<string>('sessionString') || '';
    if (!apiId || !apiHash || !sessionString) {
      throw new Error('Missing API_ID / API_HASH / SESSION_STRING for trending builder');
    }
    const proxy = parseSocksProxy(process.env.SOCKS_PROXY);
    const client = new TelegramClient(new StringSession(sessionString), apiId, apiHash, {
      connectionRetries: 3,
      // GramJS counts total attempts, so 1 means no retries.
      requestRetries: 1,
      floodSleepThreshold: 0,
      ...(proxy ? { proxy } : {})
    });
    try {
      await runBeforeDeadline('trending_connect', deadlineAt, () => client.connect());
      const authorized = await runBeforeDeadline(
        'trending_check_authorization',
        deadlineAt,
        () => client.checkAuthorization()
      );
      if (!authorized) {
        throw new Error('SESSION_STRING is not authorized for trending builder');
      }
      return client;
    } catch (err) {
      client.disconnect().catch(() => undefined);
      throw err;
    }
  }

  private parseJsonArray(raw: unknown): string[] {
    let value = raw;
    if (typeof value === 'string') {
      try {
        value = JSON.parse(value);
      } catch {
        return [];
      }
    }
    if (!Array.isArray(value)) return [];
    return value
      .filter((item): item is string => typeof item === 'string')
      .map((item) => item.trim())
      .filter(Boolean);
  }

  public async getSnapshot(): Promise<TrendingSnapshot | null> {
    try {
      const query = await this.getQuery();
      const metaRows = await query(
        `SELECT last_run_at, window_start, channels_scanned, messages_scanned,
                titles_found, budget_ms
           FROM trending_meta
          WHERE id = 1
          LIMIT 1`
      );
      const metaRow = Array.isArray(metaRows) ? metaRows[0] : null;
      if (!metaRow) return null;
      const windowStart = metaRow.window_start instanceof Date
        ? metaRow.window_start.toISOString()
        : (metaRow.window_start ? String(metaRow.window_start) : null);
      const lastRunAt = metaRow.last_run_at instanceof Date
        ? metaRow.last_run_at.getTime()
        : (metaRow.last_run_at ? Date.parse(String(metaRow.last_run_at)) : null);
      const meta: TrendingSnapshotMeta = {
        lastRunAt: lastRunAt !== null && Number.isFinite(lastRunAt) ? lastRunAt : null,
        windowStart,
        channelsScanned: Number(metaRow.channels_scanned || 0),
        messagesScanned: Number(metaRow.messages_scanned || 0),
        titlesFound: Number(metaRow.titles_found || 0),
        budgetMs: Number(metaRow.budget_ms || TRENDING_BUDGET_MS)
      };

      let rows: any[] = [];
      if (windowStart) {
        rows = await query(
          `SELECT tw.work_id, tw.score, tw.mention_count, tw.channel_count,
                  tw.sample_links, tw.ambiguous_title, tw.computed_at,
                  mw.title_fa, mw.title_en, mw.release_year, mw.kind
             FROM trending_work tw
             JOIN media_work mw ON mw.id = tw.work_id
            WHERE tw.window_start = $1::timestamptz
            ORDER BY tw.score DESC,
                     tw.channel_count DESC,
                     tw.mention_count DESC,
                     tw.work_id ASC
            LIMIT $2`,
          [windowStart, TRENDING_TOP_LIMIT]
        );
      }
      return {
        meta,
        rows: (Array.isArray(rows) ? rows : []).map((row) => {
          const yearRaw = row.release_year;
          const year = yearRaw !== null && yearRaw !== undefined && Number.isFinite(Number(yearRaw))
            ? Number(yearRaw)
            : null;
          return {
            workId: String(row.work_id),
            titleFa: row.title_fa ?? null,
            titleEn: row.title_en ?? null,
            year,
            kind: row.kind ?? null,
            score: Number(row.score || 0),
            mentionCount: Number(row.mention_count || 0),
            channelCount: Number(row.channel_count || 0),
            sampleLinks: this.parseJsonArray(row.sample_links),
            ambiguousTitle: row.ambiguous_title === true
          };
        })
      };
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Trending snapshot read failed', { error: message });
      return null;
    }
  }

  public async buildSnapshot(options: {
    mode?: 'animation' | 'general';
    budgetMs?: number;
  } = {}): Promise<TrendingSnapshot | null> {
    if (this.buildInFlight) return this.buildInFlight;
    let run: Promise<TrendingSnapshot | null>;
    run = this.buildSnapshotInternal(options).finally(() => {
      if (this.buildInFlight === run) this.buildInFlight = null;
    });
    this.buildInFlight = run;
    return run;
  }

  private async buildSnapshotInternal(options: {
    mode?: 'animation' | 'general';
    budgetMs?: number;
  } = {}): Promise<TrendingSnapshot | null> {
    const startedAt = Date.now();
    const requestedBudget = Math.max(
      1,
      Math.min(TRENDING_BUDGET_MS, Number(options.budgetMs ?? TRENDING_BUDGET_MS) || TRENDING_BUDGET_MS)
    );
    const deadlineAt = startedAt + requestedBudget;
    const query = await runBeforeDeadline(
      'trending_db_init',
      deadlineAt,
      () => this.getQuery()
    );
    const client = await this.ensureClient(deadlineAt);
    if (Date.now() >= deadlineAt) {
      this.logger.warn('Trending snapshot build budget exhausted before scan');
      return null;
    }
    const remainingBudget = Math.max(1, Math.min(TRENDING_BUDGET_MS, deadlineAt - Date.now()));
    const result = await buildTrendingSnapshot({
      query,
      invoke: (request) => client.invoke(request),
      mode: options.mode || 'general',
      budgetMs: remainingBudget,
      logger: this.logger
    });
    this.logger.log('Trending snapshot built', {
      channelsScanned: result.channelsScanned,
      messagesScanned: result.messagesScanned,
      titlesFound: result.titlesFound,
      guardRejected: result.guardRejected,
      markerRejected: result.markerRejected,
      trendUnannouncedRejected: result.trendUnannouncedRejected,
      droppedGenericWorks: result.droppedGenericWorks,
      collapsedTitles: result.collapsedTitles,
      collapsedWorks: result.collapsedWorks,
      collapsedGenericWorks: result.collapsedGenericWorks,
      timedOut: result.timedOut,
      elapsedMs: result.elapsedMs
    });
    try {
      return await runBeforeDeadline(
        'trending_snapshot_read',
        deadlineAt,
        () => this.getSnapshot()
      );
    } catch (err) {
      if (isDeadlineError(err) || Date.now() >= deadlineAt) {
        this.logger.warn('Trending snapshot read timed out after build', {
          error: err instanceof Error ? err.message : String(err)
        });
        return null;
      }
      throw err;
    }
  }

  public async getFreshSnapshot(options: {
    mode?: 'animation' | 'general';
    maxAgeMs?: number;
    budgetMs?: number;
    now?: number;
  } = {}): Promise<TrendingSnapshot | null> {
    const maxAgeMs = Math.max(0, Number(options.maxAgeMs ?? TRENDING_SNAPSHOT_TTL_MS) || 0);
    const budgetMs = Math.max(
      1,
      Math.min(TRENDING_BUDGET_MS, Number(options.budgetMs ?? TRENDING_BUDGET_MS) || TRENDING_BUDGET_MS)
    );
    const deadlineAt = Date.now() + budgetMs;
    let snapshot: TrendingSnapshot | null = null;
    try {
      snapshot = await runBeforeDeadline(
        'trending_snapshot_read',
        deadlineAt,
        () => this.getSnapshot()
      );
    } catch (err) {
      this.logger.warn('Initial trending snapshot read failed', {
        error: err instanceof Error ? err.message : String(err)
      });
      snapshot = null;
    }
    if (snapshot && isTrendingSnapshotFresh(snapshot.meta.lastRunAt, options.now ?? Date.now(), maxAgeMs)) {
      return snapshot;
    }
    if (this.buildInFlight) return this.buildInFlight;
    const remainingMs = deadlineAt - Date.now();
    if (remainingMs <= 0) return snapshot ?? null;
    return this.buildSnapshot({
      mode: options.mode,
      budgetMs: remainingMs
    });
  }

  public async getSampleLinksForWork(workId: unknown, limit = 5): Promise<string[]> {
    if (workId === null || workId === undefined || String(workId).trim() === '') return [];
    try {
      const query = await this.getQuery();
      const metaRows = await query(
        `SELECT window_start FROM trending_meta WHERE id = 1 LIMIT 1`
      );
      const metaRow = Array.isArray(metaRows) ? metaRows[0] : null;
      let rows: any[] = [];
      if (metaRow?.window_start) {
        rows = await query(
          `SELECT sample_links
             FROM trending_work
            WHERE work_id = $1::bigint
              AND window_start = $2::timestamptz
            LIMIT 1`,
          [String(workId), metaRow.window_start]
        );
      } else {
        rows = await query(
          `SELECT sample_links
             FROM trending_work
            WHERE work_id = $1::bigint
            ORDER BY computed_at DESC
            LIMIT 1`,
          [String(workId)]
        );
      }
      const sample = Array.isArray(rows) ? rows[0]?.sample_links : null;
      return this.parseJsonArray(sample).slice(0, Math.max(0, Math.floor(Number(limit) || 0)));
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Trending sample link lookup failed', { workId: String(workId), error: message });
      return [];
    }
  }
}
