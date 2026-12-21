import { Injectable, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { DataSource } from 'typeorm';
import { Api } from 'telegram';
import bigInt from 'big-integer';
import { LoggerService } from '../common/logger.service';
import { createCatalogDataSource } from '../database/catalog-data-source';
import { ChannelTag, classifyChannelTags, computeChannelPriority, desiredPoolTags } from '../catalog/channel-tags';
import { extractInviteLinksFromEntities, extractInviteLinksFromText, inviteHashFromLink } from '../catalog/channel-candidates';
import { normalizeFa } from './persian-text';
import { evaluateTitleSpecificity } from '../catalog/title-specificity';
import {
  CatalogMatchScore,
  CatalogSearchPlan,
  catalogMatchFieldsFromMediaMetadata,
  catalogMatchScoreForFields,
  findNovelAliasCandidate
} from './catalog-search-plan';

/**
 * Default total RPC budget per pool discovery run: 16 search requests
 * (8 channels x 2 seeds) plus 2 channel-description lookups.
 */
export const DEFAULT_CHANNEL_POOL_REQUEST_LIMIT = 18;
export const DEFAULT_CHANNEL_POOL_MAX_CHANNELS = 12;
export const INCREMENTAL_CHANNEL_POOL_MAX_CHANNELS = 4;
export const INCREMENTAL_CHANNEL_POOL_MAX_REQUESTS = 8;

const MAX_DESCRIPTION_LOOKUPS = 2;
const POOL_SEARCH_LIMIT = 20;

const POOL_SCAN_STOP_WORDS = new Set([
  'فیلم', 'سریال', 'انیمیشن', 'انیمه', 'کارتون', 'برنامه', 'شو', 'دانلود',
  'دوبله', 'زیرنویس', 'رایگان', 'کامل', 'نسخه', 'قسمت', 'فصل',
  'movie', 'movies', 'film', 'films', 'series', 'serie', 'anime', 'animation',
  'cartoon', 'cartoons', 'show', 'download', 'free', 'complete', 'full', 'version',
  'the', 'and', 'of', 'for', 'with', 'from', 'this', 'that', 'into', 'onto',
  'و', 'در', 'از', 'به', 'با', 'که', 'برای', 'این', 'آن'
]);

export function mostDistinctiveTitleWord(title: unknown): string | null {
  const raw = String(title ?? '').trim();
  if (!raw) return null;
  const isPersian = /[\u0600-\u06FF\u0750-\u077F\u08A0-\u08FF]/.test(raw);
  const normalized = isPersian
    ? normalizeFa(raw)
    : raw.normalize('NFKC').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
  const tokens = normalized.split(/\s+/).filter(Boolean);
  let best: string | null = null;
  for (const token of tokens) {
    if (POOL_SCAN_STOP_WORDS.has(token)) continue;
    if (Array.from(token).length < 4) continue;
    if (!best || Array.from(token).length > Array.from(best).length) best = token;
  }
  return best;
}

export function buildPoolScanSeeds(plan: CatalogSearchPlan): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  const clean = (value: unknown): string => String(value ?? '').trim().replace(/\s+/g, ' ');
  const add = (value: unknown): void => {
    const text = clean(value);
    if (!text) return;
    const key = /[\u0600-\u06FF]/.test(text)
      ? normalizeFa(text)
      : text.toLowerCase();
    if (!key || seen.has(key)) return;
    seen.add(key);
    out.push(text);
  };

  if (plan.resolvedWork) {
    const title = clean(plan.resolvedWork.title_fa)
      || clean(plan.resolvedWork.title_en)
      || clean(plan.displayTitle)
      || clean(plan.original);
    add(title);
    const broad = mostDistinctiveTitleWord(title);
    if (broad) add(broad);
  } else {
    const title = clean(plan.hints?.core)
      || clean(plan.original)
      || clean(plan.seedQueries?.[0]);
    add(title);
    const broad = mostDistinctiveTitleWord(plan.hints?.core || title);
    if (broad) add(broad);
  }

  return out.slice(0, 2);
}

export interface PoolChannelRow {
  peer_id: string;
  access_hash: string | null;
  kind: string | null;
  title: string | null;
  username: string | null;
  is_private: boolean;
  participants: number | null;
  tags: ChannelTag[] | string[] | string | null;
  priority: number;
  last_scanned_at?: Date | string | null;
  last_message_id?: string | number | null;
}

export interface PoolScanMessage {
  channel: string;
  channelType: 'channel' | 'group';
  channelLink?: string;
  messageId: number;
  messageLink?: string;
  messageText: string;
  messageDate: number;
  relatedLinks: string[];
  mediaMetadata?: Record<string, unknown>;
  peer_id: string;
  message_id: number;
  text: string;
  title?: string;
  username?: string;
  via: 'channel_pool';
  matchScore: number;
  matchTier: string;
}

export interface PoolDiscoveryOptions {
  searchId: number;
  searchRef: string;
  invoke: <T = any>(request: any, label: string) => Promise<T>;
  verifyText?: (text: string) => boolean;
  extractLinks?: (text: string, entities: any[], replyMarkup: any) => string[];
  abortSignal?: AbortSignal;
  deadlineAt?: number;
  excludePeerIds?: Set<string>;
  maxChannels?: number;
  maxRequests?: number;
  maxVerified?: number;
  refreshSinceLastMessage?: boolean;
}

export interface PoolSeedDiagnostic {
  peerId: string;
  channel: string;
  seed: string;
  rawCandidates: number;
  verifiedMatches: number;
  guardRejected?: number;
  markerRejected?: number;
  error?: string;
}

export interface PoolDiscoveryResult {
  matches: PoolScanMessage[];
  scannedChannels: number;
  requests: number;
  totalRequests: number;
  rawCandidates: number;
  seeds: string[];
  verifiedMatches: number;
  guardRejected: number;
  markerRejected: number;
  learnedAliases: number;
  promotedAliases: number;
  candidates: number;
  diagnostics: PoolSeedDiagnostic[];
}

interface LearnedAliasCandidate {
  text: string;
  lang: 'fa' | 'latin';
  similarity: number;
  norm: string;
  compact: string;
  skeleton: string;
  latinCompact: string | null;
  latinSkeleton: string | null;
}

const SELECT_POOL_BASE_COLUMNS = [
  'peer_id',
  'access_hash',
  'kind',
  'title',
  'username',
  'is_private',
  'participants',
  'tags',
  'last_scanned_at',
  'last_message_id'
].join(', ');

const SELECT_POOL_COLUMNS = `${SELECT_POOL_BASE_COLUMNS}, priority`;

function isInviteLink(link: string): boolean {
  return /(?<![A-Za-z0-9._-])(?:(?:t|telegram)\.me\/(?:\+|joinchat\/)|tg:\/\/join\?invite=)/i.test(String(link || ''));
}

@Injectable()
export class ChannelPoolService implements OnModuleDestroy {
  private dataSource: DataSource | null = null;
  private dataSourcePromise: Promise<DataSource> | null = null;

  constructor(
    private readonly config: ConfigService,
    private readonly logger: LoggerService
  ) {}

  async onModuleDestroy(): Promise<void> {
    if (this.dataSource?.isInitialized) {
      try {
        await this.dataSource.destroy();
      } catch {
        // ignore shutdown cleanup failures
      }
    }
    this.dataSource = null;
    this.dataSourcePromise = null;
  }

  public async getDataSource(): Promise<DataSource> {
    if (this.dataSource?.isInitialized) return this.dataSource;
    if (!this.dataSourcePromise) {
      const created = createCatalogDataSource();
      this.dataSource = created;
      this.dataSourcePromise = created.initialize().then(() => created).catch((err) => {
        this.dataSourcePromise = null;
        throw err;
      });
    }
    return this.dataSourcePromise;
  }

  protected async query(sql: string, params: unknown[] = []): Promise<any[]> {
    const dataSource = await this.getDataSource();
    const rows = await dataSource.query(sql, params);
    return Array.isArray(rows) ? rows : [];
  }

  private normalizePoolRow(row: any): PoolChannelRow {
    let tags: string[] = [];
    if (Array.isArray(row?.tags)) {
      tags = row.tags.map((tag: unknown) => String(tag));
    } else if (typeof row?.tags === 'string') {
      tags = row.tags.replace(/^\{|\}$/g, '').split(',').map((tag: string) => tag.trim().replace(/^"|"$/g, '')).filter(Boolean);
    }
    const participantsNumber = row?.participants === null || row?.participants === undefined
      ? null
      : Number(row.participants);
    return {
      peer_id: String(row?.peer_id ?? ''),
      access_hash: row?.access_hash === null || row?.access_hash === undefined ? null : String(row.access_hash),
      kind: row?.kind === null || row?.kind === undefined ? null : String(row.kind),
      title: row?.title === null || row?.title === undefined ? null : String(row.title),
      username: row?.username === null || row?.username === undefined ? null : String(row.username),
      is_private: Boolean(row?.is_private),
      participants: participantsNumber !== null && Number.isFinite(participantsNumber) ? participantsNumber : null,
      tags,
      priority: Number.isFinite(Number(row?.priority)) ? Number(row.priority) : 0,
      last_scanned_at: row?.last_scanned_at ?? null,
      last_message_id: row?.last_message_id ?? null
    };
  }

  async selectPoolChannels(
    plan: CatalogSearchPlan,
    limit: number = DEFAULT_CHANNEL_POOL_MAX_CHANNELS,
    excludePeerIds?: Set<string>,
    options?: { onlyPreviouslyScanned?: boolean }
  ): Promise<PoolChannelRow[]> {
    const max = Math.max(1, Math.min(50, Math.floor(Number(limit) || DEFAULT_CHANNEL_POOL_MAX_CHANNELS)));
    const tags = desiredPoolTags({
      isAnimation: plan.resolvedWork?.is_animation ?? null,
      kind: plan.resolvedWork?.kind ?? null,
      queryText: [plan.original, plan.displayTitle].filter(Boolean).join(' '),
      intentTokens: plan.hints?.intentTokens || []
    });
    const exclude = Array.from(excludePeerIds || [])
      .map((value) => String(value).trim())
      .filter((value) => /^-?\d+$/.test(value));

    const selected: PoolChannelRow[] = [];
    const selectedIds = new Set<string>();

    try {
      const params: unknown[] = [tags, max];
      let sql = `SELECT ${SELECT_POOL_COLUMNS},
          (SELECT COUNT(*)
             FROM unnest(tags) AS matched_tag(tag)
            WHERE matched_tag.tag = ANY($1::text[])) AS tag_match_count
        FROM channel_pool
        WHERE active = true
          AND tags && $1::text[]`;
      if (options?.onlyPreviouslyScanned) {
        sql += ' AND last_message_id IS NOT NULL';
      }
      if (exclude.length) {
        sql += ' AND NOT (peer_id = ANY($3::bigint[]))';
        params.push(exclude);
      }
      sql += ' ORDER BY tag_match_count DESC, participants DESC NULLS LAST, priority DESC, last_scanned_at ASC NULLS FIRST, peer_id ASC LIMIT $2';
      const rows = await this.query(sql, params);
      for (const row of rows) {
        const normalized = this.normalizePoolRow(row);
        if (!normalized.peer_id || selectedIds.has(normalized.peer_id)) continue;
        selectedIds.add(normalized.peer_id);
        selected.push(normalized);
        if (selected.length >= max) break;
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Channel pool selection failed', { error: message });
      return [];
    }

    if (selected.length < max) {
      try {
        const fillParams: unknown[] = [max - selected.length];
        let sql = `SELECT ${SELECT_POOL_COLUMNS}
          FROM channel_pool
          WHERE active = true
            AND (cardinality(tags) = 0 OR tags && ARRAY['general']::text[])`;
        if (options?.onlyPreviouslyScanned) {
          sql += ' AND last_message_id IS NOT NULL';
        }
        const excludedAll = Array.from(new Set([...exclude, ...selectedIds]));
        if (excludedAll.length) {
          sql += ' AND NOT (peer_id = ANY($2::bigint[]))';
          fillParams.push(excludedAll);
        }
        sql += ' ORDER BY participants DESC NULLS LAST, priority DESC, last_scanned_at ASC NULLS FIRST, peer_id ASC LIMIT $1';
        const rows = await this.query(sql, fillParams);
        for (const row of rows) {
          const normalized = this.normalizePoolRow(row);
          if (!normalized.peer_id || selectedIds.has(normalized.peer_id)) continue;
          selectedIds.add(normalized.peer_id);
          selected.push(normalized);
          if (selected.length >= max) break;
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Channel pool fill selection failed', { error: message });
      }
    }

    return selected.slice(0, max);
  }

  private buildScanSeeds(plan: CatalogSearchPlan): string[] {
    return buildPoolScanSeeds(plan);
  }

  private extractFallbackLinks(text: string): string[] {
    const matches = text.match(/(?:https?:\/\/)?(?:t|telegram)\.me\/[^\s)]+|tg:\/\/[^\s)]+/gi) || [];
    const links: string[] = [];
    for (const raw of matches) {
      let link = raw.replace(/[)\],.;!?،؛]+$/g, '');
      if (/^(?:t|telegram)\.me\//i.test(link)) link = `https://${link}`;
      link = link.replace(/^http:\/\//i, 'https://');
      if (!links.includes(link)) links.push(link);
    }
    return links;
  }

  private extractMediaMetadata(msg: any): Record<string, unknown> | undefined {
    const media = msg?.media;
    if (!media) return undefined;
    const document = media?.document || media;
    const attributes = Array.isArray(document?.attributes)
      ? document.attributes
      : Array.isArray(media?.attributes)
        ? media.attributes
        : [];
    const metadata: Record<string, unknown> = {
      type: String(media?._ || media?.className || media?.constructor?.name || '').replace(/^MessageMedia/i, '') || undefined,
      mimeType: document?.mimeType || media?.mimeType || undefined,
      size: Number.isFinite(Number(document?.size)) ? Number(document.size) : undefined
    };
    for (const attr of attributes) {
      if (typeof attr?.fileName === 'string' && attr.fileName.trim()) metadata.fileName = attr.fileName.trim();
      if (typeof attr?.title === 'string' && attr.title.trim()) metadata.title = attr.title.trim();
      if (typeof attr?.performer === 'string' && attr.performer.trim()) metadata.performer = attr.performer.trim();
      if (typeof attr?.duration === 'number') metadata.duration = attr.duration;
      if (typeof attr?.w === 'number') metadata.width = attr.w;
      if (typeof attr?.h === 'number') metadata.height = attr.h;
    }
    const hasValue = Object.values(metadata).some((value) => value !== undefined && value !== '');
    return hasValue ? metadata : undefined;
  }

  private mediaMetadataToText(metadata?: Record<string, unknown>): string {
    if (!metadata) return '';
    return [metadata.fileName, metadata.title, metadata.performer]
      .filter((value): value is string => typeof value === 'string' && value.trim().length > 0)
      .join(' ');
  }

  private buildMessageLink(username: string | null, peerId: string, messageId: number): string {
    if (username) return `https://t.me/${username}/${messageId}`;
    const internal = String(peerId).replace(/^-100/, '').replace(/^-/, '');
    return `https://t.me/c/${internal}/${messageId}`;
  }

  private buildChannelLink(username: string | null): string | undefined {
    return username ? `https://t.me/${username}` : undefined;
  }

  private async recordCandidate(input: {
    inviteLink: string;
    sourceChat: string | null;
    sourceMessageId: number | null;
    title?: string | null;
    sourceLink?: string | null;
    note?: string | null;
  }): Promise<boolean> {
    try {
      const rows = await this.query(
        `INSERT INTO channel_candidate (
           peer_id, username, title, invite_link, invite_hash,
           source_chat, source_link, source_message_id, status, note
         )
         VALUES (NULL, NULL, $2, $1, $3, $4, $5, $6, 'new', $7)
         ON CONFLICT DO NOTHING
         RETURNING id`,
        [
          input.inviteLink,
          input.title ?? null,
          inviteHashFromLink(input.inviteLink),
          input.sourceChat,
          input.sourceLink ?? null,
          input.sourceMessageId,
          input.note ?? null
        ]
      );
      return rows.length > 0;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Channel candidate insert failed', { link: input.inviteLink, error: message });
      return false;
    }
  }

  public async listPendingCandidates(limit = 10): Promise<any[]> {
    const capped = Math.max(1, Math.min(10, Math.floor(Number(limit) || 10)));
    try {
      const rows = await this.query(
        `SELECT id, peer_id, username, title, invite_link, source_chat,
                source_link, source_message_id, found_at, status, note
           FROM channel_candidate
          WHERE status = 'new'
          ORDER BY found_at DESC, id DESC
          LIMIT $1`,
        [capped]
      );
      return Array.isArray(rows) ? rows : [];
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Pending candidate list failed', { error: message });
      return [];
    }
  }

  public async updateCandidateStatus(id: unknown, status: 'approved' | 'rejected'): Promise<boolean> {
    if (status !== 'approved' && status !== 'rejected') return false;
    const raw = String(id ?? '').trim();
    if (!/^\d+$/.test(raw)) return false;
    try {
      const rows = await this.query(
        `UPDATE channel_candidate
            SET status = $2
          WHERE id = $1::bigint
            AND status = 'new'
          RETURNING id, status`,
        [raw, status]
      );
      return Array.isArray(rows) && rows.length > 0;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Channel candidate status update failed', { id: raw, status, error: message });
      return false;
    }
  }

  private async recordLearnedAlias(
    workId: unknown,
    candidate: LearnedAliasCandidate,
    evidence: { peerId: string; messageId: number; sourceChat: string | null }
  ): Promise<boolean> {
    if (workId === null || workId === undefined || workId === '') return false;
    try {
      const existingAlias = await this.query(
        `SELECT 1
           FROM media_alias
          WHERE work_id = $1
            AND (
              norm = $2
              OR compact = $3
              OR compact = $4
              OR latin_compact = $4
            )
          LIMIT 1`,
        [workId, candidate.norm, candidate.compact, candidate.latinCompact || candidate.compact]
      );
      if (existingAlias.length) return false;

      const aliasRows = await this.query(
        `INSERT INTO learned_alias (work_id, text, lang, source, trust, evidence_count, active)
         VALUES ($1, $2, $3, 'learned', 70, 0, false)
         ON CONFLICT (work_id, text) DO UPDATE SET lang = COALESCE(learned_alias.lang, EXCLUDED.lang)
         RETURNING id, evidence_count, active`,
        [workId, candidate.text, candidate.lang]
      );
      const aliasId = aliasRows[0]?.id;
      if (aliasId === undefined || aliasId === null) return false;

      const evidenceRows = await this.query(
        `INSERT INTO learned_alias_evidence (alias_id, peer_id, message_id, source_chat)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (alias_id, peer_id, message_id)
           WHERE peer_id IS NOT NULL AND message_id IS NOT NULL
         DO NOTHING
         RETURNING id`,
        [aliasId, evidence.peerId, evidence.messageId, evidence.sourceChat]
      );
      if (!evidenceRows.length) return false;

      await this.query(
        `UPDATE learned_alias
            SET evidence_count = evidence_count + 1
          WHERE id = $1`,
        [aliasId]
      );
      return true;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Learned alias recording failed', { error: message });
      return false;
    }
  }

  public async learnFromMatch(
    plan: CatalogSearchPlan,
    match: CatalogMatchScore,
    evidence: { peerId: string; messageId: number; sourceChat: string | null }
  ): Promise<boolean> {
    if (!plan.resolvedWork?.id) return false;
    const candidate = findNovelAliasCandidate(plan, match);
    if (!candidate) return false;
    return this.recordLearnedAlias(plan.resolvedWork.id, candidate, evidence);
  }

  public async promoteLearnedAliases(): Promise<number> {
    try {
      const rows = await this.query(
        `UPDATE learned_alias la
            SET active = true
          WHERE la.active = false
            AND la.evidence_count >= 2
            AND (
              SELECT COUNT(DISTINCT COALESCE(e.peer_id::text, e.source_chat))
                FROM learned_alias_evidence e
               WHERE e.alias_id = la.id
                 AND COALESCE(e.peer_id::text, e.source_chat) IS NOT NULL
            ) >= 2
          RETURNING la.id`,
        []
      );
      return Array.isArray(rows) ? rows.length : 0;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Learned alias promotion failed', { error: message });
      return 0;
    }
  }

  public async recordVerifiedChannelHit(input: {
    peerId: string | number | null | undefined;
    title?: string | null;
    username?: string | null;
    kind?: string | null;
    isPrivate?: boolean | null;
    participants?: number | null;
    searchId: number | string | null | undefined;
    tags?: string[] | null;
  }): Promise<boolean> {
    const peerId = String(input.peerId ?? '').trim();
    if (!/^-?\d+$/.test(peerId)) return false;
    const rawSearchId = input.searchId === null || input.searchId === undefined || input.searchId === ''
      ? null
      : String(input.searchId);
    if (rawSearchId !== null && !/^-?\d+$/.test(rawSearchId)) return false;
    const searchId = rawSearchId !== null && /^[1-9]\d*$/.test(rawSearchId) ? rawSearchId : null;
    const username = input.username ? String(input.username).trim() || null : null;
    const title = input.title ? String(input.title).trim() || null : null;
    const kindRaw = String(input.kind || '').toLowerCase();
    const kind = kindRaw === 'group' || kindRaw === 'supergroup' ? 'supergroup' : 'channel';
    const tags = Array.isArray(input.tags) && input.tags.length
      ? input.tags.map((tag) => String(tag))
      : classifyChannelTags(title, username);
    const priority = computeChannelPriority(tags, input.participants ?? null);
    const isPrivate = input.isPrivate === null || input.isPrivate === undefined ? !username : Boolean(input.isPrivate);
    try {
      const rows = await this.query(
        `WITH new_evidence AS (
           INSERT INTO channel_pool_search_hit (peer_id, search_id)
           SELECT $1::bigint, $9::bigint
            WHERE $9::bigint IS NOT NULL AND $9::bigint > 0
           ON CONFLICT (peer_id, search_id) DO NOTHING
           RETURNING peer_id, search_id
         ),
         upserted AS (
           INSERT INTO channel_pool (
             peer_id, access_hash, kind, title, username, is_private, participants,
             tags, priority, active, hit_count, last_hit_search_id, discovered_from,
             created_at, updated_at
           ) VALUES ($1, NULL, $2, $3, $4, $5, $6, $7::text[], $8, false, 1, $9, 'search-hit', now(), now())
           ON CONFLICT (peer_id) DO UPDATE SET
             hit_count = GREATEST(
               channel_pool.hit_count + CASE
                 WHEN EXISTS (SELECT 1 FROM new_evidence)
                   AND channel_pool.last_hit_search_id IS DISTINCT FROM EXCLUDED.last_hit_search_id
                 THEN 1
                 ELSE 0
               END,
               (SELECT COUNT(*)::integer
                  FROM channel_pool_search_hit e
                 WHERE e.peer_id = channel_pool.peer_id)
                 + CASE WHEN EXISTS (SELECT 1 FROM new_evidence) THEN 1 ELSE 0 END
             ),
             last_hit_search_id = COALESCE(EXCLUDED.last_hit_search_id, channel_pool.last_hit_search_id),
             title = COALESCE(channel_pool.title, EXCLUDED.title),
             username = COALESCE(channel_pool.username, EXCLUDED.username),
             updated_at = now()
           RETURNING peer_id, hit_count, active
         )
         SELECT peer_id, hit_count, active FROM upserted`,
        [
          peerId,
          kind,
          title,
          username,
          isPrivate,
          input.participants ?? null,
          tags,
          priority,
          searchId
        ]
      );
      return Array.isArray(rows) && rows.length > 0;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Verified channel hit record failed', { peerId, error: message });
      return false;
    }
  }

  public async promoteSearchHitChannels(): Promise<number> {
    try {
      const rows = await this.query(
        `UPDATE channel_pool cp
            SET active = true,
                updated_at = now()
          WHERE cp.active = false
            AND cp.discovered_from = 'search-hit'
            AND (
              SELECT COUNT(DISTINCT e.search_id)
                FROM channel_pool_search_hit e
               WHERE e.peer_id = cp.peer_id
                 AND e.search_id IS NOT NULL
                 AND e.search_id > 0
            ) >= 2
            AND cp.hit_count >= 2
            AND cp.last_hit_search_id IS NOT NULL
          RETURNING cp.peer_id`,
        []
      );
      return Array.isArray(rows) ? rows.length : 0;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Search-hit channel promotion failed', { error: message });
      return 0;
    }
  }

  async discoverForPlan(
    plan: CatalogSearchPlan,
    options: PoolDiscoveryOptions
  ): Promise<PoolDiscoveryResult> {
    const result: PoolDiscoveryResult = {
      matches: [],
      scannedChannels: 0,
      requests: 0,
      totalRequests: 0,
      rawCandidates: 0,
      seeds: [],
      verifiedMatches: 0,
      guardRejected: 0,
      markerRejected: 0,
      learnedAliases: 0,
      promotedAliases: 0,
      candidates: 0,
      diagnostics: []
    };
    const maxChannels = Math.max(1, Math.min(24, Number(options.maxChannels ?? this.config?.get?.('channelPoolMaxChannels') ?? DEFAULT_CHANNEL_POOL_MAX_CHANNELS) || DEFAULT_CHANNEL_POOL_MAX_CHANNELS));
    const configuredMaxRequests = options.maxRequests ?? this.config?.get?.('channelPoolMaxRequests');
    const defaultMaxRequests = Math.max(DEFAULT_CHANNEL_POOL_REQUEST_LIMIT, maxChannels * 2);
    const maxRequests = Math.max(1, Math.min(64, Number(configuredMaxRequests ?? defaultMaxRequests) || defaultMaxRequests));
    const maxVerified = Math.max(1, Number(options.maxVerified ?? this.config?.get?.('channelPoolMaxVerified') ?? 30) || 30);
    const deadlineAt = options.deadlineAt ?? (Date.now() + Math.max(60000, Number(this.config?.get?.('channelPoolMaxRuntimeMs') ?? 240000)));

    let channels: PoolChannelRow[] = [];
    try {
      channels = await this.selectPoolChannels(plan, maxChannels, options.excludePeerIds, {
        onlyPreviouslyScanned: Boolean(options.refreshSinceLastMessage)
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Channel pool selection failed', { error: message });
      return result;
    }
    if (!channels.length) return result;

    const seeds = this.buildScanSeeds(plan);
    result.seeds = seeds;
    const cursorWorkId = plan.resolvedWork?.id ?? null;
    const collectedCandidates = new Set<string>();
    const contexts: Array<{
      channel: PoolChannelRow;
      peerId: string;
      inputPeer: Api.InputPeerChannel;
      inputChannel: Api.InputChannel;
      username: string | null;
      channelKey: string;
      channelTitle: string;
      sourceChat: string;
      channelLink?: string;
      channelType: 'channel' | 'group';
      seenMessageIds: Set<number>;
      lastMessageId: number | null;
    }> = [];
    let rpcUsed = 0;

    const hasRpcBudget = () => rpcUsed < maxRequests;
    const canContinue = () =>
      hasRpcBudget() &&
      result.verifiedMatches < maxVerified &&
      !options.abortSignal?.aborted &&
      Date.now() <= deadlineAt;

    for (const channel of channels) {
      if (!canContinue()) break;

      const peerId = String(channel.peer_id || '').trim();
      if (!peerId || !channel.access_hash) continue;
      const kind = String(channel.kind || '').toLowerCase();
      if (kind && kind !== 'channel' && kind !== 'supergroup') continue;
      let inputPeer: Api.InputPeerChannel;
      let inputChannel: Api.InputChannel;
      try {
        inputPeer = new Api.InputPeerChannel({
          channelId: bigInt(peerId),
          accessHash: bigInt(channel.access_hash)
        });
        inputChannel = new Api.InputChannel({
          channelId: bigInt(peerId),
          accessHash: bigInt(channel.access_hash)
        });
      } catch {
        continue;
      }

      const username = channel.username || null;
      const channelKey = username || peerId;
      const channelTitle = channel.title || username || peerId;
      const sourceChat = username || channelTitle;
      const channelLink = this.buildChannelLink(username);
      const channelType: 'channel' | 'group' = channel.kind === 'supergroup' ? 'group' : 'channel';
      const context = {
        channel,
        peerId,
        inputPeer,
        inputChannel,
        username,
        channelKey,
        channelTitle,
        sourceChat,
        channelLink,
        channelType,
        seenMessageIds: new Set<number>(),
        lastMessageId: null as number | null
      };
      contexts.push(context);
      result.scannedChannels += 1;

      let stopChannel = false;
      let channelSafeToAdvanceCursor = true;
      let attemptedSeeds = 0;
      let refreshMinId = 0;
      if (options.refreshSinceLastMessage) {
        if (cursorWorkId !== null && cursorWorkId !== undefined && cursorWorkId !== '') {
          try {
            const cursorRows = await this.query(
              `SELECT last_message_id
                 FROM channel_pool_work_cursor
                WHERE work_id = $1
                  AND peer_id = $2
                LIMIT 1`,
              [cursorWorkId, peerId]
            );
            const cursorValue = Array.isArray(cursorRows) ? cursorRows[0]?.last_message_id : null;
            refreshMinId = cursorValue === null || cursorValue === undefined
              ? 0
              : Math.max(0, Number(cursorValue) || 0);
          } catch {
            refreshMinId = 0;
          }
        } else {
          refreshMinId = Math.max(0, Number(channel.last_message_id ?? 0) || 0);
        }
      }
      for (const seed of seeds) {
        if (!canContinue()) {
          channelSafeToAdvanceCursor = false;
          break;
        }
        attemptedSeeds += 1;
        rpcUsed += 1;
        result.requests += 1;
        let response: any;
        try {
          response = await options.invoke<any>(
            new Api.messages.Search({
              peer: inputPeer,
              q: seed,
              filter: new Api.InputMessagesFilterEmpty(),
              minDate: 0,
              maxDate: 0,
              offsetId: 0,
              addOffset: 0,
              limit: POOL_SEARCH_LIMIT,
              maxId: 0,
              minId: refreshMinId,
              hash: BigInt(0) as any
            } as any),
            'channel_pool_search'
          );
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err);
          channelSafeToAdvanceCursor = false;
          result.diagnostics.push({
            peerId,
            channel: channelKey,
            seed,
            rawCandidates: 0,
            verifiedMatches: 0,
            error: message
          });
          this.logger.warn('Channel pool search failed', { peerId, seed, error: message });
          if (options.abortSignal?.aborted || Date.now() > deadlineAt) break;
          continue;
        }

        const messages: any[] = Array.isArray(response?.messages) ? response.messages : [];
        if (messages.length >= POOL_SEARCH_LIMIT) {
          // A dense page may be truncated; advancing a shared cursor would skip unseen messages.
          channelSafeToAdvanceCursor = false;
        }
        result.rawCandidates += messages.length;
        const verifiedBeforeSeed = result.verifiedMatches;
        const guardBeforeSeed = result.guardRejected;
        const markerBeforeSeed = result.markerRejected;
        for (const rawMessage of messages) {
          if (result.verifiedMatches >= maxVerified) {
            stopChannel = true;
            break;
          }
          if (!rawMessage?.id || rawMessage?.className === 'MessageEmpty') continue;
          const messageId = Number(rawMessage.id);
          if (!Number.isFinite(messageId) || messageId <= 0 || context.seenMessageIds.has(messageId)) continue;
          context.seenMessageIds.add(messageId);
          if (context.lastMessageId === null || messageId > context.lastMessageId) context.lastMessageId = messageId;

          const text = String(rawMessage.message ?? rawMessage.text ?? '');
          const metadata = this.extractMediaMetadata(rawMessage);
          const metadataFields = catalogMatchFieldsFromMediaMetadata(metadata);
          const entities = Array.isArray(rawMessage.entities) ? rawMessage.entities : [];
          const inviteLinks = new Set<string>([
            ...extractInviteLinksFromText(text),
            ...metadataFields.flatMap((field) => extractInviteLinksFromText(field)),
            ...extractInviteLinksFromEntities(text, entities)
          ]);
          const sourceMessageLink = this.buildMessageLink(username, peerId, messageId);

          for (const inviteLink of inviteLinks) {
            const hash = inviteHashFromLink(inviteLink) || inviteLink;
            const key = `hash:${hash}`;
            if (collectedCandidates.has(key)) continue;
            collectedCandidates.add(key);
            if (await this.recordCandidate({
              inviteLink,
              sourceChat,
              sourceMessageId: messageId,
              title: channelTitle,
              sourceLink: sourceMessageLink,
              note: 'pool_scan'
            })) {
              result.candidates += 1;
            }
          }

          let verified = false;
          let matchScore = 0;
          let matchTier = 'none';
          const matchFields = [text, ...metadataFields];
          if (plan.resolvedWork) {
            const chosen = catalogMatchScoreForFields(matchFields, plan);
            matchScore = chosen.score;
            matchTier = chosen.tier;
            verified = chosen.score > 0;
            if (verified) {
              const specificity = evaluateTitleSpecificity(plan.resolvedWork, text);
              if (!specificity.passes) {
                verified = false;
                if (specificity.rejectionReason === 'marker') {
                  result.markerRejected += 1;
                } else {
                  result.guardRejected += 1;
                }
              }
            }
            if (verified) {
              const learned = await this.learnFromMatch(plan, chosen, {
                peerId,
                messageId,
                sourceChat
              });
              if (learned) result.learnedAliases += 1;
            }
          } else if (options.verifyText) {
            verified = options.verifyText(text) || metadataFields.some((field) => options.verifyText!(field));
            if (verified) {
              matchScore = 50;
              matchTier = 'legacy';
            }
          }

          if (!verified) continue;

          const rawRelatedLinks = options.extractLinks
            ? options.extractLinks(text, entities, rawMessage.replyMarkup)
            : this.extractFallbackLinks(text);
          const relatedLinks = Array.from(new Set(rawRelatedLinks.filter((link) => link && !isInviteLink(link))));
          const mediaTitle = typeof metadata?.title === 'string' ? metadata.title : undefined;

          result.verifiedMatches += 1;
          result.matches.push({
            channel: channelKey,
            channelType,
            channelLink,
            messageId,
            messageLink: this.buildMessageLink(username, peerId, messageId),
            messageText: text,
            messageDate: Number(rawMessage.date || 0) * 1000,
            relatedLinks,
            mediaMetadata: metadata,
            peer_id: peerId,
            message_id: messageId,
            text,
            title: mediaTitle || channelTitle,
            username: username || undefined,
            via: 'channel_pool',
            matchScore,
            matchTier
          });
        }
        result.diagnostics.push({
          peerId,
          channel: channelKey,
          seed,
          rawCandidates: messages.length,
          verifiedMatches: result.verifiedMatches - verifiedBeforeSeed,
          guardRejected: result.guardRejected - guardBeforeSeed,
          markerRejected: result.markerRejected - markerBeforeSeed
        });
        if (stopChannel) break;
      }
      if (stopChannel || attemptedSeeds < seeds.length) channelSafeToAdvanceCursor = false;
      if (options.abortSignal?.aborted || Date.now() > deadlineAt) channelSafeToAdvanceCursor = false;
      const safeCursorMessageId = channelSafeToAdvanceCursor ? context.lastMessageId : null;

      try {
        await this.query(
          `UPDATE channel_pool
              SET last_scanned_at = now(),
                  last_message_id = CASE
                    WHEN $2::bigint IS NULL THEN last_message_id
                    WHEN last_message_id IS NULL THEN $2::bigint
                    ELSE GREATEST(last_message_id, $2::bigint)
                  END,
                  updated_at = now()
            WHERE peer_id = $1`,
          [peerId, safeCursorMessageId]
        );
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Channel pool scan update failed', { peerId, error: message });
      }
      if (cursorWorkId !== null && cursorWorkId !== undefined && cursorWorkId !== '') {
        try {
          await this.query(
            `INSERT INTO channel_pool_work_cursor (
               work_id, peer_id, last_message_id, last_scanned_at, updated_at
             ) VALUES ($1, $2, $3, now(), now())
             ON CONFLICT (work_id, peer_id) DO UPDATE SET
               last_message_id = CASE
                 WHEN EXCLUDED.last_message_id IS NULL THEN channel_pool_work_cursor.last_message_id
                 WHEN channel_pool_work_cursor.last_message_id IS NULL THEN EXCLUDED.last_message_id
                 ELSE GREATEST(channel_pool_work_cursor.last_message_id, EXCLUDED.last_message_id)
               END,
               last_scanned_at = now(),
               updated_at = now()`,
            [cursorWorkId, peerId, safeCursorMessageId]
          );
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err);
          this.logger.warn('Channel pool work cursor update failed', {
            workId: cursorWorkId,
            peerId,
            error: message
          });
        }
      }
    }

    if (result.verifiedMatches < maxVerified) {
      let descriptionLookups = 0;
      for (const context of contexts) {
        if (descriptionLookups >= MAX_DESCRIPTION_LOOKUPS || !canContinue()) break;
        descriptionLookups += 1;
        rpcUsed += 1;
        try {
          const full = await options.invoke<any>(
            new Api.channels.GetFullChannel({ channel: context.inputChannel } as any),
            'channel_pool_full_channel'
          );
          const about = String(full?.fullChat?.about || '');
          for (const inviteLink of extractInviteLinksFromText(about)) {
            const hash = inviteHashFromLink(inviteLink) || inviteLink;
            const key = `hash:${hash}`;
            if (collectedCandidates.has(key)) continue;
            collectedCandidates.add(key);
            if (await this.recordCandidate({
              inviteLink,
              sourceChat: context.sourceChat,
              sourceMessageId: null,
              title: context.channelTitle,
              sourceLink: context.channelLink || context.username || context.sourceChat,
              note: 'channel_description'
            })) {
              result.candidates += 1;
            }
          }
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err);
          this.logger.warn('Channel pool full channel lookup failed', { peerId: context.peerId, error: message });
        }
      }
    }

    try {
      result.promotedAliases = await this.promoteLearnedAliases();
    } catch {
      result.promotedAliases = 0;
    }
    result.totalRequests = rpcUsed;

    return result;
  }
}
