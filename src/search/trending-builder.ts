import { Api } from 'telegram';
import bigInt from 'big-integer';
import {
  extractInviteLinksFromEntities,
  extractInviteLinksFromText,
  inviteHashFromLink
} from '../catalog/channel-candidates';
import {
  TRENDING_BUDGET_MS,
  TRENDING_HISTORY_LIMIT,
  TRENDING_MAX_CHANNELS,
  TRENDING_MAX_INVITE_CANDIDATES,
  TRENDING_PERSIST_RESERVE_MS,
  TRENDING_TOP_LIMIT,
  TrendingAggregate,
  TrendingAliasInput,
  TrendingMessageInput,
  TrendingWorkInfo,
  aggregateTrendingMessagesWithStats,
  buildTrendingDictionary
} from './trending';

export interface TrendingQuery {
  (sql: string, params?: unknown[]): Promise<any[]>;
}

export interface TrendingInvoke {
  (request: any, label?: string): Promise<any>;
}

export interface TrendingLogger {
  warn(message: string, meta?: unknown): void;
  log?(message: string, meta?: unknown): void;
}

export interface TrendingChannelRow {
  peer_id: string;
  access_hash: string | null;
  kind: string | null;
  title: string | null;
  username: string | null;
  participants: number | null;
  tags: string[] | string | null;
  priority: number | null;
  last_scanned_at?: Date | string | null;
}

export interface TrendingRunTopItem {
  workId: string;
  titleFa: string | null;
  titleEn: string | null;
  year: number | null;
  kind: string | null;
  score: number;
  mentionCount: number;
  channelCount: number;
  recentMentionCount: number;
  sampleLinks: string[];
  ambiguousTitle: boolean;
}

export interface TrendingRunResult {
  channelsScanned: number;
  messagesScanned: number;
  titlesFound: number;
  top5: TrendingRunTopItem[];
  guardRejected: number;
  markerRejected: number;
  trendUnannouncedRejected: number;
  droppedGenericWorks: number;
  collapsedTitles: number;
  collapsedWorks: number;
  collapsedGenericWorks: number;
  budgetMs: number;
  elapsedMs: number;
  timedOut: boolean;
  windowStart: string;
  computedAt: string;
}

export interface BuildTrendingOptions {
  query: TrendingQuery;
  invoke: TrendingInvoke;
  mode?: 'animation' | 'general';
  budgetMs?: number;
  maxChannels?: number;
  historyLimit?: number;
  now?: number;
  logger?: TrendingLogger;
}

function clampInt(value: unknown, fallback: number, min: number, max: number): number {
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(min, Math.min(max, Math.floor(parsed)));
}

function cleanText(value: unknown): string | null {
  const text = String(value ?? '').trim();
  return text || null;
}

function parseTags(value: unknown): string[] {
  if (Array.isArray(value)) return value.map((tag) => String(tag));
  if (typeof value === 'string') {
    return value.replace(/^\{|\}$/g, '').split(',').map((tag) => tag.trim().replace(/^"|"$/g, '')).filter(Boolean);
  }
  return [];
}

function normalizeChannelRows(rows: any[]): TrendingChannelRow[] {
  const out: TrendingChannelRow[] = [];
  for (const row of rows || []) {
    const peerId = String(row?.peer_id ?? '').trim();
    if (!peerId) continue;
    out.push({
      peer_id: peerId,
      access_hash: row?.access_hash === null || row?.access_hash === undefined ? null : String(row.access_hash),
      kind: row?.kind === null || row?.kind === undefined ? null : String(row.kind),
      title: cleanText(row?.title),
      username: cleanText(row?.username),
      participants: Number.isFinite(Number(row?.participants)) ? Number(row.participants) : null,
      tags: parseTags(row?.tags),
      priority: Number.isFinite(Number(row?.priority)) ? Number(row.priority) : 0,
      last_scanned_at: row?.last_scanned_at ?? null
    });
  }
  return out;
}

export async function selectTrendingChannels(
  query: TrendingQuery,
  mode: 'animation' | 'general',
  maxChannels: number = TRENDING_MAX_CHANNELS
): Promise<TrendingChannelRow[]> {
  const limit = clampInt(maxChannels, TRENDING_MAX_CHANNELS, 1, TRENDING_MAX_CHANNELS);
  const rows = await query(
    `SELECT peer_id, access_hash, kind, title, username, participants, tags, priority, last_scanned_at
       FROM channel_pool
      WHERE active = true
        AND tags && ARRAY['animation', 'movies', 'series']::text[]
      ORDER BY
        CASE
          WHEN $1::text = 'animation' THEN CASE WHEN 'animation' = ANY(tags) THEN 0 ELSE 1 END
          ELSE CASE WHEN 'movies' = ANY(tags) OR 'series' = ANY(tags) THEN 0 ELSE 1 END
        END ASC,
        participants DESC NULLS LAST,
        priority DESC,
        last_scanned_at ASC NULLS FIRST,
        peer_id ASC
      LIMIT $2`,
    [mode, limit]
  );
  return normalizeChannelRows(Array.isArray(rows) ? rows : []);
}

function isGeneratedAliasSource(source: string, lang: string): boolean {
  return source.includes('translit') || lang === 'fa-latn' || lang.startsWith('fa-latn-');
}

export async function loadTrendingDictionary(query: TrendingQuery): Promise<ReturnType<typeof buildTrendingDictionary>> {
  const workRows = await query(
    `SELECT id, title_fa, title_en, original_title, release_year, kind, is_animation
       FROM media_work`
  );
  const works: TrendingWorkInfo[] = (Array.isArray(workRows) ? workRows : []).map((row) => ({
    id: String(row.id),
    title_fa: cleanText(row.title_fa),
    title_en: cleanText(row.title_en),
    original_title: cleanText(row.original_title),
    release_year: row.release_year ?? null,
    kind: cleanText(row.kind),
    is_animation: row.is_animation ?? null
  }));

  const aliases: TrendingAliasInput[] = [];
  try {
    const aliasRows = await query(
      `SELECT work_id, text, lang, source, trust, active
         FROM media_alias
        WHERE active = true
          AND LOWER(COALESCE(source, '')) NOT LIKE '%translit%'
          AND LOWER(COALESCE(lang, '')) NOT LIKE 'fa-latn%'`
    );
    for (const row of Array.isArray(aliasRows) ? aliasRows : []) {
      const source = cleanText(row.source)?.toLowerCase() || '';
      const lang = cleanText(row.lang)?.toLowerCase() || '';
      if (isGeneratedAliasSource(source, lang)) continue;
      aliases.push({
        work_id: row.work_id,
        text: row.text,
        lang: row.lang,
        source: row.source,
        trust: row.trust,
        active: row.active !== false
      });
    }
  } catch {
    // media_alias is required by the catalog schema; ignore if unavailable.
  }
  try {
    const learnedRows = await query(
      `SELECT work_id, text, lang, source, trust, active
         FROM learned_alias
        WHERE active = true
          AND LOWER(COALESCE(source, '')) NOT LIKE '%translit%'
          AND LOWER(COALESCE(lang, '')) NOT LIKE 'fa-latn%'`
    );
    for (const row of Array.isArray(learnedRows) ? learnedRows : []) {
      const source = cleanText(row.source)?.toLowerCase() || '';
      const lang = cleanText(row.lang)?.toLowerCase() || '';
      if (isGeneratedAliasSource(source, lang)) continue;
      aliases.push({
        work_id: row.work_id,
        text: row.text,
        lang: row.lang,
        source: row.source,
        trust: row.trust,
        active: row.active !== false
      });
    }
  } catch {
    // learned_alias is an optional additive table.
  }

  return buildTrendingDictionary(works, aliases);
}

function buildMessageLink(username: string | null, peerId: string, messageId: number): string | undefined {
  if (!Number.isFinite(messageId) || messageId <= 0) return undefined;
  if (username) return `https://t.me/${username}/${messageId}`;
  const internal = String(peerId).replace(/^-100/, '').replace(/^-/, '');
  if (!internal) return undefined;
  return `https://t.me/c/${internal}/${messageId}`;
}

function buildChannelLink(username: string | null): string | undefined {
  return username ? `https://t.me/${username}` : undefined;
}

export function isDeadlineError(error: unknown): boolean {
  return error instanceof Error && /timed out|timeout/i.test(error.message);
}

function isFloodWaitError(error: unknown): boolean {
  const errAny = error as { code?: unknown; seconds?: unknown; message?: unknown; errorMessage?: unknown } | null;
  const message = `${errAny?.errorMessage || ''} ${errAny?.message || ''} ${errAny?.code || ''}`;
  return errAny?.code === 420 || /FLOOD(?:_PREMIUM)?_WAIT|FLOOD WAIT/i.test(message);
}

export function runBeforeDeadline<T>(
  label: string,
  deadlineAt: number,
  operation: () => Promise<T>
): Promise<T> {
  const remaining = deadlineAt - Date.now();
  if (remaining <= 0) {
    return Promise.reject(new Error(`${label} timed out after 0ms`));
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    let timer: NodeJS.Timeout | null = null;
    const finish = (handler: () => void) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      handler();
    };
    timer = setTimeout(() => {
      finish(() => reject(new Error(`${label} timed out after ${remaining}ms`)));
    }, remaining);
    Promise.resolve().then(operation).then(
      (value) => finish(() => resolve(value)),
      (error) => finish(() => reject(error))
    );
  });
}

interface TrendingInviteCandidate {
  username: string | null;
  title: string | null;
  invite_link: string;
  invite_hash: string;
  source_chat: string | null;
  source_link: string | null;
  source_message_id: number | null;
}

const TRENDING_INVITE_CANDIDATE_SQL = `
  INSERT INTO channel_candidate (
    peer_id, username, title, invite_link, invite_hash,
    source_chat, source_link, source_message_id, status, note
  )
  SELECT NULL, item.username, item.title, item.invite_link, item.invite_hash,
         item.source_chat, item.source_link, item.source_message_id, 'new', 'trend_scan'
    FROM jsonb_to_recordset($1::jsonb) AS item(
      username text,
      title text,
      invite_link text,
      invite_hash text,
      source_chat text,
      source_link text,
      source_message_id bigint
    )
  ON CONFLICT DO NOTHING
`;

const TRENDING_PUBLISH_SQL = `
  WITH upserted_works AS (
    INSERT INTO trending_work (
      work_id, window_start, score, mention_count, channel_count, sample_links,
      ambiguous_title, computed_at
    )
    SELECT (item.work_id)::bigint,
           $1::timestamptz,
           item.score,
           item.mention_count,
           item.channel_count,
           item.sample_links,
           item.ambiguous_title,
           $3::timestamptz
      FROM jsonb_to_recordset($2::jsonb) AS item(
        work_id text,
        score integer,
        mention_count integer,
        channel_count integer,
        sample_links jsonb,
        ambiguous_title boolean
      )
    ON CONFLICT (work_id, window_start) DO UPDATE SET
      score = EXCLUDED.score,
      mention_count = EXCLUDED.mention_count,
      channel_count = EXCLUDED.channel_count,
      sample_links = EXCLUDED.sample_links,
      ambiguous_title = EXCLUDED.ambiguous_title,
      computed_at = EXCLUDED.computed_at
    RETURNING work_id
  )
  INSERT INTO trending_meta (
    id, last_run_at, window_start, channels_scanned, messages_scanned,
    titles_found, budget_ms, updated_at
  ) VALUES (1, $3::timestamptz, $1::timestamptz, $4, $5, $6, $7, now())
  ON CONFLICT (id) DO UPDATE SET
    last_run_at = EXCLUDED.last_run_at,
    window_start = EXCLUDED.window_start,
    channels_scanned = EXCLUDED.channels_scanned,
    messages_scanned = EXCLUDED.messages_scanned,
    titles_found = EXCLUDED.titles_found,
    budget_ms = EXCLUDED.budget_ms,
    updated_at = now()
  WHERE trending_meta.last_run_at <= EXCLUDED.last_run_at
`;

function toTopItem(item: TrendingAggregate): TrendingRunTopItem {
  const yearRaw = item.work.release_year ?? item.work.year ?? null;
  const year = yearRaw !== null && yearRaw !== undefined && String(yearRaw).trim() && Number.isFinite(Number(yearRaw))
    ? Number(yearRaw)
    : null;
  return {
    workId: item.workId,
    titleFa: item.work.title_fa ?? null,
    titleEn: item.work.title_en ?? null,
    year,
    kind: item.work.kind ?? null,
    score: item.score,
    mentionCount: item.mentionCount,
    channelCount: item.channelCount,
    recentMentionCount: item.recentMentionCount,
    sampleLinks: item.sampleLinks.slice(0, 5),
    ambiguousTitle: item.ambiguousTitle
  };
}

export async function buildTrendingSnapshot(options: BuildTrendingOptions): Promise<TrendingRunResult> {
  const startedAt = Date.now();
  const nowMs = Number.isFinite(options.now) ? Number(options.now) : startedAt;
  const budgetMs = clampInt(options.budgetMs, TRENDING_BUDGET_MS, 1, TRENDING_BUDGET_MS);
  const maxChannels = clampInt(options.maxChannels, TRENDING_MAX_CHANNELS, 1, TRENDING_MAX_CHANNELS);
  const historyLimit = clampInt(options.historyLimit, TRENDING_HISTORY_LIMIT, 1, TRENDING_HISTORY_LIMIT);
  const deadlineAt = startedAt + budgetMs;
  const persistReserveMs = Math.min(TRENDING_PERSIST_RESERVE_MS, Math.max(0, budgetMs - 1));
  const scanDeadlineAt = deadlineAt - persistReserveMs;
  const mode = options.mode === 'animation' ? 'animation' : 'general';
  let timedOut = false;

  let dictionary: ReturnType<typeof buildTrendingDictionary>;
  try {
    dictionary = await runBeforeDeadline(
      'trending_dictionary',
      scanDeadlineAt,
      () => loadTrendingDictionary(options.query)
    );
  } catch (err) {
    if (isDeadlineError(err) || Date.now() >= scanDeadlineAt) timedOut = true;
    const message = err instanceof Error ? err.message : String(err);
    options.logger?.warn('Trending dictionary load failed', { error: message });
    dictionary = buildTrendingDictionary([]);
  }

  let channels: TrendingChannelRow[] = [];
  try {
    channels = await runBeforeDeadline(
      'trending_channels',
      scanDeadlineAt,
      () => selectTrendingChannels(options.query, mode, maxChannels)
    );
  } catch (err) {
    if (isDeadlineError(err) || Date.now() >= scanDeadlineAt) timedOut = true;
    const message = err instanceof Error ? err.message : String(err);
    options.logger?.warn('Trending channel selection failed', { error: message });
  }

  const messages: TrendingMessageInput[] = [];
  const inviteCandidates: TrendingInviteCandidate[] = [];
  const seenInviteHashes = new Set<string>();
  const seenMessages = new Set<string>();
  const seenChannels = new Set<string>();
  let channelsScanned = 0;
  let messagesScanned = 0;

  const harvestInvites = (
    text: string,
    entities: unknown,
    channel: TrendingChannelRow,
    username: string | null,
    channelKey: string,
    messageId: number,
    messageLink: string | undefined
  ): void => {
    if (inviteCandidates.length >= TRENDING_MAX_INVITE_CANDIDATES) return;
    const links = new Set<string>([
      ...extractInviteLinksFromText(text),
      ...extractInviteLinksFromEntities(text, entities)
    ]);
    if (!links.size) return;
    const sourceTitle = channel.title || username || channel.peer_id;
    const sourceLink = messageLink || buildChannelLink(username) || null;
    for (const inviteLink of links) {
      if (inviteCandidates.length >= TRENDING_MAX_INVITE_CANDIDATES) break;
      const hash = inviteHashFromLink(inviteLink);
      if (!hash || seenInviteHashes.has(hash)) continue;
      seenInviteHashes.add(hash);
      inviteCandidates.push({
        username,
        title: sourceTitle,
        invite_link: inviteLink,
        invite_hash: hash,
        source_chat: channelKey,
        source_link: sourceLink,
        source_message_id: messageId
      });
    }
  };

  let stopScan = false;
  for (const channel of channels) {
    if (Date.now() >= scanDeadlineAt) {
      timedOut = true;
      break;
    }
    if (!channel.access_hash) continue;
    const kind = String(channel.kind || '').toLowerCase();
    if (kind && kind !== 'channel' && kind !== 'supergroup') continue;
    if (seenChannels.has(channel.peer_id)) continue;
    let inputPeer: Api.InputPeerChannel;
    try {
      inputPeer = new Api.InputPeerChannel({
        channelId: bigInt(channel.peer_id),
        accessHash: bigInt(channel.access_hash)
      });
    } catch {
      continue;
    }
    seenChannels.add(channel.peer_id);

    let response: any;
    try {
      response = await runBeforeDeadline(
        'trending_history',
        scanDeadlineAt,
        () => options.invoke(
          new Api.messages.GetHistory({
            peer: inputPeer,
            offsetId: 0,
            addOffset: 0,
            limit: historyLimit,
            maxId: 0,
            minId: 0,
            hash: 0 as any
          } as any),
          'trending_history'
        )
      );
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      const floodWait = isFloodWaitError(err);
      const deadline = isDeadlineError(err) || Date.now() >= scanDeadlineAt;
      options.logger?.warn('Trending channel history failed', {
        peerId: channel.peer_id,
        error: message,
        floodWait: floodWait || undefined
      });
      if (floodWait || deadline) {
        timedOut = true;
        break;
      }
      continue;
    }

    channelsScanned += 1;
    const list: any[] = Array.isArray(response?.messages) ? response.messages : [];
    const channelKey = channel.username || channel.peer_id;
    for (const rawMessage of list) {
      if (Date.now() >= scanDeadlineAt) {
        timedOut = true;
        stopScan = true;
        break;
      }
      if (!rawMessage?.id || rawMessage?.className === 'MessageEmpty') continue;
      const messageId = Number(rawMessage.id);
      if (!Number.isFinite(messageId) || messageId <= 0) continue;
      const dedupeKey = `${channelKey}:${messageId}`;
      if (seenMessages.has(dedupeKey)) continue;
      seenMessages.add(dedupeKey);
      messagesScanned += 1;
      const text = String(rawMessage.message ?? rawMessage.text ?? '');
      const dateMs = Number(rawMessage.date || 0) * 1000;
      const messageLink = buildMessageLink(channel.username, channel.peer_id, messageId);
      harvestInvites(
        text,
        Array.isArray(rawMessage.entities) ? rawMessage.entities : [],
        channel,
        channel.username,
        channelKey,
        messageId,
        messageLink
      );
      messages.push({
        channelKey,
        messageId,
        text,
        dateMs,
        messageLink
      });
    }
    if (stopScan) break;
  }

  const aggregated = aggregateTrendingMessagesWithStats(dictionary, messages, {
    now: nowMs,
    maxSampleLinks: 5
  });
  const aggregates = aggregated.aggregates;
  const aggregateStats = aggregated.stats;
  const top = aggregates.slice(0, TRENDING_TOP_LIMIT);
  const windowStart = new Date(nowMs);
  const computedAt = new Date(nowMs);
  const topPayload = JSON.stringify(top.map((item) => ({
    work_id: item.workId,
    score: item.score,
    mention_count: item.mentionCount,
    channel_count: item.channelCount,
    sample_links: item.sampleLinks,
    ambiguous_title: item.ambiguousTitle
  })));

  try {
    await runBeforeDeadline(
      'trending_publish',
      deadlineAt,
      () => options.query(TRENDING_PUBLISH_SQL, [
        windowStart.toISOString(),
        topPayload,
        computedAt.toISOString(),
        channelsScanned,
        messagesScanned,
        aggregates.length,
        budgetMs
      ])
    );
  } catch (err) {
    if (isDeadlineError(err) || Date.now() >= deadlineAt) timedOut = true;
    const message = err instanceof Error ? err.message : String(err);
    options.logger?.warn('Trending snapshot publish failed', { error: message });
  }

  if (inviteCandidates.length > 0 && Date.now() < deadlineAt) {
    try {
      await runBeforeDeadline(
        'trending_invite_candidates',
        deadlineAt,
        () => options.query(TRENDING_INVITE_CANDIDATE_SQL, [JSON.stringify(inviteCandidates)])
      );
    } catch (err) {
      if (isDeadlineError(err) || Date.now() >= deadlineAt) timedOut = true;
      const message = err instanceof Error ? err.message : String(err);
      options.logger?.warn('Trending invite candidate insert failed', { error: message });
    }
  }

  return {
    channelsScanned,
    messagesScanned,
    titlesFound: aggregates.length,
    top5: top.slice(0, 5).map(toTopItem),
    guardRejected: aggregateStats.guardRejected,
    markerRejected: aggregateStats.markerRejected,
    trendUnannouncedRejected: aggregateStats.trendUnannouncedRejected,
    droppedGenericWorks: aggregateStats.droppedGenericWorks,
    collapsedTitles: aggregateStats.ambiguousTitles,
    collapsedWorks: aggregateStats.collapsedWorks,
    collapsedGenericWorks: aggregateStats.collapsedGenericWorks,
    budgetMs,
    elapsedMs: Date.now() - startedAt,
    timedOut,
    windowStart: windowStart.toISOString(),
    computedAt: computedAt.toISOString()
  };
}
