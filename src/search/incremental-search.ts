export const INCREMENTAL_CACHE_MIN_MATCHES = 10;
export const INCREMENTAL_CACHE_MAX_AGE_MS = 6 * 60 * 60 * 1000;
export const INCREMENTAL_POOL_MAX_CHANNELS = 4;
export const INCREMENTAL_POOL_MAX_REQUESTS = 8;

export interface IncrementalMatchCandidate {
  workId?: number | string | null;
  work_id?: number | string | null;
  catalogScore?: number | string | null;
  catalog_score?: number | string | null;
  scannedAt?: Date | string | number | null;
  scanned_at?: Date | string | number | null;
  channel?: string | null;
  messageId?: number | string | null;
  message_id?: number | string | null;
  messageLink?: string | null;
  message_link?: string | null;
}

export interface IncrementalCacheDecision<T extends IncrementalMatchCandidate = IncrementalMatchCandidate> {
  useCache: boolean;
  reason: 'disabled' | 'no-matches' | 'insufficient' | 'stale' | 'fresh';
  totalCount: number;
  verifiedCount: number;
  freshCount: number;
  freshMatches: T[];
  minMatches: number;
  maxAgeMs: number;
  oldestFreshAgeMs: number | null;
}

function parseTimestampMs(value: unknown): number | null {
  if (value instanceof Date) {
    const ms = value.getTime();
    return Number.isFinite(ms) ? ms : null;
  }
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'string' && value.trim()) {
    const numeric = Number(value);
    if (Number.isFinite(numeric) && /^\d+$/.test(value.trim())) return numeric;
    const parsed = Date.parse(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

function matchIdentity(match: IncrementalMatchCandidate): string | null {
  const link = String(match.messageLink ?? match.message_link ?? '').trim();
  if (link) return `link:${link}`;
  const messageId = match.messageId ?? match.message_id;
  const channel = String(match.channel ?? '').trim();
  if (messageId !== null && messageId !== undefined && String(messageId).trim()) {
    return `msg:${channel}:${messageId}`;
  }
  return null;
}

export function decideIncrementalCache<T extends IncrementalMatchCandidate>(
  matches: readonly T[] | null | undefined,
  options: {
    now?: Date | number;
    minMatches?: number;
    maxAgeMs?: number;
    workId?: number | string | null;
    enabled?: boolean;
  } = {}
): IncrementalCacheDecision<T> {
  const nowMs = options.now instanceof Date
    ? options.now.getTime()
    : typeof options.now === 'number'
      ? options.now
      : Date.now();
  const minMatches = Math.max(1, Math.floor(Number(options.minMatches ?? INCREMENTAL_CACHE_MIN_MATCHES) || INCREMENTAL_CACHE_MIN_MATCHES));
  const maxAgeMs = Math.max(0, Number(options.maxAgeMs ?? INCREMENTAL_CACHE_MAX_AGE_MS) || INCREMENTAL_CACHE_MAX_AGE_MS);
  const list = Array.isArray(matches) ? matches : [];
  const empty = (reason: IncrementalCacheDecision<T>['reason'], totalCount: number, verifiedCount: number, freshMatches: T[] = []): IncrementalCacheDecision<T> => ({
    useCache: false,
    reason,
    totalCount,
    verifiedCount,
    freshCount: freshMatches.length,
    freshMatches,
    minMatches,
    maxAgeMs,
    oldestFreshAgeMs: null
  });

  if (options.enabled === false) return empty('disabled', list.length, 0);

  const verified = list.filter((match) => {
    if (!match || typeof match !== 'object') return false;
    const workId = match.workId ?? match.work_id;
    if (options.workId !== undefined && options.workId !== null) {
      if (workId !== undefined && workId !== null && String(workId) !== String(options.workId)) return false;
    }
    const rawScore = match.catalogScore ?? match.catalog_score;
    const score = rawScore === null || rawScore === undefined || rawScore === ''
      ? NaN
      : Number(rawScore);
    if (Number.isFinite(score)) return score > 0;
    return workId !== undefined && workId !== null;
  });

  if (!verified.length) return empty('no-matches', list.length, 0);
  if (verified.length < minMatches) return empty('insufficient', list.length, verified.length);

  const seen = new Set<string>();
  const freshMatches: T[] = [];
  let oldestFreshAgeMs: number | null = null;
  for (const match of verified) {
    const identity = matchIdentity(match);
    if (identity) {
      if (seen.has(identity)) continue;
      seen.add(identity);
    }
    const scannedMs = parseTimestampMs(match.scannedAt ?? match.scanned_at);
    if (scannedMs === null) continue;
    const ageMs = nowMs - scannedMs;
    if (ageMs > maxAgeMs) continue;
    if (ageMs < -60 * 1000) continue;
    freshMatches.push(match);
    const normalizedAge = Math.max(0, ageMs);
    if (oldestFreshAgeMs === null || normalizedAge > oldestFreshAgeMs) oldestFreshAgeMs = normalizedAge;
  }

  if (freshMatches.length < minMatches) {
    const result = empty('stale', list.length, verified.length, freshMatches);
    result.oldestFreshAgeMs = oldestFreshAgeMs;
    return result;
  }

  return {
    useCache: true,
    reason: 'fresh',
    totalCount: list.length,
    verifiedCount: verified.length,
    freshCount: freshMatches.length,
    freshMatches,
    minMatches,
    maxAgeMs,
    oldestFreshAgeMs
  };
}
