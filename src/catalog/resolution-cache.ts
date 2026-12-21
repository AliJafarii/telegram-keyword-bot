import type { DataSource } from 'typeorm';
import { normalizeFa, stripIntentAndParse } from '../search/persian-text';
import type { CatalogMatchTerm } from '../search/catalog-search-plan';
import type { Alternative, CatalogCandidate } from './title-resolver';

export const CATALOG_POLICY_VERSION = 1;
export const RESOLUTION_CACHE_TTL_RESOLVED_MS = 30 * 24 * 60 * 60 * 1000;
export const RESOLUTION_CACHE_TTL_UNRESOLVED_MS = 3 * 24 * 60 * 60 * 1000;

export type ResolutionCacheStatus = 'resolved' | 'ambiguous' | 'unresolved';

export interface CachedResolutionPlanPayload {
  seeds: string[];
  matchTerms?: CatalogMatchTerm[];
  displayTitle: string;
  workId: number | string | null;
  work?: CatalogCandidate | null;
  status: ResolutionCacheStatus;
  alternatives?: Alternative[];
  matchedAlias?: string | null;
}

export interface CachedResolutionRow {
  query_key: string;
  work_id: number | string | null;
  status: ResolutionCacheStatus;
  plan: CachedResolutionPlanPayload;
  hints: unknown;
  policy_version: number;
  hit_count: number;
  expires_at: Date | string;
}

export interface ResolutionWorkRow extends CatalogCandidate {
  id: number | string;
}

export function resolutionQueryKey(rawInput: unknown): string {
  const text = String(rawInput ?? '').trim();
  if (!text) return '';
  const hints = stripIntentAndParse(text);
  return normalizeFa(hints.core || text);
}

export function cacheTtlMsForStatus(status: unknown): number {
  return String(status || '').toLowerCase() === 'unresolved'
    ? RESOLUTION_CACHE_TTL_UNRESOLVED_MS
    : RESOLUTION_CACHE_TTL_RESOLVED_MS;
}

function parseJsonValue<T>(value: unknown, fallback: T): T {
  if (value === null || value === undefined) return fallback;
  if (typeof value === 'string') {
    try {
      return JSON.parse(value) as T;
    } catch {
      return fallback;
    }
  }
  if (typeof value === 'object') return value as T;
  return fallback;
}

function toExpiryDate(value: unknown): Date | null {
  if (value instanceof Date) return Number.isFinite(value.getTime()) ? value : null;
  if (typeof value === 'number' && Number.isFinite(value)) return new Date(value);
  if (typeof value === 'string' && value.trim()) {
    const parsed = new Date(value);
    return Number.isFinite(parsed.getTime()) ? parsed : null;
  }
  return null;
}

export async function readSearchResolutionCache(
  dataSource: Pick<DataSource, 'query'>,
  queryKey: string,
  policyVersion: number = CATALOG_POLICY_VERSION,
  now: Date = new Date()
): Promise<CachedResolutionRow | null> {
  if (!queryKey || !dataSource || typeof dataSource.query !== 'function') return null;
  try {
    const rows = await dataSource.query(
      `SELECT query_key, work_id, status, plan, hints, policy_version, hit_count, expires_at
         FROM search_resolution_cache
        WHERE query_key = $1
          AND policy_version = $2
          AND expires_at > $3
        LIMIT 1`,
      [queryKey, policyVersion, now]
    );
    const row = Array.isArray(rows) ? rows[0] : null;
    if (!row) return null;
    if (Number(row.policy_version ?? policyVersion) !== policyVersion) return null;
    const expiresAt = toExpiryDate(row.expires_at);
    if (expiresAt && expiresAt.getTime() <= now.getTime()) return null;
    const rawPlan = parseJsonValue<Record<string, unknown>>(row.plan, {});
    const status = String(row.status || rawPlan.status || 'unresolved').toLowerCase() as ResolutionCacheStatus;
    const workId = row.work_id ?? rawPlan.workId ?? rawPlan.work_id ?? null;
    const plan: CachedResolutionPlanPayload = {
      seeds: Array.isArray(rawPlan.seeds)
        ? rawPlan.seeds.map((seed) => String(seed ?? '').trim()).filter(Boolean)
        : [],
      matchTerms: Array.isArray(rawPlan.matchTerms) ? rawPlan.matchTerms as CatalogMatchTerm[] : undefined,
      displayTitle: String(rawPlan.displayTitle ?? ''),
      workId: workId === null || workId === undefined ? null : workId as number | string,
      work: rawPlan.work && typeof rawPlan.work === 'object' ? rawPlan.work as CatalogCandidate : null,
      status,
      alternatives: Array.isArray(rawPlan.alternatives) ? rawPlan.alternatives as Alternative[] : [],
      matchedAlias: rawPlan.matchedAlias === null || rawPlan.matchedAlias === undefined
        ? null
        : String(rawPlan.matchedAlias)
    };

    try {
      await dataSource.query(
        `UPDATE search_resolution_cache
            SET hit_count = hit_count + 1,
                updated_at = $2
          WHERE query_key = $1`,
        [queryKey, now]
      );
    } catch {
      // A cache hit remains useful even if the hit counter update fails.
    }

    return {
      query_key: String(row.query_key ?? queryKey),
      work_id: plan.workId,
      status,
      plan,
      hints: parseJsonValue(row.hints, {}),
      policy_version: Number(row.policy_version ?? policyVersion),
      hit_count: Number(row.hit_count ?? 0),
      expires_at: expiresAt ?? now
    };
  } catch {
    return null;
  }
}

export async function writeSearchResolutionCache(
  dataSource: Pick<DataSource, 'query'>,
  input: {
    queryKey: string;
    workId?: number | string | null;
    status: ResolutionCacheStatus;
    plan: CachedResolutionPlanPayload;
    hints: unknown;
    policyVersion?: number;
    now?: Date;
  }
): Promise<void> {
  if (!input.queryKey || !dataSource || typeof dataSource.query !== 'function') return;
  const now = input.now ?? new Date();
  const policyVersion = input.policyVersion ?? CATALOG_POLICY_VERSION;
  const ttlMs = cacheTtlMsForStatus(input.status);
  const expiresAt = new Date(now.getTime() + ttlMs);
  try {
    await dataSource.query(
      `INSERT INTO search_resolution_cache (
         query_key, work_id, status, plan, hints, policy_version,
         hit_count, created_at, updated_at, expires_at
       ) VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6, 0, $7, $7, $8)
       ON CONFLICT (query_key) DO UPDATE SET
         work_id = EXCLUDED.work_id,
         status = EXCLUDED.status,
         plan = EXCLUDED.plan,
         hints = EXCLUDED.hints,
         policy_version = EXCLUDED.policy_version,
         hit_count = CASE
           WHEN search_resolution_cache.policy_version = EXCLUDED.policy_version
            AND search_resolution_cache.status = EXCLUDED.status
           THEN search_resolution_cache.hit_count
           ELSE 0
         END,
         updated_at = EXCLUDED.updated_at,
         expires_at = EXCLUDED.expires_at`,
      [
        input.queryKey,
        input.workId ?? null,
        input.status,
        JSON.stringify(input.plan),
        JSON.stringify(input.hints ?? {}),
        policyVersion,
        now,
        expiresAt
      ]
    );
  } catch {
    // Resolution cache writes are best-effort and must not fail a search.
  }
}

export async function queryCatalogWorkById(
  dataSource: Pick<DataSource, 'query'>,
  workId: number | string | null | undefined
): Promise<ResolutionWorkRow | null> {
  if (workId === null || workId === undefined || workId === '') return null;
  try {
    const rows = await dataSource.query(
      `SELECT id, qid, kind, is_animation, title_fa, title_en,
              release_year AS year, release_year
         FROM media_work
        WHERE id = $1
        LIMIT 1`,
      [workId]
    );
    const row = Array.isArray(rows) ? rows[0] : null;
    if (!row || row.id === null || row.id === undefined || row.id === '') return null;
    const year = row.year ?? row.release_year;
    return {
      ...row,
      id: row.id,
      year: year === null || year === undefined ? null : Number(year)
    } as ResolutionWorkRow;
  } catch {
    return null;
  }
}
