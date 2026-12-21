import type { DataSource } from 'typeorm';
import {
  compactFa,
  compactLatin,
  normalizeFa,
  normalizeLatin,
  skeletonFa,
  skeletonLatin,
  stripIntentAndParse
} from '../search/persian-text';
import {
  CatalogCandidate,
  ResolveResult,
  compareSkeletonGuard,
  trigramSimilarity
} from './title-resolver';

export const WIKIPEDIA_FA_API = 'https://fa.wikipedia.org/w/api.php';
export const WIKIPEDIA_USER_AGENT = 'TelegramKeywordBot/1.0 (Persian title fallback; https://github.com/telegram-keyword-bot)';
export const WIKIPEDIA_TIMEOUT_MS = 7000;
export const WIKIPEDIA_MAX_REQUESTS = 2;
export const WIKIPEDIA_SIMILARITY_THRESHOLD = 0.6;

export type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

export type WikipediaAttemptDisposition =
  | 'not-attempted'
  | 'not-title'
  | 'no-candidate'
  | 'rejected-dissimilar'
  | 'rejected-non-media'
  | 'fetch-failed'
  | 'persistence-failed'
  | 'accepted'
  | 'error';

export interface WikipediaAttemptInfo {
  attempted: boolean;
  disposition: WikipediaAttemptDisposition;
  title?: string | null;
  qid?: string | null;
  detail?: string | null;
}

export interface WikipediaCandidate {
  title: string;
  qid: string | null;
  categories: string[];
  redirects: string[];
  kind: string;
  isAnimation: boolean;
  year: number | null;
  normalizedTitle: string;
}

export interface WikipediaVerifiedMedia {
  kind: string;
  isAnimation: boolean;
  year: number | null;
}

export type WikipediaVerifiedMediaLookup = (qid: string) => Promise<unknown>;

export interface WikipediaLookupOptions {
  fetch?: FetchLike;
  userAgent?: string;
  timeoutMs?: number;
  onDisposition?: (info: WikipediaAttemptInfo) => void;
  lookupVerifiedWikidataMedia?: WikipediaVerifiedMediaLookup;
  lookupVerifiedMedia?: WikipediaVerifiedMediaLookup;
  verifiedMediaLookup?: WikipediaVerifiedMediaLookup;
}

export interface WikipediaResolveOptions extends WikipediaLookupOptions {
  dataSource?: Pick<DataSource, 'query'>;
  hints?: ReturnType<typeof stripIntentAndParse>;
  surfaceForm?: string;
  now?: Date;
}

const MEDIA_CATEGORY_NEEDLES = [
  'فیلم',
  'سریال',
  'انیمیشن',
  'کارتون',
  'انیمه',
  'film',
  'series',
  'animation',
  'anime',
  'cartoon'
].map((needle) => normalizeFa(needle));

const VERIFIED_WIKIDATA_MEDIA_KINDS = [
  'animated_film',
  'anime_tv_series',
  'anime',
  'miniseries',
  'tv_film',
  'tv_series',
  'film'
];

function isValidWikidataQid(value: unknown): value is string {
  return typeof value === 'string' && /^Q[1-9]\d*$/.test(value);
}

function toBoolean(value: unknown): boolean {
  return value === true || value === 1 || value === '1' || value === 't' || value === 'true';
}

function normalizeVerifiedWikipediaMedia(value: unknown): WikipediaVerifiedMedia | null {
  if (!value || typeof value !== 'object') return null;
  const row = value as Record<string, unknown>;
  const kind = typeof row.kind === 'string' ? row.kind.trim() : '';
  if (!VERIFIED_WIKIDATA_MEDIA_KINDS.includes(kind)) return null;
  return {
    kind,
    isAnimation: toBoolean(row.isAnimation ?? row.is_animation),
    year: toNumericYear(row.year ?? row.release_year)
  };
}

const NON_TITLE_PATTERNS: RegExp[] = [
  /https?:\/\//i,
  /(?:^|\s)(?:t|telegram)\.me\//i,
  /tg:\/\//i,
  /@[A-Za-z0-9_]{3,}/,
  /(?:^|\s)\d{5,}(?:\s|$)/,
  /([^\p{L}\p{N}\s])\1{3,}/u
];

const JUNK_TOKENS = new Set([
  'دانلود', 'فیلم', 'سریال', 'انیمیشن', 'انیمه', 'کارتون', 'رایگان',
  'movie', 'film', 'series', 'anime', 'cartoon', 'download', 'free'
]);

export function looksLikeWikipediaTitle(core: unknown): boolean {
  const parsed = stripIntentAndParse(String(core ?? ''));
  const normalized = normalizeFa(parsed.core);
  if (!normalized) return false;
  const compact = compactFa(normalized);
  if (Array.from(compact).length < 2) return false;
  if (/^[0-9]+$/.test(compact)) return false;
  if (!/[\p{L}]/u.test(compact)) return false;
  for (const pattern of NON_TITLE_PATTERNS) {
    if (pattern.test(String(core ?? ''))) return false;
  }
  const tokens = normalized.split(' ').filter(Boolean);
  if (!tokens.length) return false;
  if (tokens.every((token) => JUNK_TOKENS.has(token))) return false;
  return true;
}

export function isMediaWikipediaCategories(categories: readonly unknown[]): boolean {
  const haystack = normalizeFa((categories || []).map((category) => String(category ?? '')).join(' '));
  if (!haystack) return false;
  return MEDIA_CATEGORY_NEEDLES.some((needle) => haystack.includes(needle));
}

function inferYear(...sources: string[]): number | null {
  for (const source of sources) {
    const normalized = normalizeFa(source);
    const match = normalized.match(/(?:^|\s)((?:13|14|19|20)[0-9]{2})(?:\s|$)/);
    if (!match) continue;
    const year = Number(match[1]);
    if (Number.isFinite(year)) return year;
  }
  return null;
}

export function inferWikipediaMediaMetadata(
  title: string,
  categories: readonly unknown[]
): { kind: string; isAnimation: boolean; year: number | null } {
  const titleAndCategories = [title, ...categories.map((category) => String(category ?? ''))];
  const haystack = normalizeFa(titleAndCategories.join(' '));
  const isAnimation = /(?:انیمیشن|انیمه|کارتون|animation|anime|cartoon)/.test(haystack);
  const isSeries = /(?:سریال|مجموعه\s+تلویزیونی|series|show)/.test(haystack);
  const kind = isAnimation ? 'animation' : isSeries ? 'series' : 'film';
  const year = inferYear(title, ...categories.map((category) => String(category ?? '')));
  return { kind, isAnimation, year };
}

function normalizedTitleVariants(title: string): string[] {
  const normalized = normalizeFa(title);
  const variants = new Set<string>([normalized]);
  const withoutParenthetical = normalized.replace(/\s*\([^)]*\)\s*$/g, '').trim();
  if (withoutParenthetical) variants.add(withoutParenthetical);
  const withoutKindPrefix = withoutParenthetical.replace(/^(?:فیلم|سریال|انیمیشن|کارتون|انیمه)\s+/g, '').trim();
  if (withoutKindPrefix) variants.add(withoutKindPrefix);
  return Array.from(variants).filter(Boolean);
}

export function isSimilarWikipediaTitle(core: string, candidateTitle: string): boolean {
  const coreNorm = normalizeFa(core);
  const candidateNorm = normalizeFa(candidateTitle);
  if (!coreNorm || !candidateNorm) return false;
  const coreCompact = compactFa(coreNorm);
  if (!coreCompact) return false;
  const variants = normalizedTitleVariants(candidateTitle);
  for (const variant of variants) {
    const variantCompact = compactFa(variant);
    if (!variantCompact) continue;
    if (variantCompact === coreCompact) return true;
    if (trigramSimilarity(coreCompact, variantCompact) >= WIKIPEDIA_SIMILARITY_THRESHOLD) return true;
    const guard = compareSkeletonGuard(coreNorm, variant, 'fa');
    if (guard.skeletonEqual) return true;
  }
  return false;
}

async function fetchJsonWithTimeout(
  url: string,
  options: WikipediaLookupOptions
): Promise<any | null> {
  const fetchImpl: FetchLike = options.fetch ?? ((input, init) => fetch(input, init));
  const timeoutMs = Math.max(1000, Number(options.timeoutMs ?? WIKIPEDIA_TIMEOUT_MS) || WIKIPEDIA_TIMEOUT_MS);
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetchImpl(url, {
      method: 'GET',
      headers: {
        'User-Agent': options.userAgent || WIKIPEDIA_USER_AGENT,
        Accept: 'application/json'
      },
      signal: controller.signal
    });
    if (!response || !response.ok) return null;
    return await response.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

function buildApiUrl(params: Record<string, string>): string {
  const url = new URL(WIKIPEDIA_FA_API);
  for (const [key, value] of Object.entries(params)) {
    url.searchParams.set(key, value);
  }
  return url.toString();
}

export async function fetchWikipediaCandidate(
  core: string,
  options: WikipediaLookupOptions = {}
): Promise<WikipediaCandidate | null> {
  const report = (info: WikipediaAttemptInfo): void => {
    try {
      options.onDisposition?.(info);
    } catch {
      // Observability callbacks must never break resolution.
    }
  };
  if (!looksLikeWikipediaTitle(core)) {
    report({ attempted: false, disposition: 'not-title' });
    return null;
  }
  const strippedCore = stripIntentAndParse(core).core || String(core ?? '').trim();
  const searchQuery = normalizeFa(strippedCore);
  if (!searchQuery) {
    report({ attempted: false, disposition: 'not-title' });
    return null;
  }

  let requestCount = 0;
  const searchUrl = buildApiUrl({
    action: 'query',
    list: 'search',
    srsearch: searchQuery,
    srnamespace: '0',
    srlimit: '5',
    format: 'json'
  });
  requestCount += 1;
  const searchData = await fetchJsonWithTimeout(searchUrl, options);
  if (!searchData || requestCount > WIKIPEDIA_MAX_REQUESTS) {
    report({ attempted: true, disposition: 'fetch-failed', detail: 'wikipedia search request failed' });
    return null;
  }
  const searchResults = Array.isArray(searchData?.query?.search) ? searchData.query.search : [];
  const topResult = searchResults.find((item: any) => item && String(item.title || '').trim());
  if (!topResult) {
    report({ attempted: true, disposition: 'no-candidate' });
    return null;
  }
  const topTitle = String(topResult.title).trim();
  if (!isSimilarWikipediaTitle(strippedCore, topTitle)) {
    report({ attempted: true, disposition: 'rejected-dissimilar', title: topTitle });
    return null;
  }

  const detailsUrl = buildApiUrl({
    action: 'query',
    titles: topTitle,
    prop: 'pageprops|categories|redirects',
    ppprop: 'wikibase_item',
    cllimit: '20',
    rdlimit: '50',
    redirects: '1',
    format: 'json'
  });
  requestCount += 1;
  if (requestCount > WIKIPEDIA_MAX_REQUESTS) {
    report({ attempted: true, disposition: 'fetch-failed', detail: 'wikipedia request budget exceeded' });
    return null;
  }
  const detailsData = await fetchJsonWithTimeout(detailsUrl, options);
  if (!detailsData) {
    report({ attempted: true, disposition: 'fetch-failed', detail: 'wikipedia details request failed', title: topTitle });
    return null;
  }

  const pages = detailsData?.query?.pages && typeof detailsData.query.pages === 'object'
    ? Object.values(detailsData.query.pages) as any[]
    : [];
  const page = pages.find((item) => item && !Object.prototype.hasOwnProperty.call(item, 'missing'));
  if (!page) {
    report({ attempted: true, disposition: 'no-candidate', title: topTitle });
    return null;
  }
  const pageTitle = String(page.title || topTitle).trim();
  if (!isSimilarWikipediaTitle(strippedCore, pageTitle) && !isSimilarWikipediaTitle(strippedCore, topTitle)) {
    report({ attempted: true, disposition: 'rejected-dissimilar', title: pageTitle });
    return null;
  }

  const qidRaw = page?.pageprops?.wikibase_item;
  const qid = typeof qidRaw === 'string' && qidRaw.trim() ? qidRaw.trim() : null;
  const categories = Array.isArray(page.categories)
    ? page.categories.map((category: any) => String(category?.title || category || '')).filter(Boolean)
    : [];
  let meta: { kind: string; isAnimation: boolean; year: number | null };
  if (isMediaWikipediaCategories(categories)) {
    meta = inferWikipediaMediaMetadata(pageTitle, categories);
  } else {
    const lookup = options.lookupVerifiedWikidataMedia
      ?? options.lookupVerifiedMedia
      ?? options.verifiedMediaLookup;
    if (!isValidWikidataQid(qid) || typeof lookup !== 'function') {
      report({ attempted: true, disposition: 'rejected-non-media', title: pageTitle, qid });
      return null;
    }
    let verified: WikipediaVerifiedMedia | null = null;
    try {
      verified = normalizeVerifiedWikipediaMedia(await lookup(qid));
    } catch {
      verified = null;
    }
    if (!verified) {
      report({ attempted: true, disposition: 'rejected-non-media', title: pageTitle, qid });
      return null;
    }
    meta = verified;
  }

  const redirectValues = [
    ...(Array.isArray(detailsData?.query?.redirects) ? detailsData.query.redirects : []),
    ...(Array.isArray(page.redirects) ? page.redirects : [])
  ];
  const redirects = Array.from(new Set(
    redirectValues
      .map((item: any) => typeof item === 'string'
        ? item
        : String(item?.title || item?.from || ''))
      .filter(Boolean)
  ));
  return {
    title: pageTitle,
    qid,
    categories,
    redirects,
    kind: meta.kind,
    isAnimation: meta.isAnimation,
    year: meta.year,
    normalizedTitle: normalizeFa(pageTitle)
  };
}

function toNumericYear(value: unknown): number | null {
  if (value === null || value === undefined || value === '') return null;
  const num = Number(value);
  return Number.isFinite(num) ? Math.trunc(num) : null;
}

function toWork(row: any, fallback: WikipediaCandidate): CatalogCandidate {
  return {
    id: row?.id ?? null,
    qid: row?.qid ?? fallback.qid ?? null,
    kind: row?.kind ?? fallback.kind,
    is_animation: row?.is_animation ?? fallback.isAnimation,
    title_fa: row?.title_fa ?? fallback.title,
    title_en: row?.title_en ?? null,
    year: toNumericYear(row?.year ?? row?.release_year) ?? fallback.year,
    release_year: toNumericYear(row?.year ?? row?.release_year) ?? fallback.year
  };
}

interface AliasInsertRow {
  text: string;
  lang: string;
  norm: string;
  compact: string;
  skeleton: string;
  latinCompact: string | null;
  latinSkeleton: string | null;
  sourceRef: string;
  trust: number;
}

function buildAliasRows(candidate: WikipediaCandidate, surfaceForm?: string): AliasInsertRow[] {
  const texts: string[] = [];
  const seenTexts = new Set<string>();
  const addText = (value: unknown): void => {
    const text = String(value ?? '').trim();
    if (!text) return;
    const key = text.normalize('NFKC');
    if (!key || seenTexts.has(key)) return;
    seenTexts.add(key);
    texts.push(text);
  };
  addText(candidate.title);
  addText(candidate.normalizedTitle);
  for (const redirect of candidate.redirects) addText(redirect);
  const surface = String(surfaceForm ?? '').trim();
  if (surface) {
    const parsed = stripIntentAndParse(surface);
    addText(parsed.core || surface);
  }

  const rows: AliasInsertRow[] = [];
  for (const text of texts) {
    const isPersian = /[\u0600-\u06FF\u0750-\u077F\u08A0-\u08FF]/.test(text);
    if (isPersian) {
      rows.push({
        text,
        lang: 'fa',
        norm: normalizeFa(text),
        compact: compactFa(text),
        skeleton: skeletonFa(text),
        latinCompact: null,
        latinSkeleton: null,
        sourceRef: candidate.title,
        trust: 6
      });
    } else {
      const norm = normalizeLatin(text);
      const compact = compactLatin(text);
      const skeleton = skeletonLatin(text);
      rows.push({
        text,
        lang: 'en',
        norm,
        compact,
        skeleton,
        latinCompact: compact,
        latinSkeleton: skeleton,
        sourceRef: candidate.title,
        trust: 6
      });
    }
  }
  return rows;
}

export async function resolveTitleFromWikipedia(
  rawInput: string,
  options: WikipediaResolveOptions = {}
): Promise<ResolveResult | null> {
  const report = (info: WikipediaAttemptInfo): void => {
    try {
      options.onDisposition?.(info);
    } catch {
      // Observability callbacks must never break resolution.
    }
  };
  const dataSource = options.dataSource;
  if (!dataSource || typeof dataSource.query !== 'function') {
    report({ attempted: false, disposition: 'error', detail: 'catalog data source unavailable' });
    return null;
  }
  const hints = options.hints || stripIntentAndParse(rawInput);
  const core = hints.core || String(rawInput ?? '').trim();
  if (!looksLikeWikipediaTitle(core)) {
    report({ attempted: false, disposition: 'not-title' });
    return null;
  }

  const lookupVerifiedWikidataMedia = async (qid: string): Promise<WikipediaVerifiedMedia | null> => {
    try {
      const rows = await dataSource.query(
        `SELECT w.kind, w.is_animation, w.release_year
           FROM media_external_id e JOIN media_work w ON w.id = e.work_id
          WHERE e.source = 'wikidata'
            AND e.external_id = $1
            AND w.kind = ANY($2::text[])
          LIMIT 1`,
        [qid, VERIFIED_WIKIDATA_MEDIA_KINDS]
      );
      const row = Array.isArray(rows) ? rows[0] : null;
      return normalizeVerifiedWikipediaMedia(row);
    } catch {
      return null;
    }
  };

  const candidate = await fetchWikipediaCandidate(core, {
    ...options,
    lookupVerifiedWikidataMedia
  });
  if (!candidate) return null;

  let work: CatalogCandidate | null = null;
  try {
    const existingRows = await dataSource.query(
      `SELECT w.id, w.qid, w.kind, w.is_animation, w.title_fa, w.title_en, w.release_year AS year
         FROM media_work w
        WHERE ($1::text IS NOT NULL AND w.qid = $1)
           OR w.fa_wiki_title = $2
           OR w.title_fa = $2
        ORDER BY (w.qid = $1) DESC NULLS LAST, w.id ASC
        LIMIT 1`,
      [candidate.qid, candidate.title]
    );
    const existing = Array.isArray(existingRows) ? existingRows[0] : null;
    if (existing) {
      work = toWork(existing, candidate);
    } else {
      const aliasRows = await dataSource.query(
        `SELECT w.id, w.qid, w.kind, w.is_animation, w.title_fa, w.title_en, w.release_year AS year
           FROM media_alias a
           JOIN media_work w ON w.id = a.work_id
          WHERE a.active
            AND (a.compact = $1 OR a.norm = $2)
          ORDER BY a.id ASC
          LIMIT 1`,
        [compactFa(candidate.title), normalizeFa(candidate.title)]
      );
      const aliasExisting = Array.isArray(aliasRows) ? aliasRows[0] : null;
      if (aliasExisting) {
        work = toWork(aliasExisting, candidate);
      }
    }

    if (!work) {
      const insertedRows = await dataSource.query(
        `INSERT INTO media_work (
           qid, title_fa, original_title, kind, is_animation, release_year,
           fa_wiki_title, source, updated_at
         ) VALUES ($1, $2, $2, $3, $4, $5, $2, 'wikipedia-search', $6)
         ON CONFLICT (qid) DO UPDATE SET updated_at = media_work.updated_at
         RETURNING id, qid, kind, is_animation, title_fa, title_en, release_year AS year`,
        [candidate.qid, candidate.title, candidate.kind, candidate.isAnimation, candidate.year, options.now ?? new Date()]
      );
      const inserted = Array.isArray(insertedRows) ? insertedRows[0] : null;
      if (!inserted) return null;
      work = toWork(inserted, candidate);
      if (work.id !== null && work.id !== undefined) {
        try {
          await dataSource.query(
            `INSERT INTO media_external_id (source, external_id, work_id)
             VALUES ('wikipedia-search', $1, $2)
             ON CONFLICT (source, external_id) DO NOTHING`,
            [candidate.qid || candidate.title, work.id]
          );
        } catch {
          // External id recording is best-effort.
        }
      }
    }

    if (work.id !== null && work.id !== undefined) {
      const aliasRows = buildAliasRows(candidate, options.surfaceForm || core);
      for (const alias of aliasRows) {
        try {
          await dataSource.query(
            `INSERT INTO media_alias (
               work_id, text, lang, norm, compact, skeleton,
               latin_compact, latin_skeleton, source, source_ref, trust, active, updated_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'wikipedia-search', $9, $10, true, $11)
             ON CONFLICT (work_id, source, source_ref, (md5(text))) DO UPDATE SET
               text = EXCLUDED.text,
               lang = EXCLUDED.lang,
               norm = EXCLUDED.norm,
               compact = EXCLUDED.compact,
               skeleton = EXCLUDED.skeleton,
               latin_compact = EXCLUDED.latin_compact,
               latin_skeleton = EXCLUDED.latin_skeleton,
               trust = EXCLUDED.trust,
               updated_at = EXCLUDED.updated_at`,
            [
              work.id,
              alias.text,
              alias.lang,
              alias.norm,
              alias.compact,
              alias.skeleton,
              alias.latinCompact,
              alias.latinSkeleton,
              alias.sourceRef,
              alias.trust,
              options.now ?? new Date()
            ]
          );
        } catch {
          // Alias upserts are best-effort.
        }
      }
    }
  } catch (err) {
    report({
      attempted: true,
      disposition: 'error',
      title: candidate.title,
      qid: candidate.qid,
      detail: err instanceof Error ? err.message : String(err)
    });
    return null;
  }

  if (!work) {
    report({ attempted: true, disposition: 'persistence-failed', title: candidate.title, qid: candidate.qid });
    return null;
  }
  report({ attempted: true, disposition: 'accepted', title: candidate.title, qid: candidate.qid });
  return {
    status: 'resolved',
    work,
    matchedAlias: candidate.title,
    score: {
      total: 0.9,
      stage: 'exact_core',
      exactNorm: false,
      exactCompact: false,
      editDistance: null,
      maxEditDistance: 0,
      trigram: null,
      skeletonEqual: false,
      skeletonRetained: 0,
      hintBoost: 0,
      coreLength: compactFa(core).length
    },
    alternatives: [],
    hints,
    searchedCore: core
  };
}
