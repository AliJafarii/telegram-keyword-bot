import type { DataSource } from 'typeorm';
import {
  TitleHints,
  compactFa,
  compactLatin,
  normalizeFa,
  normalizeLatin,
  skeletonFa,
  skeletonLatin,
  stripIntentAndParse,
  transliterateFaToLatin
} from './persian-text';
import {
  Alternative,
  CatalogCandidate,
  ResolveResult,
  compareSkeletonGuard,
  levenshtein,
  resolveTitle,
  trigramSimilarity
} from '../catalog/title-resolver';
import { createCatalogDataSource } from '../database/catalog-data-source';
import {
  CATALOG_POLICY_VERSION,
  CachedResolutionRow,
  queryCatalogWorkById,
  readSearchResolutionCache,
  resolutionQueryKey,
  writeSearchResolutionCache
} from '../catalog/resolution-cache';
import {
  FetchLike,
  WikipediaAttemptDisposition,
  WikipediaAttemptInfo,
  resolveTitleFromWikipedia
} from '../catalog/wikipedia-fallback';

export interface CatalogAliasRow {
  text?: string | null;
  lang?: string | null;
  source?: string | null;
  trust?: number | string | null;
  active?: boolean | null;
  norm?: string | null;
  compact?: string | null;
  skeleton?: string | null;
  latin_compact?: string | null;
  latin_skeleton?: string | null;
}

export interface CatalogMatchTerm {
  text: string;
  lang: 'fa' | 'latin';
  source: string | null;
  trust: number | null;
  canonical: boolean;
  norm: string;
  compact: string;
  skeleton: string;
  latinNorm: string;
  latinCompact: string;
  latinSkeleton: string;
}

export interface CatalogWikiFallbackInfo {
  attempted: boolean;
  disposition: WikipediaAttemptDisposition | 'not-needed' | 'disabled' | 'cache-hit';
  title?: string | null;
  qid?: string | null;
  detail?: string | null;
}

export interface CatalogSearchPlan {
  original: string;
  hints: TitleHints;
  resolvedWork: CatalogCandidate | null;
  status: ResolveResult['status'];
  seedQueries: string[];
  matchTerms: CatalogMatchTerm[];
  displayTitle: string;
  alternatives: Alternative[];
  matchedAlias: string | null;
  keywordTermSets?: string[][];
  resolutionCacheHit?: boolean;
  resolutionSource?: 'resolution-cache' | 'resolver' | 'wikipedia';
  wikiFallback?: CatalogWikiFallbackInfo;
}

export interface BuildPlanOptions {
  dataSource?: DataSource;
  fallbackTermSets?: string[][];
  aliases?: CatalogAliasRow[];
  resolve?: (query: string) => Promise<ResolveResult>;
  fetch?: FetchLike;
  now?: Date;
  policyVersion?: number;
  skipCache?: boolean;
  enableWikipediaFallback?: boolean;
}

export type CatalogMatchTier =
  | 'canonical'
  | 'wiki_alias'
  | 'translit_alias'
  | 'skeleton'
  | 'none';

export interface CatalogMatchScore {
  score: number;
  tier: CatalogMatchTier;
  canonical: boolean;
  wikiAlias: boolean;
  latinAlias: boolean;
  skeleton: boolean;
  retainedLetters: number;
  matchedText: string | null;
  matchedTermText: string | null;
  matchedSource: string | null;
  matchedNorm: string | null;
  similarity: number;
}

const TRUSTED_SOURCES = new Set([
  'wikidata-label',
  'wiki-redirect',
  'original_title',
  'wikidata_alias_fa',
  'wikidata_alias_en'
]);

const WIKI_ALIAS_SOURCES = new Set([
  'wikidata-label',
  'wiki-redirect',
  'original_title',
  'wikidata_alias_fa',
  'wikidata_alias_en'
]);

const INTENT_ONLY_WORDS = new Set([
  'فیلم', 'سریال', 'انیمیشن', 'انیمه', 'کارتون', 'برنامه', 'شو',
  'دانلود', 'دوبله', 'زیرنویس', 'رایگان', 'کامل', 'نسخه',
  'قسمت', 'فصل',
  'movie', 'movies', 'film', 'films', 'series', 'serie', 'anime', 'animation',
  'cartoon', 'cartoons', 'program', 'show', 'download', 'downloaded',
  'dubbed', 'dub', 'sub', 'subbed', 'subtitle', 'subtitles',
  'free', 'complete', 'full', 'version', 'episode', 'season',
  'hd', 'fhd', '1080p', '720p', '480p'
]);

const MAX_MATCH_TERMS = 20;
const MAX_SEED_QUERIES = 6;

function cleanText(value: unknown): string {
  return String(value ?? '').trim();
}

function detectLang(text: string): 'fa' | 'latin' {
  return /[\u0600-\u06FF\u0750-\u077F\u08A0-\u08FF]/.test(text) ? 'fa' : 'latin';
}

function toTrust(value: unknown): number | null {
  if (value === null || value === undefined || value === '') return null;
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
}

function isIntentOnly(text: string): boolean {
  const tokens = normalizeFa(text).split(' ').filter(Boolean);
  if (!tokens.length) return true;
  return tokens.every((token) => INTENT_ONLY_WORDS.has(token));
}

export function makeCatalogMatchTerm(
  text: string,
  lang: 'fa' | 'latin',
  source: string | null,
  trust: number | null,
  canonical: boolean
): CatalogMatchTerm {
  const faNorm = normalizeFa(text);
  const latinNorm = normalizeLatin(text);
  return {
    text,
    lang: lang === 'fa' ? 'fa' : 'latin',
    source,
    trust,
    canonical,
    norm: lang === 'fa' ? faNorm : latinNorm,
    compact: lang === 'fa' ? compactFa(text) : compactLatin(text),
    skeleton: lang === 'fa' ? skeletonFa(text) : skeletonLatin(text),
    latinNorm,
    latinCompact: compactLatin(text),
    latinSkeleton: skeletonLatin(text)
  };
}

function aliasTextFromRow(row: CatalogAliasRow | CatalogCandidate): string {
  const record = row as Record<string, unknown>;
  const candidate = record.text ?? record.alias ?? record.title ?? record.title_fa ?? record.title_en;
  return cleanText(candidate);
}

function aliasLangFromRow(row: CatalogAliasRow): 'fa' | 'latin' {
  const raw = cleanText(row.lang).toLowerCase();
  const text = cleanText(row.text);
  if (raw.includes('latn') || raw === 'en' || raw.startsWith('en-')) return 'latin';
  if (!text) return 'fa';
  return detectLang(text);
}

function sourcePreference(source: string | null): number {
  switch ((source || '').toLowerCase()) {
    case 'wikidata-label':
      return 0;
    case 'wiki-redirect':
      return 0;
    case 'original_title':
      return 1;
    case 'wikidata_alias_fa':
    case 'wikidata_alias_en':
      return 2;
    case 'translit':
      return 5;
    default:
      return 3;
  }
}

function sortAliasRows(rows: CatalogAliasRow[]): CatalogAliasRow[] {
  return [...rows].sort((left, right) => {
    const leftActive = left.active === false ? 1 : 0;
    const rightActive = right.active === false ? 1 : 0;
    if (leftActive !== rightActive) return leftActive - rightActive;
    const preference = sourcePreference(cleanText(left.source)) - sourcePreference(cleanText(right.source));
    if (preference !== 0) return preference;
    const leftTrust = toTrust(left.trust) ?? 0;
    const rightTrust = toTrust(right.trust) ?? 0;
    if (rightTrust !== leftTrust) return rightTrust - leftTrust;
    return cleanText(left.text).localeCompare(cleanText(right.text));
  });
}

function normalizeSeedKey(query: string): string {
  return cleanText(query).replace(/\s+/g, ' ').toLowerCase();
}

function formatHashtag(title: string): string {
  const cleaned = title.trim().replace(/\s+/g, '_').replace(/#/g, '');
  return cleaned ? `#${cleaned}` : '';
}

function buildResolvedSeedQueries(rawInput: string, work: CatalogCandidate, aliases: CatalogAliasRow[]): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  const add = (value: unknown): void => {
    const query = cleanText(value).replace(/\s+/g, ' ');
    if (!query) return;
    const key = normalizeSeedKey(query);
    if (!key || seen.has(key)) return;
    seen.add(key);
    out.push(query);
  };

  const titleFa = cleanText(work.title_fa);
  const titleEn = cleanText(work.title_en);
  const year = work.year ?? work.release_year ?? null;

  add(rawInput);
  add(titleFa);
  if (titleFa && year !== null && year !== undefined && String(year).trim()) add(`${titleFa} ${year}`);
  if (titleEn && normalizeSeedKey(titleEn) !== normalizeSeedKey(titleFa)) add(titleEn);

  const trustedAliases = sortAliasRows(
    aliases.filter((row) => {
      if (row.active === false) return false;
      const text = cleanText(row.text);
      if (!text || isIntentOnly(text)) return false;
      const trust = toTrust(row.trust);
      const source = cleanText(row.source);
      return (trust !== null && trust >= 7) || TRUSTED_SOURCES.has(source) || source === 'translit';
    })
  ).filter((row) => cleanText(row.source).toLowerCase() !== 'translit' || cleanText(row.lang).toLowerCase() !== 'fa');

  for (const row of trustedAliases) {
    if (out.length >= 5) break;
    add(row.text);
  }
  if (titleFa) add(formatHashtag(titleFa));

  return out.slice(0, MAX_SEED_QUERIES);
}

function buildResolvedMatchTerms(work: CatalogCandidate, aliases: CatalogAliasRow[]): CatalogMatchTerm[] {
  const out: CatalogMatchTerm[] = [];
  const seen = new Set<string>();
  const add = (term: CatalogMatchTerm): void => {
    if (!term.text || isIntentOnly(term.text)) return;
    if (!term.compact && !term.latinCompact) return;
    const key = `${term.lang}\u0000${term.norm}\u0000${term.compact}`;
    if (seen.has(key)) return;
    seen.add(key);
    out.push(term);
  };

  const titleFa = cleanText(work.title_fa);
  if (titleFa) add(makeCatalogMatchTerm(titleFa, 'fa', 'canonical', 100, true));

  const sorted = sortAliasRows(aliases.filter((row) => {
    if (row.active === false) return false;
    const text = cleanText(row.text);
    if (!text || isIntentOnly(text)) return false;
    const trust = toTrust(row.trust);
    const source = cleanText(row.source);
    return (trust !== null && trust >= 7) || TRUSTED_SOURCES.has(source);
  }));

  for (const row of sorted) {
    if (out.length >= MAX_MATCH_TERMS) break;
    const text = cleanText(row.text);
    add(makeCatalogMatchTerm(
      text,
      aliasLangFromRow(row),
      cleanText(row.source) || null,
      toTrust(row.trust),
      false
    ));
  }

  if (out.length < MAX_MATCH_TERMS) {
    for (const row of sorted) {
      if (out.length >= MAX_MATCH_TERMS) break;
      const source = cleanText(row.source).toLowerCase();
      const lang = aliasLangFromRow(row);
      if (source !== 'translit' && lang !== 'latin') continue;
      const text = cleanText(row.text);
      add(makeCatalogMatchTerm(text, 'latin', cleanText(row.source) || 'translit', toTrust(row.trust), false));
    }
  }

  if (titleFa && out.length < MAX_MATCH_TERMS) {
    const hasLatin = out.some((term) => term.lang === 'latin');
    if (!hasLatin) {
      for (const variant of transliterateFaToLatin(titleFa)) {
        if (out.length >= MAX_MATCH_TERMS) break;
        add(makeCatalogMatchTerm(variant, 'latin', 'translit', 60, false));
      }
    }
  }

  for (const row of sorted) {
    if (out.length >= MAX_MATCH_TERMS) break;
    if (aliasLangFromRow(row) !== 'latin') continue;
    add(makeCatalogMatchTerm(cleanText(row.text), 'latin', cleanText(row.source) || null, toTrust(row.trust), false));
  }

  return out.slice(0, MAX_MATCH_TERMS);
}

function fallbackMatchTerms(fallbackTermSets?: string[][]): CatalogMatchTerm[] {
  if (!fallbackTermSets?.length) return [];
  const out: CatalogMatchTerm[] = [];
  const seen = new Set<string>();
  for (const set of fallbackTermSets) {
    for (const raw of set) {
      const text = cleanText(raw);
      if (!text) continue;
      const lang = detectLang(text);
      const term = makeCatalogMatchTerm(text, lang, 'fallback', null, false);
      const key = `${term.lang}\u0000${term.norm}\u0000${term.compact}`;
      if (seen.has(key)) continue;
      seen.add(key);
      out.push(term);
      if (out.length >= MAX_MATCH_TERMS) return out;
    }
  }
  return out;
}


export function buildUnresolvedCatalogSearchPlan(
  rawInput: string,
  fallbackTermSets?: string[][]
): CatalogSearchPlan {
  const original = cleanText(rawInput);
  const hints = stripIntentAndParse(original);
  return {
    original,
    hints,
    resolvedWork: null,
    status: 'unresolved',
    seedQueries: original ? [original] : [],
    matchTerms: fallbackMatchTerms(fallbackTermSets),
    displayTitle: original,
    alternatives: [],
    matchedAlias: null,
    keywordTermSets: fallbackTermSets
  };
}

export function buildCatalogSearchPlanFromResolution(
  rawInput: string,
  resolution: ResolveResult,
  aliases: CatalogAliasRow[] = [],
  fallbackTermSets?: string[][]
): CatalogSearchPlan {
  const original = cleanText(rawInput);
  const hints = resolution.hints;
  const resolvedWork = resolution.status === 'resolved' ? resolution.work : null;
  const aliasList = Array.isArray(aliases) ? aliases : [];
  const fallbackTerms = fallbackTermSets?.length
    ? fallbackTermSets
    : (() => {
        const core = hints.core || original;
        return core ? [[core]] : [];
      })();

  if (resolvedWork) {
    const displayTitle = cleanText(resolvedWork.title_fa)
      || cleanText(resolvedWork.title_en)
      || cleanText(resolution.matchedAlias)
      || original;
    return {
      original,
      hints,
      resolvedWork,
      status: resolution.status,
      seedQueries: buildResolvedSeedQueries(original, resolvedWork, aliasList),
      matchTerms: buildResolvedMatchTerms(resolvedWork, aliasList),
      displayTitle,
      alternatives: resolution.alternatives || [],
      matchedAlias: resolution.matchedAlias || null
    };
  }

  return {
    original,
    hints,
    resolvedWork: null,
    status: resolution.status,
    seedQueries: original ? [original] : [],
    matchTerms: fallbackMatchTerms(fallbackTerms),
    displayTitle: original,
    alternatives: resolution.alternatives || [],
    matchedAlias: resolution.matchedAlias || null,
    keywordTermSets: fallbackTermSets
  };
}

async function queryAliasRows(dataSource: DataSource, workId: unknown): Promise<CatalogAliasRow[]> {
  if (workId === null || workId === undefined || workId === '') return [];
  const rows = await dataSource.query(
    `SELECT a.text, a.lang, a.source, a.trust, a.active,
            a.norm, a.compact, a.skeleton, a.latin_compact, a.latin_skeleton
       FROM media_alias a
      WHERE a.work_id = $1
        AND a.active
      ORDER BY a.trust DESC NULLS LAST, a.text ASC`,
    [workId]
  );
  const out: CatalogAliasRow[] = Array.isArray(rows) ? rows as CatalogAliasRow[] : [];
  try {
    const learned = await dataSource.query(
      `SELECT l.text, l.lang, l.source, l.trust, l.active
         FROM learned_alias l
        WHERE l.work_id = $1
          AND l.active
        ORDER BY l.evidence_count DESC, l.text ASC`,
      [workId]
    );
    if (Array.isArray(learned)) out.push(...(learned as CatalogAliasRow[]));
  } catch {
    // learned_alias is optional until the additive migration is applied.
  }
  return out;
}

function cachedPlanFromRow(
  cached: CachedResolutionRow,
  original: string,
  hints: TitleHints,
  fallbackTermSets?: string[][]
): CatalogSearchPlan | null {
  const payload = cached.plan || {} as CachedResolutionRow['plan'];
  const status = String(payload.status || cached.status || 'unresolved').toLowerCase();
  const displayTitle = cleanText(payload.displayTitle) || original;
  if (status === 'ambiguous') {
    const base = buildUnresolvedCatalogSearchPlan(original, fallbackTermSets);
    return {
      ...base,
      status: 'ambiguous',
      displayTitle,
      alternatives: Array.isArray(payload.alternatives) ? payload.alternatives : [],
      matchedAlias: payload.matchedAlias ?? null
    };
  }
  if (status === 'unresolved') {
    const base = buildUnresolvedCatalogSearchPlan(original, fallbackTermSets);
    return {
      ...base,
      status: 'unresolved',
      displayTitle,
      matchedAlias: payload.matchedAlias ?? null
    };
  }
  return null;
}

async function cachedResolvedPlanFromRow(
  cached: CachedResolutionRow,
  original: string,
  hints: TitleHints,
  options: BuildPlanOptions,
  dataSource: DataSource
): Promise<CatalogSearchPlan | null> {
  const payload = cached.plan || {} as CachedResolutionRow['plan'];
  const workId = payload.workId ?? cached.work_id;
  if (workId === null || workId === undefined || workId === '') return null;
  const liveWork = await queryCatalogWorkById(dataSource, workId);
  const work = liveWork;
  if (!work) return null;
  let aliases: CatalogAliasRow[] = [];
  try {
    aliases = await queryAliasRows(dataSource, work.id);
  } catch {
    aliases = [];
  }
  const seeds = Array.isArray(payload.seeds) && payload.seeds.length
    ? (payload.seeds as string[]).filter(Boolean).slice(0, MAX_SEED_QUERIES)
    : buildResolvedSeedQueries(original, work, aliases);
  const displayTitle = cleanText(payload.displayTitle)
    || cleanText(work.title_fa)
    || cleanText(work.title_en)
    || cleanText(payload.matchedAlias)
    || original;
  return {
    original,
    hints,
    resolvedWork: work,
    status: 'resolved',
    seedQueries: seeds,
    matchTerms: buildResolvedMatchTerms(work, aliases),
    displayTitle,
    alternatives: [],
    matchedAlias: payload.matchedAlias ?? null
  };
}

export async function buildCatalogSearchPlan(
  rawInput: string,
  options: BuildPlanOptions = {}
): Promise<CatalogSearchPlan> {
  const original = cleanText(rawInput);
  const hints = stripIntentAndParse(original);
  const lookupText = hints.core || original;
  const ownsDataSource = !options.dataSource && !options.resolve;
  const dataSource = options.dataSource || (ownsDataSource ? createCatalogDataSource() : null);
  const now = options.now ?? new Date();
  const policyVersion = options.policyVersion ?? CATALOG_POLICY_VERSION;
  const queryKey = resolutionQueryKey(original);
  const cacheEnabled = Boolean(dataSource && !options.skipCache && queryKey);
  let initializedHere = false;

  try {
    if (
      dataSource
      && !(dataSource as unknown as { isInitialized?: boolean }).isInitialized
      && typeof dataSource.initialize === 'function'
    ) {
      await dataSource.initialize();
      initializedHere = true;
    }

    if (cacheEnabled && dataSource) {
      const cached = await readSearchResolutionCache(dataSource, queryKey, policyVersion, now);
      if (cached) {
        const cachedResolved = await cachedResolvedPlanFromRow(cached, original, hints, options, dataSource);
        if (cachedResolved) {
          return {
            ...cachedResolved,
            resolutionCacheHit: true,
            resolutionSource: 'resolution-cache',
            wikiFallback: { attempted: false, disposition: 'cache-hit' }
          };
        }
        const cachedSimple = cachedPlanFromRow(cached, original, hints, options.fallbackTermSets);
        if (cachedSimple) {
          return {
            ...cachedSimple,
            resolutionCacheHit: true,
            resolutionSource: 'resolution-cache',
            wikiFallback: { attempted: false, disposition: 'cache-hit' }
          };
        }
      }
    }

    let resolution = options.resolve
      ? await options.resolve(lookupText)
      : await resolveTitle(lookupText, {
          dataSource: dataSource!,
          hints
        });
    let resolutionSource: CatalogSearchPlan['resolutionSource'] = 'resolver';
    let wikiFallback: CatalogWikiFallbackInfo = { attempted: false, disposition: 'not-needed' };

    if (resolution.status === 'unresolved') {
      if (!dataSource || options.enableWikipediaFallback === false) {
        wikiFallback = { attempted: false, disposition: 'disabled' };
      } else if (typeof dataSource.query !== 'function') {
        wikiFallback = { attempted: false, disposition: 'error', detail: 'catalog data source unavailable' };
      } else {
        const tracker: { info: WikipediaAttemptInfo | null } = { info: null };
        try {
          const wikiResolution = await resolveTitleFromWikipedia(lookupText, {
            dataSource,
            fetch: options.fetch,
            hints,
            surfaceForm: lookupText,
            now,
            onDisposition: (info) => {
              tracker.info = info;
            }
          });
          const info = tracker.info;
          if (wikiResolution) {
            resolution = wikiResolution;
            resolutionSource = 'wikipedia';
            wikiFallback = {
              attempted: true,
              disposition: 'accepted',
              title: wikiResolution.work?.title_fa ?? wikiResolution.work?.title_en ?? null,
              qid: wikiResolution.work?.qid ?? null
            };
          } else if (info) {
            wikiFallback = {
              attempted: info.attempted,
              disposition: info.disposition,
              title: info.title ?? null,
              qid: info.qid ?? null,
              detail: info.detail ?? null
            };
          } else {
            wikiFallback = { attempted: true, disposition: 'no-candidate' };
          }
        } catch (err) {
          wikiFallback = {
            attempted: true,
            disposition: 'error',
            detail: err instanceof Error ? err.message : String(err)
          };
        }
      }
    }

    let aliases = options.aliases;
    if (!aliases && resolution.status === 'resolved' && resolution.work?.id !== null && resolution.work?.id !== undefined && dataSource) {
      try {
        aliases = await queryAliasRows(dataSource, resolution.work.id);
      } catch {
        aliases = [];
      }
    }

    const basePlan = buildCatalogSearchPlanFromResolution(
      original,
      resolution,
      aliases || [],
      options.fallbackTermSets
    );
    const plan: CatalogSearchPlan = {
      ...basePlan,
      resolutionCacheHit: false,
      resolutionSource,
      wikiFallback
    };

    if (cacheEnabled && dataSource) {
      const workId = plan.resolvedWork?.id ?? null;
      const payload = {
        seeds: plan.seedQueries,
        matchTerms: plan.matchTerms,
        displayTitle: plan.displayTitle,
        workId,
        work: plan.resolvedWork ?? null,
        status: plan.status,
        alternatives: plan.alternatives,
        matchedAlias: plan.matchedAlias ?? null
      };
      await writeSearchResolutionCache(dataSource, {
        queryKey,
        workId,
        status: plan.status,
        plan: payload,
        hints: sanitizeHintsForCache(hints),
        policyVersion,
        now
      });
    }

    return plan;
  } finally {
    if (dataSource && ownsDataSource && (initializedHere || dataSource.isInitialized)) {
      await dataSource.destroy();
    }
  }
}

function sanitizeHintsForCache(hints: unknown): TitleHints {
  const source = hints && typeof hints === 'object' ? hints as Record<string, unknown> : {};
  const core = cleanText(source.core);
  const intentTokens = Array.isArray(source.intentTokens)
    ? source.intentTokens.map((token) => cleanText(token)).filter(Boolean)
    : [];
  const numeric = (value: unknown): number | undefined => {
    const num = Number(value);
    return value !== null && value !== undefined && value !== '' && Number.isFinite(num) ? num : undefined;
  };
  const year = numeric(source.year);
  const season = numeric(source.season);
  const episode = numeric(source.episode);
  return {
    core,
    intentTokens,
    ...(year !== undefined ? { year } : {}),
    ...(season !== undefined ? { season } : {}),
    ...(episode !== undefined ? { episode } : {})
  };
}

function tokenizeNormalized(normalized: string): string[] {
  return normalized.split(' ').filter(Boolean);
}

function splitMatchSegments(text: string): string[] {
  const segments: string[] = [];
  for (const line of String(text ?? '').split(/\r\n|\r|\n/)) {
    const parts = line.split(/(?<=[.!?؟;؛۔…])\s+/u);
    for (const part of parts) {
      const trimmed = part.trim();
      if (trimmed) segments.push(trimmed);
    }
  }
  return segments;
}

function matchContiguousPhraseInSegment(text: string, term: CatalogMatchTerm): string | null {
  const script: 'fa' | 'latin' = term.lang === 'fa' ? 'fa' : 'latin';
  const normalized = script === 'fa' ? normalizeFa(text) : normalizeLatin(text);
  const tokens = tokenizeNormalized(normalized);
  const termTokens = tokenizeNormalized(term.norm);
  if (!tokens.length || !termTokens.length || !term.compact) return null;
  const size = termTokens.length;

  for (let i = 0; i + size <= tokens.length; i += 1) {
    let equal = true;
    for (let j = 0; j < size; j += 1) {
      if (tokens[i + j] !== termTokens[j]) {
        equal = false;
        break;
      }
    }
    if (equal) return tokens.slice(i, i + size).join(' ');
  }

  for (const token of tokens) {
    if (token === term.compact) return token;
  }

  if (size >= 2) {
    for (let i = 0; i + size <= tokens.length; i += 1) {
      const compactWindow = tokens.slice(i, i + size).join('');
      if (compactWindow === term.compact) return tokens.slice(i, i + size).join(' ');
    }
  }

  return null;
}

function matchContiguousPhrase(text: string, term: CatalogMatchTerm): string | null {
  for (const segment of splitMatchSegments(text)) {
    const matched = matchContiguousPhraseInSegment(segment, term);
    if (matched) return matched;
  }
  return null;
}

function scoreForTerm(term: CatalogMatchTerm): { score: number; tier: CatalogMatchTier } {
  if (term.canonical) return { score: 100, tier: 'canonical' };
  const source = (term.source || '').toLowerCase();
  if (WIKI_ALIAS_SOURCES.has(source)) return { score: 90, tier: 'wiki_alias' };
  if (term.lang === 'latin' || source === 'translit') return { score: 80, tier: 'translit_alias' };
  return { score: 80, tier: 'translit_alias' };
}

function skeletonScore(text: string, term: CatalogMatchTerm): {
  matchedText: string;
  retainedLetters: number;
} | null {
  const script: 'fa' | 'latin' = term.lang === 'fa' ? 'fa' : 'latin';
  const termTokenCount = Math.max(1, tokenizeNormalized(term.norm).length);
  const minSize = Math.max(1, termTokenCount - 1);
  const maxSize = Math.min(4, termTokenCount + 1);

  for (const segment of splitMatchSegments(text)) {
    const normalized = script === 'fa' ? normalizeFa(segment) : normalizeLatin(segment);
    const tokens = tokenizeNormalized(normalized);
    if (!tokens.length) continue;
    for (let size = minSize; size <= maxSize; size += 1) {
      for (let i = 0; i + size <= tokens.length; i += 1) {
        const surface = tokens.slice(i, i + size).join(' ');
        const surfaceNorm = script === 'fa' ? normalizeFa(surface) : normalizeLatin(surface);
        const guard = compareSkeletonGuard(term.norm, surfaceNorm, script);
        if (guard.skeletonEqual) {
          return {
            matchedText: surface,
            retainedLetters: guard.retainedLetters
          };
        }
      }
    }
  }

  return null;
}

function compactStringSimilarity(left: string, right: string): number {
  if (!left && !right) return 0;
  if (left === right) return 1;
  if (!left || !right) return 0;
  const maxLen = Math.max(Array.from(left).length, Array.from(right).length);
  const editSimilarity = maxLen ? 1 - levenshtein(left, right) / maxLen : 0;
  return Math.max(trigramSimilarity(left, right), editSimilarity);
}

export function catalogMatchScore(messageText: string, plan: CatalogSearchPlan): CatalogMatchScore {
  const text = String(messageText ?? '');
  const none: CatalogMatchScore = {
    score: 0,
    tier: 'none',
    canonical: false,
    wikiAlias: false,
    latinAlias: false,
    skeleton: false,
    retainedLetters: 0,
    matchedText: null,
    matchedTermText: null,
    matchedSource: null,
    matchedNorm: null,
    similarity: 0
  };
  if (!text.trim() || !plan?.resolvedWork || !plan.matchTerms?.length) return none;

  let best: CatalogMatchScore = none;
  for (const term of plan.matchTerms) {
    const matched = matchContiguousPhrase(text, term);
    if (!matched) continue;
    const { score, tier } = scoreForTerm(term);
    const similarity = term.compact ? compactStringSimilarity(term.compact, compactForTermScript(matched, term.lang)) : 1;
    if (score > best.score) {
      best = {
        score,
        tier,
        canonical: tier === 'canonical',
        wikiAlias: tier === 'wiki_alias',
        latinAlias: term.lang === 'latin' || (term.source || '').toLowerCase() === 'translit',
        skeleton: false,
        retainedLetters: 0,
        matchedText: matched,
        matchedTermText: term.text,
        matchedSource: term.source,
        matchedNorm: term.norm,
        similarity: Math.max(similarity, 0)
      };
    }
    if (best.score === 100) return best;
  }
  if (best.score > 0) return best;

  for (const term of plan.matchTerms) {
    const skeleton = skeletonScore(text, term);
    if (!skeleton) continue;
    const similarity = term.compact
      ? compactStringSimilarity(term.compact, compactForTermScript(skeleton.matchedText, term.lang))
      : 0;
    return {
      score: 70,
      tier: 'skeleton',
      canonical: false,
      wikiAlias: false,
      latinAlias: term.lang === 'latin',
      skeleton: true,
      retainedLetters: skeleton.retainedLetters,
      matchedText: skeleton.matchedText,
      matchedTermText: term.text,
      matchedSource: term.source,
      matchedNorm: term.norm,
      similarity
    };
  }

  return none;
}

export const MEDIA_MATCH_FIELDS = ['fileName', 'title', 'performer', 'mimeType', 'type'] as const;

export function catalogMatchFieldsFromMediaMetadata(metadata: unknown): string[] {
  if (!metadata) return [];
  let value = metadata;
  if (typeof value === 'string') {
    try {
      value = JSON.parse(value);
    } catch {
      return [];
    }
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) return [];
  const record = value as Record<string, unknown>;
  const fields: string[] = [];
  for (const key of MEDIA_MATCH_FIELDS) {
    const raw = record[key];
    if (typeof raw === 'string' && raw.trim()) fields.push(raw);
  }
  return fields;
}

export function catalogMatchScoreForFields(
  fields: readonly unknown[],
  plan: CatalogSearchPlan
): CatalogMatchScore {
  let best: CatalogMatchScore | null = null;
  for (const field of fields) {
    if (typeof field !== 'string' || !field.trim()) continue;
    const score = catalogMatchScore(field, plan);
    if (!best || score.score > best.score) best = score;
  }
  if (best) return best;
  return catalogMatchScore('', plan);
}

function compactForTermScript(text: string, lang: 'fa' | 'latin'): string {
  return lang === 'fa' ? compactFa(text) : compactLatin(text);
}

export function findNovelAliasCandidate(
  plan: CatalogSearchPlan,
  match: CatalogMatchScore
): { text: string; lang: 'fa' | 'latin'; similarity: number; norm: string; compact: string; skeleton: string; latinCompact: string | null; latinSkeleton: string | null } | null {
  if (!plan.resolvedWork || !match.matchedText) return null;
  if (!match.canonical && !match.wikiAlias && !match.latinAlias && !match.skeleton) return null;
  const surface = cleanText(match.matchedText);
  if (!surface || isIntentOnly(surface)) return null;
  const lang = detectLang(surface);
  const norm = lang === 'fa' ? normalizeFa(surface) : normalizeLatin(surface);
  const compact = lang === 'fa' ? compactFa(surface) : compactLatin(surface);
  if (!compact) return null;

  for (const term of plan.matchTerms || []) {
    if (term.lang !== lang) continue;
    if (term.norm === norm || term.compact === compact) return null;
  }

  const reference = plan.matchTerms.find((term) => term.canonical)
    || plan.matchTerms.find((term) => term.lang === lang)
    || plan.matchTerms[0];
  if (!reference) return null;
  const similarity = compactStringSimilarity(reference.compact, compact);
  if (similarity < 0.8 - 1e-9) return null;

  return {
    text: surface,
    lang,
    similarity,
    norm,
    compact,
    skeleton: lang === 'fa' ? skeletonFa(surface) : skeletonLatin(surface),
    latinCompact: lang === 'latin' ? compactLatin(surface) : null,
    latinSkeleton: lang === 'latin' ? skeletonLatin(surface) : null
  };
}
