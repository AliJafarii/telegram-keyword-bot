import { DataSource } from 'typeorm';
import {
  TitleHints,
  compactFa,
  compactLatin,
  normalizeFa,
  normalizeLatin,
  skeletonFa,
  skeletonLatin,
  stripIntentAndParse
} from '../search/persian-text';
import { createCatalogDataSource } from '../database/catalog-data-source';

export type { TitleHints } from '../search/persian-text';

export interface CatalogCandidate {
  id?: number | string | null;
  qid?: string | null;
  kind?: string | null;
  is_animation?: boolean | null;
  title_fa?: string | null;
  title_en?: string | null;
  alias?: string | null;
  title?: string | null;
  script?: string | null;
  year?: number | string | null;
  release_year?: number | string | null;
  season?: number | string | null;
  episode?: number | string | null;
  norm?: string | null;
  compact?: string | null;
  skeleton?: string | null;
  norm_fa?: string | null;
  compact_fa?: string | null;
  skeleton_fa?: string | null;
  norm_latin?: string | null;
  latin_norm?: string | null;
  compact_latin?: string | null;
  latin_compact?: string | null;
  skeleton_latin?: string | null;
  latin_skeleton?: string | null;
  pg_similarity?: number | string | null;
  [key: string]: unknown;
}

export interface ScoreComponents {
  total: number;
  stage: 'exact_full' | 'exact_core' | 'compact' | 'fuzzy' | 'none';
  exactNorm: boolean;
  exactCompact: boolean;
  editDistance: number | null;
  maxEditDistance: number;
  trigram: number | null;
  skeletonEqual: boolean;
  skeletonRetained: number;
  hintBoost: number;
  coreLength: number;
}

export interface Alternative {
  kind: string | null;
  year: number | null;
  title_fa: string | null;
  title_en: string | null;
}

export interface ResolveResult {
  status: 'resolved' | 'ambiguous' | 'unresolved';
  work: CatalogCandidate | null;
  matchedAlias: string | null;
  score: ScoreComponents;
  alternatives: Alternative[];
  hints: TitleHints;
  searchedCore: string;
}

export interface ResolveOptions {
  dataSource?: DataSource;
  hints?: Partial<TitleHints>;
}

export interface InternalKeys {
  alias: string;
  norm: string;
  compact: string;
  skeleton: string;
}

interface RankedCandidate {
  row: CatalogCandidate;
  keys: InternalKeys;
  score: ScoreComponents;
  workKey: string;
  hintBoost: number;
}

const LIFECYCLE_OPTION_KEYS = new Set(['dataSource', 'hints']);

function isDataSourceLike(value: unknown): value is DataSource {
  return Boolean(value)
    && typeof value === 'object'
    && typeof (value as DataSource).query === 'function'
    && (typeof (value as DataSource).initialize === 'function' || 'isInitialized' in (value as object));
}

function toNumberOrNull(value: unknown): number | null {
  if (value === null || value === undefined || value === '') return null;
  const num = Number(value);
  return Number.isFinite(num) ? num : null;
}

function parseHints(rawInput: unknown, overrides?: Partial<TitleHints>): TitleHints {
  const base = stripIntentAndParse(rawInput);
  if (!overrides) return base;
  return {
    ...base,
    ...overrides,
    core: overrides.core !== undefined ? overrides.core : base.core,
    intentTokens: overrides.intentTokens !== undefined ? overrides.intentTokens : base.intentTokens
  };
}

function detectScript(core: string, rawInput: unknown): 'fa' | 'latin' {
  const sample = core || normalizeFa(rawInput);
  return /[\u0600-\u06FF\u0750-\u077F\u08A0-\u08FF]/.test(sample) ? 'fa' : 'latin';
}

function safeString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  const text = String(value);
  return text.length ? text : null;
}

function workIdentity(row: CatalogCandidate): string {
  if (row.qid) return `qid:${String(row.qid)}`;
  if (row.id !== null && row.id !== undefined) return `id:${String(row.id)}`;
  return `title:${row.title_fa || ''}|${row.title_en || ''}|${row.kind || ''}`;
}

function derivativeName(script: 'fa' | 'latin', kind: 'norm' | 'compact' | 'skeleton'): string {
  if (script === 'fa') return `${kind}_fa`;
  if (kind === 'norm') return 'latin_norm';
  return `latin_${kind}`;
}

function computeKeys(row: CatalogCandidate, script: 'fa' | 'latin'): InternalKeys {
  const alias = safeString(
    row.alias
    ?? row.title
    ?? (script === 'fa' ? row.title_fa : (row.title_en ?? row.title_fa))
    ?? row.title_fa
    ?? row.title_en
  ) || '';

  const pick = (kind: 'norm' | 'compact' | 'skeleton'): string | null => {
    const specific = derivativeName(script, kind);
    const alternatives: Array<unknown> = script === 'fa'
      ? [row[specific], row[kind]]
      : kind === 'norm'
        ? [row[specific], row.norm_latin, row.norm]
        : kind === 'compact'
          ? [row[specific], row.compact_latin, row[kind]]
          : [row[specific], row.skeleton_latin, row[kind]];
    for (const value of alternatives) {
      if (typeof value === 'string' && value.length) return value;
    }
    return null;
  };

  const normValue = pick('norm');
  const compactValue = pick('compact');
  const skeletonValue = pick('skeleton');

  const computedNorm = script === 'fa' ? normalizeFa(alias) : normalizeLatin(alias);
  const computedCompact = script === 'fa' ? compactFa(alias) : compactLatin(alias);
  const computedSkeleton = script === 'fa' ? skeletonFa(alias) : skeletonLatin(alias);

  return {
    alias,
    norm: normValue ?? computedNorm,
    compact: compactValue ?? computedCompact,
    skeleton: skeletonValue ?? computedSkeleton
  };
}

export function levenshtein(a: string, b: string): number {
  const source = Array.from(a);
  const target = Array.from(b);
  if (!source.length) return target.length;
  if (!target.length) return source.length;
  let previous = new Array<number>(target.length + 1);
  let current = new Array<number>(target.length + 1);
  for (let j = 0; j <= target.length; j++) previous[j] = j;
  for (let i = 1; i <= source.length; i++) {
    current[0] = i;
    for (let j = 1; j <= target.length; j++) {
      const cost = source[i - 1] === target[j - 1] ? 0 : 1;
      current[j] = Math.min(previous[j] + 1, current[j - 1] + 1, previous[j - 1] + cost);
    }
    const swap = previous;
    previous = current;
    current = swap;
  }
  return previous[target.length];
}

function trigrams(value: string): Set<string> {
  const chars = Array.from(value);
  const grams = new Set<string>();
  const padded = [' ', ' ', ...chars, ' '];
  for (let i = 0; i + 2 < padded.length; i++) {
    grams.add(padded.slice(i, i + 3).join(''));
  }
  return grams;
}

export function trigramSimilarity(a: string, b: string): number {
  if (a === b) return a.length ? 1 : 0;
  const first = trigrams(a);
  const second = trigrams(b);
  if (!first.size || !second.size) return 0;
  let shared = 0;
  for (const gram of first) {
    if (second.has(gram)) shared++;
  }
  const union = first.size + second.size - shared;
  return union === 0 ? 0 : shared / union;
}

interface SkeletonToken {
  ch: string;
  dropped: boolean;
}

const PERSIAN_SKELETON_DROP = new Set(['\u0627', '\u0648', '\u06CC', '\u0647']);

function skeletonTokens(normalized: string, script: 'fa' | 'latin'): SkeletonToken[] {
  const tokens: SkeletonToken[] = [];
  if (script === 'fa') {
    for (const ch of Array.from(normalized)) {
      if (/\s/.test(ch)) continue;
      tokens.push({ ch, dropped: PERSIAN_SKELETON_DROP.has(ch) });
    }
    return tokens;
  }
  for (const word of normalized.split(/\s+/).filter(Boolean)) {
    const chars = Array.from(word);
    const muteH = chars.length >= 2
      && chars[chars.length - 1].toLowerCase() === 'h'
      && chars[chars.length - 2].toLowerCase() === 'e';
    chars.forEach((ch, index) => {
      const dropped = /[aeiou]/i.test(ch) || (muteH && index === chars.length - 1);
      tokens.push({ ch, dropped });
    });
  }
  return tokens;
}

function skeletonFromTokens(tokens: SkeletonToken[]): string {
  return tokens.filter((token) => !token.dropped).map((token) => token.ch).join('');
}

function restrictedEditDistance(left: SkeletonToken[], right: SkeletonToken[]): number | null {
  const INF = 1e9;
  const n = left.length;
  const m = right.length;
  let previous = new Array<number>(m + 1).fill(INF);
  previous[0] = 0;
  for (let j = 1; j <= m; j++) {
    previous[j] = right[j - 1].dropped ? previous[j - 1] + 1 : INF;
  }
  for (let i = 1; i <= n; i++) {
    const current = new Array<number>(m + 1).fill(INF);
    current[0] = left[i - 1].dropped ? previous[0] + 1 : INF;
    for (let j = 1; j <= m; j++) {
      const leftToken = left[i - 1];
      const rightToken = right[j - 1];
      let best = INF;
      if (leftToken.ch === rightToken.ch) {
        best = Math.min(best, previous[j - 1]);
      } else if (leftToken.dropped && rightToken.dropped) {
        best = Math.min(best, previous[j - 1] + 1);
      }
      if (leftToken.dropped) best = Math.min(best, previous[j] + 1);
      if (rightToken.dropped) best = Math.min(best, current[j - 1] + 1);
      current[j] = best;
    }
    previous = current;
  }
  return previous[m] >= INF ? null : previous[m];
}

export interface GuardedSkeletonComparison {
  skeletonEqual: boolean;
  restrictedDistance: number | null;
  retainedLetters: number;
}

export function compareSkeletonGuard(
  leftNormalized: string,
  rightNormalized: string,
  script: 'fa' | 'latin'
): GuardedSkeletonComparison {
  const leftTokens = skeletonTokens(leftNormalized, script);
  const rightTokens = skeletonTokens(rightNormalized, script);
  const leftSkeleton = skeletonFromTokens(leftTokens);
  const rightSkeleton = skeletonFromTokens(rightTokens);
  const retainedLetters = leftSkeleton.length;
  if (retainedLetters < 5 || leftSkeleton !== rightSkeleton) {
    return { skeletonEqual: false, restrictedDistance: null, retainedLetters };
  }
  const restrictedDistance = restrictedEditDistance(leftTokens, rightTokens);
  return {
    skeletonEqual: restrictedDistance !== null,
    restrictedDistance,
    retainedLetters
  };
}

const KIND_GROUPS: string[][] = [
  ['فیلم', 'movie', 'film', 'سینمایی', 'فیلمسینمایی'],
  ['سریال', 'series', 'tvseries', 'show', 'برنامه'],
  ['انیمیشن', 'animation', 'animated', 'کارتون', 'cartoon'],
  ['انیمه', 'anime']
];

function kindGroupForToken(token: string): string[] | null {
  const normalized = normalizeFa(token).replace(/\s+/g, '');
  if (!normalized) return null;
  for (const group of KIND_GROUPS) {
    if (group.some((member) => normalizeFa(member).replace(/\s+/g, '') === normalized)) {
      return group;
    }
  }
  return null;
}

function inferIntentKind(hints: TitleHints): string[] | null {
  for (const token of hints.intentTokens) {
    for (const piece of token.split(' ')) {
      const group = kindGroupForToken(piece);
      if (group) return group;
    }
  }
  return null;
}

function kindMatches(kind: unknown, group: string[] | null): boolean {
  if (!group) return false;
  const text = normalizeFa(kind).replace(/\s+/g, '');
  if (!text) return false;
  return group.some((member) => {
    const normalizedMember = normalizeFa(member).replace(/\s+/g, '');
    return text === normalizedMember || text.includes(normalizedMember);
  });
}

function isAnimationKindGroup(group: string[]): boolean {
  return group.some((member) => {
    const normalized = normalizeFa(member).replace(/\s+/g, '');
    return ['انیمیشن', 'animation', 'animated', 'کارتون', 'cartoon', 'انیمه', 'anime'].includes(normalized);
  });
}

function hintBoost(row: CatalogCandidate, hints: TitleHints, kindGroup: string[] | null): number {
  let boost = 0;
  const rowYear = toNumberOrNull(row.year ?? row.release_year);
  if (hints.year !== undefined && rowYear !== null && rowYear === hints.year) boost += 2;
  const kindMatched = Boolean(kindGroup)
    && (kindMatches(row.kind, kindGroup) || (row.is_animation === true && isAnimationKindGroup(kindGroup!)));
  if (kindMatched) boost += 1;
  return boost;
}

function makeScore(partial: Partial<ScoreComponents> & { stage: ScoreComponents['stage']; total: number }): ScoreComponents {
  return {
    total: partial.total,
    stage: partial.stage,
    exactNorm: partial.exactNorm ?? false,
    exactCompact: partial.exactCompact ?? false,
    editDistance: partial.editDistance ?? null,
    maxEditDistance: partial.maxEditDistance ?? 0,
    trigram: partial.trigram ?? null,
    skeletonEqual: partial.skeletonEqual ?? false,
    skeletonRetained: partial.skeletonRetained ?? 0,
    hintBoost: partial.hintBoost ?? 0,
    coreLength: partial.coreLength ?? 0
  };
}

function toWork(row: CatalogCandidate): CatalogCandidate {
  return {
    id: row.id ?? null,
    qid: row.qid ?? null,
    kind: row.kind ?? null,
    is_animation: row.is_animation ?? null,
    title_fa: row.title_fa ?? null,
    title_en: row.title_en ?? null,
    year: toNumberOrNull(row.year ?? row.release_year),
    season: toNumberOrNull(row.season),
    episode: toNumberOrNull(row.episode)
  };
}

function toAlternative(row: CatalogCandidate): Alternative {
  return {
    kind: row.kind ?? null,
    year: toNumberOrNull(row.year ?? row.release_year),
    title_fa: row.title_fa ?? null,
    title_en: row.title_en ?? null
  };
}

function dedupeByWork(list: RankedCandidate[]): RankedCandidate[] {
  const best = new Map<string, RankedCandidate>();
  const order: string[] = [];
  for (const candidate of list) {
    const existing = best.get(candidate.workKey);
    if (!existing) {
      best.set(candidate.workKey, candidate);
      order.push(candidate.workKey);
    } else if (
      candidate.score.total > existing.score.total
      || (candidate.score.total === existing.score.total && candidate.hintBoost > existing.hintBoost)
    ) {
      best.set(candidate.workKey, candidate);
    }
  }
  return order.map((key) => best.get(key)!).filter(Boolean);
}

function sortRanked(list: RankedCandidate[]): RankedCandidate[] {
  return [...list].sort((left, right) => {
    const byScore = right.score.total - left.score.total;
    if (Math.abs(byScore) > 1e-9) return byScore;
    const byHint = right.hintBoost - left.hintBoost;
    if (byHint !== 0) return byHint;
    return left.workKey.localeCompare(right.workKey);
  });
}

function resolveTieGroup(
  ranked: RankedCandidate[],
  hints: TitleHints
): RankedCandidate | 'ambiguous' {
  const distinct = sortRanked(dedupeByWork(ranked));
  if (!distinct.length) return 'ambiguous';
  if (distinct.length === 1) return distinct[0];

  const topTotal = distinct[0].score.total;
  const tied = distinct.filter((candidate) => topTotal - candidate.score.total <= 0.10 + 1e-9);

  if (tied.length === 1) return distinct[0];

  const maxHint = Math.max(...tied.map((candidate) => candidate.hintBoost));
  if (maxHint > 0) {
    const hintWinners = tied.filter((candidate) => candidate.hintBoost === maxHint);
    if (hintWinners.length === 1) return hintWinners[0];
  }

  return 'ambiguous';
}

function resolveExactList(
  rows: CatalogCandidate[],
  script: 'fa' | 'latin',
  stage: ScoreComponents['stage'],
  total: number,
  hints: TitleHints,
  coreCompact: string,
  coreSkeleton: string,
  kindGroup: string[] | null
): { result: ResolveResult | null } {
  if (!rows.length) return { result: null };
  const ranked: RankedCandidate[] = rows.map((row) => {
    const keys = computeKeys(row, script);
    const boost = hintBoost(row, hints, kindGroup);
    return {
      row,
      keys,
      workKey: workIdentity(row),
      hintBoost: boost,
      score: makeScore({
        stage,
        total,
        exactNorm: stage === 'exact_full' || stage === 'exact_core',
        exactCompact: stage === 'compact',
        coreLength: coreCompact.length,
        skeletonRetained: coreSkeleton.length,
        hintBoost: boost
      })
    };
  });

  const decision = resolveTieGroup(ranked, hints);
  const sorted = sortRanked(dedupeByWork(ranked));
  if (decision === 'ambiguous') {
    return {
      result: {
        status: 'ambiguous',
        work: null,
        matchedAlias: null,
        score: sorted[0]?.score ?? makeScore({ stage, total }),
        alternatives: sorted.slice(0, 5).map((candidate) => toAlternative(candidate.row)),
        hints,
        searchedCore: hints.core
      }
    };
  }

  return {
    result: {
      status: 'resolved',
      work: toWork(decision.row),
      matchedAlias: decision.keys.alias || null,
      score: decision.score,
      alternatives: [],
      hints,
      searchedCore: hints.core
    }
  };
}

export function resolveTitleFromCandidates(
  rawInput: string,
  candidates: CatalogCandidate[],
  options?: Partial<TitleHints> | ResolveOptions
): ResolveResult {
  const hintOverrides = options && !isDataSourceLike(options) && 'hints' in options
    ? (options as ResolveOptions).hints
    : (options && !isDataSourceLike(options) && !('dataSource' in (options as object)) ? options as Partial<TitleHints> : undefined);
  const hints = parseHints(rawInput, hintOverrides);
  const script = detectScript(hints.core, rawInput);
  const fullScript = detectScript(rawInput, rawInput);

  const fullNorm = fullScript === 'fa' ? normalizeFa(rawInput) : normalizeLatin(rawInput);
  const coreNorm = script === 'fa' ? normalizeFa(hints.core) : normalizeLatin(hints.core);
  const fullCompact = fullScript === 'fa' ? compactFa(rawInput) : compactLatin(rawInput);
  const coreCompact = script === 'fa' ? compactFa(hints.core) : compactLatin(hints.core);
  const coreSkeleton = script === 'fa' ? skeletonFa(hints.core) : skeletonLatin(hints.core);
  const kindGroup = inferIntentKind(hints);

  const keyed = candidates.map((row) => ({ row, keys: computeKeys(row, script) }));
  const fullKeyed = fullScript === script
    ? keyed
    : candidates.map((row) => ({ row, keys: computeKeys(row, fullScript) }));

  if (fullNorm) {
    const matches = fullKeyed.filter((entry) => entry.keys.norm === fullNorm).map((entry) => entry.row);
    const exactFull = resolveExactList(matches, fullScript, 'exact_full', 1, hints, coreCompact, coreSkeleton, kindGroup);
    if (exactFull.result) return exactFull.result;
  }

  if (coreNorm) {
    const matches = keyed.filter((entry) => entry.keys.norm === coreNorm).map((entry) => entry.row);
    const exactCore = resolveExactList(matches, script, 'exact_core', 1, hints, coreCompact, coreSkeleton, kindGroup);
    if (exactCore.result) return exactCore.result;
  }

  if (coreCompact) {
    const matches = keyed.filter((entry) => entry.keys.compact === coreCompact).map((entry) => entry.row);
    const compactMatch = resolveExactList(matches, script, 'compact', 0.95, hints, coreCompact, coreSkeleton, kindGroup);
    if (compactMatch.result) return compactMatch.result;
  }

  if (fullCompact && fullCompact !== coreCompact) {
    const matches = fullKeyed.filter((entry) => entry.keys.compact === fullCompact).map((entry) => entry.row);
    const compactMatch = resolveExactList(matches, fullScript, 'compact', 0.95, hints, coreCompact, coreSkeleton, kindGroup);
    if (compactMatch.result) return compactMatch.result;
  }

  const coreLength = coreCompact.length;
  const maxEditDistance = coreLength >= 12 ? 2 : coreLength >= 7 ? 1 : 0;
  const noMatchScore = makeScore({
    stage: 'none',
    total: 0,
    maxEditDistance,
    coreLength,
    skeletonRetained: coreSkeleton.length
  });

  if (coreLength < 7) {
    return {
      status: 'unresolved',
      work: null,
      matchedAlias: null,
      score: noMatchScore,
      alternatives: [],
      hints,
      searchedCore: hints.core
    };
  }

  const coreTokens = skeletonTokens(coreNorm, script);
  const coreActualSkeleton = skeletonFromTokens(coreTokens);
  const viable: RankedCandidate[] = [];
  for (const entry of keyed) {
    const { row, keys } = entry;
    if (!keys.compact) continue;
    const distance = levenshtein(coreCompact, keys.compact);
    const pgSimilarity = toNumberOrNull(row.pg_similarity);
    const trigram = pgSimilarity !== null
      ? Math.max(0, Math.min(1, pgSimilarity))
      : trigramSimilarity(coreCompact, keys.compact);
    const candidateTokens = skeletonTokens(keys.norm, script);
    const candidateSkeleton = skeletonFromTokens(candidateTokens);
    const skeletonDistance = coreActualSkeleton.length >= 5 && coreActualSkeleton === candidateSkeleton
      ? restrictedEditDistance(coreTokens, candidateTokens)
      : null;
    const skeletonEqual = skeletonDistance !== null && skeletonDistance <= maxEditDistance;
    const passesGuard = distance <= maxEditDistance && (trigram >= 0.65 || skeletonEqual);
    if (!passesGuard) continue;

    const maxLen = Math.max(coreLength, keys.compact.length, 1);
    const blended = 0.5 * trigram + 0.5 * (1 - Math.min(1, distance / maxLen));
    const total = skeletonEqual ? Math.max(blended, 0.85) : blended;
    const boost = hintBoost(row, hints, kindGroup);

    viable.push({
      row,
      keys,
      workKey: workIdentity(row),
      hintBoost: boost,
      score: makeScore({
        stage: 'fuzzy',
        total,
        editDistance: distance,
        maxEditDistance,
        trigram,
        skeletonEqual,
        skeletonRetained: coreSkeleton.length,
        hintBoost: boost,
        coreLength
      })
    });
  }

  if (!viable.length) {
    return {
      status: 'unresolved',
      work: null,
      matchedAlias: null,
      score: noMatchScore,
      alternatives: [],
      hints,
      searchedCore: hints.core
    };
  }

  const distinct = sortRanked(dedupeByWork(viable));
  const topTotal = distinct[0].score.total;
  const tied = distinct.filter((candidate) => topTotal - candidate.score.total <= 0.10 + 1e-9);
  const decision = resolveTieGroup(viable, hints);

  if (decision === 'ambiguous') {
    return {
      status: 'ambiguous',
      work: null,
      matchedAlias: null,
      score: distinct[0].score,
      alternatives: distinct.slice(0, 5).map((candidate) => toAlternative(candidate.row)),
      hints,
      searchedCore: hints.core
    };
  }

  if (tied.length > 1 && decision.hintBoost === 0) {
    return {
      status: 'ambiguous',
      work: null,
      matchedAlias: null,
      score: distinct[0].score,
      alternatives: distinct.slice(0, 5).map((candidate) => toAlternative(candidate.row)),
      hints,
      searchedCore: hints.core
    };
  }

  return {
    status: 'resolved',
    work: toWork(decision.row),
    matchedAlias: decision.keys.alias || null,
    score: decision.score,
    alternatives: [],
    hints,
    searchedCore: hints.core
  };
}

const SELECT_COLUMNS = [
  'w.id', 'w.qid', 'w.kind', 'w.is_animation',
  'w.title_fa', 'w.title_en', 'w.release_year AS year',
  'a.text AS alias',
  'a.norm AS norm_fa', 'a.norm AS latin_norm',
  'a.compact AS compact_fa', 'a.skeleton AS skeleton_fa',
  'a.latin_compact', 'a.latin_skeleton'
].join(', ');

interface QueryExecutor {
  query(sql: string, params?: unknown[]): Promise<unknown>;
}

async function queryRows(executor: QueryExecutor, sql: string, params: unknown[]): Promise<CatalogCandidate[]> {
  const rows = await executor.query(sql, params);
  return Array.isArray(rows) ? rows as CatalogCandidate[] : [];
}

function compactColumn(script: 'fa' | 'latin'): string {
  return script === 'fa' ? 'a.compact' : 'a.latin_compact';
}

async function fetchExactRows(
  dataSource: DataSource,
  fullScript: 'fa' | 'latin',
  script: 'fa' | 'latin',
  fullNorm: string,
  coreNorm: string,
  coreCompact: string,
  fullCompact: string
): Promise<CatalogCandidate[]> {
  const conditions: string[] = [];
  const params: unknown[] = [];
  const addEquality = (column: string, value: string): void => {
    if (!value) return;
    params.push(value);
    conditions.push(`${column} = $${params.length}`);
  };
  addEquality('a.norm', fullNorm);
  addEquality('a.norm', coreNorm);
  addEquality(compactColumn(fullScript), fullCompact);
  addEquality(compactColumn(script), coreCompact);
  if (!conditions.length) return [];

  const sql = `
    SELECT ${SELECT_COLUMNS}
    FROM media_alias a
    JOIN media_work w ON w.id = a.work_id
    WHERE a.active
      AND (${conditions.join(' OR ')})
  `;
  return queryRows(dataSource, sql, params);
}

async function fetchFuzzyRows(
  dataSource: DataSource,
  script: 'fa' | 'latin',
  coreCompact: string,
  coreSkeleton: string
): Promise<CatalogCandidate[]> {
  const compactCol = compactColumn(script);
  const skeletonCol = script === 'fa' ? 'a.skeleton' : 'a.latin_skeleton';
  const trigramSql = `
    SELECT ${SELECT_COLUMNS}, similarity(${compactCol}, $1) AS pg_similarity
    FROM media_alias a
    JOIN media_work w ON w.id = a.work_id
    WHERE a.active
      AND ${compactCol} IS NOT NULL
      AND ${compactCol} % $1
    ORDER BY similarity(${compactCol}, $1) DESC, w.id ASC, a.text ASC, a.norm ASC
    LIMIT 30
  `;

  let sql: string;
  let params: unknown[];
  if (coreSkeleton.length >= 5) {
    const skeletonSql = `
      SELECT ${SELECT_COLUMNS}, similarity(${compactCol}, $1) AS pg_similarity
      FROM media_alias a
      JOIN media_work w ON w.id = a.work_id
      WHERE a.active
        AND ${skeletonCol} = $2
    `;
    sql = `
      WITH trigram_candidates AS (${trigramSql}),
      skeleton_candidates AS (${skeletonSql})
      SELECT * FROM trigram_candidates
      UNION
      SELECT * FROM skeleton_candidates
      ORDER BY pg_similarity DESC, id ASC, alias ASC
    `;
    params = [coreCompact, coreSkeleton];
  } else {
    sql = `
      WITH trigram_candidates AS (${trigramSql})
      SELECT * FROM trigram_candidates
    `;
    params = [coreCompact];
  }

  if (typeof dataSource.transaction === 'function') {
    return dataSource.transaction(async (manager) => {
      await manager.query('SET LOCAL pg_trgm.similarity_threshold=0.35');
      return queryRows(manager, sql, params);
    });
  }
  await dataSource.query('SET LOCAL pg_trgm.similarity_threshold=0.35');
  return queryRows(dataSource, sql, params);
}

function normalizeOptions(options?: ResolveOptions | DataSource): { dataSource?: DataSource; hints?: Partial<TitleHints> } {
  if (!options) return {};
  if (isDataSourceLike(options)) return { dataSource: options };
  const maybe = options as ResolveOptions & Record<string, unknown>;
  if (Object.keys(maybe).some((key) => !LIFECYCLE_OPTION_KEYS.has(key))) {
    return { hints: maybe as Partial<TitleHints> };
  }
  return maybe;
}

export async function resolveTitle(
  rawInput: string,
  optionsOrDataSource?: ResolveOptions | DataSource
): Promise<ResolveResult> {
  const { dataSource: provided, hints: hintOverrides } = normalizeOptions(optionsOrDataSource);
  const ownsDataSource = !provided;
  const dataSource = provided || createCatalogDataSource();
  let initializedHere = false;

  try {
    if (ownsDataSource) {
      if (!dataSource.isInitialized) await dataSource.initialize();
    } else if (dataSource.isInitialized === false) {
      await dataSource.initialize();
      initializedHere = true;
    }

    const hints = parseHints(rawInput, hintOverrides);
    const script = detectScript(hints.core, rawInput);
    const fullScript = detectScript(rawInput, rawInput);
    const fullNorm = fullScript === 'fa' ? normalizeFa(rawInput) : normalizeLatin(rawInput);
    const coreNorm = script === 'fa' ? normalizeFa(hints.core) : normalizeLatin(hints.core);
    const fullCompact = fullScript === 'fa' ? compactFa(rawInput) : compactLatin(rawInput);
    const coreCompact = script === 'fa' ? compactFa(hints.core) : compactLatin(hints.core);
    const coreSkeleton = script === 'fa' ? skeletonFa(hints.core) : skeletonLatin(hints.core);

    const exactRows = await fetchExactRows(dataSource, fullScript, script, fullNorm, coreNorm, coreCompact, fullCompact);
    const exactResult = resolveTitleFromCandidates(rawInput, exactRows, hintOverrides);
    if (
      exactResult.status !== 'unresolved'
      && (
        exactResult.score.stage === 'exact_full'
        || exactResult.score.stage === 'exact_core'
        || exactResult.score.stage === 'compact'
      )
    ) {
      return exactResult;
    }

    if (coreCompact.length < 7) return exactResult;

    const fuzzyRows = await fetchFuzzyRows(dataSource, script, coreCompact, coreSkeleton);
    const merged = new Map<string, CatalogCandidate>();
    for (const row of [...exactRows, ...fuzzyRows]) {
      const key = `${workIdentity(row)}|${row.alias || row.title || row.title_fa || row.title_en || ''}|${row.script || ''}`;
      const existing = merged.get(key);
      if (!existing) {
        merged.set(key, row);
      } else if (existing.pg_similarity === null || existing.pg_similarity === undefined) {
        if (row.pg_similarity !== null && row.pg_similarity !== undefined) {
          merged.set(key, { ...existing, pg_similarity: row.pg_similarity });
        }
      }
    }

    return resolveTitleFromCandidates(rawInput, [...merged.values()], hintOverrides);
  } finally {
    if (ownsDataSource) {
      if (dataSource.isInitialized) await dataSource.destroy();
    } else if (initializedHere && dataSource.isInitialized) {
      await dataSource.destroy();
    }
  }
}
