import 'reflect-metadata';
import type { DataSource, EntityManager } from 'typeorm';
import { createCatalogDataSource } from '../src/database/catalog-data-source';
import {
  compactFa,
  compactLatin,
  normalizeFa,
  normalizeLatin,
  skeletonFa,
  skeletonLatin,
  transliterateFaToLatin
} from '../src/search/persian-text';
import { WikimediaSource } from '../src/catalog/wikimedia-source';
import type { Scope, Work } from '../src/catalog/wikimedia-source';

const BATCH_SIZE = 50;
const PAGING_SIZE = 200;
const ALIAS_INSERT_CHUNK = 200;

interface CliOptions {
  limit: number;
  sinceNumber: number;
  dryRun: boolean;
  scopes: Scope[];
  qids: string[];
  pageSize: number;
  help: boolean;
}

interface RunStats {
  worksSeen: number;
  worksFetched: number;
  worksMissing: number;
  worksEligible: number;
  worksSkipped: number;
  worksCommitted: number;
  aliasesBuilt: number;
  aliasesCommitted: number;
  externalIdsCommitted: number;
  batches: number;
  errors: number;
}

interface AliasRow {
  text: string;
  lang: string;
  norm: string;
  compact: string | null;
  skeleton: string | null;
  latinCompact: string | null;
  latinSkeleton: string | null;
  source: string;
  sourceRef: string;
  trust: number;
}

interface ExternalIdRow {
  source: string;
  externalId: string;
}

interface PreparedWork {
  qid: string;
  work: Work;
  aliases: AliasRow[];
  externalIds: ExternalIdRow[];
}

interface ProcessContext {
  source: WikimediaSource;
  dataSource: DataSource | null;
  options: CliOptions;
  stats: RunStats;
}

type LooseWork = Work & {
  faAliases?: string[];
  enAliases?: string[];
  fa_aliases?: string[];
  en_aliases?: string[];
  tmdb_source?: string | null;
  country?: unknown;
};

const USAGE = [
  'Usage: ts-node scripts/catalog-import.ts [options]',
  '',
  'Options:',
  '  --limit N           Maximum total unique work rows seen in this invocation',
  '  --since-qid X       Start page cursors after QID X (per scope)',
  '  --dry-run           Fetch and build aliases without touching the database',
  '  --scope iran|fa|all Scope order (default: all, iran first)',
  '  --qid QID           Import one known QID directly (repeatable)',
  '  --page-size N       Maximum QIDs requested per WDQS page (1..200, default 200)',
  '  --help              Show this help'
].join('\n');

function createStats(): RunStats {
  return {
    worksSeen: 0,
    worksFetched: 0,
    worksMissing: 0,
    worksEligible: 0,
    worksSkipped: 0,
    worksCommitted: 0,
    aliasesBuilt: 0,
    aliasesCommitted: 0,
    externalIdsCommitted: 0,
    batches: 0,
    errors: 0
  };
}

function cleanString(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  const text = String(value).trim();
  return text.length > 0 ? text : null;
}

function parseQidNumber(value: string): number | null {
  const match = /^(?:Q|q)?(\d+)$/.exec(value.trim());
  if (!match) return null;
  const num = Number(match[1]);
  return Number.isSafeInteger(num) ? num : null;
}

function canonicalQid(value: unknown): string | null {
  if (typeof value !== 'string') return null;
  const match = /^[Qq](\d+)$/.exec(value.trim());
  if (!match) return null;
  return `Q${match[1]}`;
}

function parseCliArgs(argv: string[]): CliOptions {
  const options: CliOptions = {
    limit: Number.POSITIVE_INFINITY,
    sinceNumber: 0,
    dryRun: false,
    scopes: ['iran', 'fa'],
    qids: [],
    pageSize: PAGING_SIZE,
    help: false
  };

  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === '--help' || arg === '-h') {
      options.help = true;
      continue;
    }
    if (arg === '--dry-run') {
      options.dryRun = true;
      continue;
    }

    const equalsIndex = arg.indexOf('=');
    const flag = equalsIndex >= 0 ? arg.slice(0, equalsIndex) : arg;
    let value: string | undefined = equalsIndex >= 0 ? arg.slice(equalsIndex + 1) : undefined;

    const takeValue = (): string => {
      if (value !== undefined) return value;
      const next = argv[index + 1];
      if (next === undefined || next.startsWith('--')) {
        throw new Error(`Missing value for ${flag}`);
      }
      index += 1;
      value = next;
      return next;
    };

    if (flag === '--limit') {
      const raw = takeValue();
      if (!/^\d+$/.test(raw)) throw new Error(`Invalid --limit: ${raw}`);
      const parsed = Number(raw);
      if (!Number.isSafeInteger(parsed)) throw new Error(`Invalid --limit: ${raw}`);
      options.limit = parsed;
      continue;
    }

    if (flag === '--page-size') {
      const raw = takeValue();
      if (!/^\d+$/.test(raw)) throw new Error(`Invalid --page-size: ${raw}`);
      const parsed = Number(raw);
      if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > PAGING_SIZE) {
        throw new Error(`Invalid --page-size: ${raw}`);
      }
      options.pageSize = parsed;
      continue;
    }

    if (flag === '--since-qid') {
      const raw = takeValue();
      const parsed = parseQidNumber(raw);
      if (parsed === null) throw new Error(`Invalid --since-qid: ${raw}`);
      options.sinceNumber = parsed;
      continue;
    }

    if (flag === '--scope') {
      const raw = takeValue().trim().toLowerCase();
      if (raw === 'all') options.scopes = ['iran', 'fa'];
      else if (raw === 'iran') options.scopes = ['iran'];
      else if (raw === 'fa') options.scopes = ['fa'];
      else throw new Error(`Invalid --scope: ${raw}`);
      continue;
    }

    if (flag === '--qid') {
      const raw = takeValue();
      const qid = canonicalQid(raw);
      if (!qid) throw new Error(`Invalid --qid: ${raw}`);
      if (!options.qids.includes(qid)) options.qids.push(qid);
      continue;
    }

    if (flag === '--dry-run') {
      const raw = value?.toLowerCase();
      if (raw === 'false' || raw === '0') options.dryRun = false;
      else if (raw === undefined || raw === 'true' || raw === '1') options.dryRun = true;
      else throw new Error(`Invalid --dry-run: ${value}`);
      continue;
    }

    throw new Error(`Unknown argument: ${arg}`);
  }

  return options;
}

function isPersianText(text: string): boolean {
  return /[\u0600-\u06FF\u0750-\u077F\u08A0-\u08FF]/.test(text);
}

function makePersianAlias(
  text: string,
  lang: string,
  source: string,
  sourceRef: string,
  trust: number
): AliasRow {
  return {
    text,
    lang,
    norm: normalizeFa(text),
    compact: compactFa(text),
    skeleton: skeletonFa(text),
    latinCompact: null,
    latinSkeleton: null,
    source,
    sourceRef,
    trust
  };
}

function makeLatinAlias(
  text: string,
  lang: string,
  source: string,
  sourceRef: string,
  trust: number
): AliasRow {
  const norm = normalizeLatin(text);
  const compact = compactLatin(text);
  const skeleton = skeletonLatin(text);
  return {
    text,
    lang,
    norm,
    compact,
    skeleton,
    latinCompact: compact,
    latinSkeleton: skeleton,
    source,
    sourceRef,
    trust
  };
}

function getAliases(work: Work, lang: 'fa' | 'en'): string[] {
  const loose = work as unknown as Record<string, unknown>;
  const keys = lang === 'fa'
    ? ['fa_aliases', 'faAliases']
    : ['en_aliases', 'enAliases'];
  const result: string[] = [];

  for (const key of keys) {
    const raw = loose[key];
    if (!Array.isArray(raw)) continue;
    for (const value of raw) {
      if (typeof value === 'string' && value.trim()) result.push(value);
    }
    if (result.length > 0) break;
  }

  return result;
}

function serializeCountry(value: unknown): string | null {
  if (Array.isArray(value)) {
    const parts = value
      .map((item) => cleanString(typeof item === 'string' ? item : item == null ? '' : String(item)))
      .filter((item): item is string => item !== null);
    return parts.length > 0 ? parts.join(',') : null;
  }
  return cleanString(value);
}

function normalizeYear(value: unknown): number | null {
  if (value === null || value === undefined || value === '') return null;
  const num = typeof value === 'number' ? value : Number(value);
  if (!Number.isFinite(num)) return null;
  const year = Math.trunc(num);
  if (year < -32768 || year > 32767) return null;
  return year;
}

function normalizeBoolean(value: unknown): boolean | null {
  if (typeof value === 'boolean') return value;
  if (typeof value === 'number') {
    if (value === 1) return true;
    if (value === 0) return false;
  }
  if (typeof value === 'string') {
    const text = value.trim().toLowerCase();
    if (text === 'true' || text === '1') return true;
    if (text === 'false' || text === '0') return false;
  }
  return null;
}

function buildAliasRows(
  work: Work,
  qid: string,
  faRedirects: Map<string, string[]>,
  enRedirects: Map<string, string[]>
): AliasRow[] {
  const rows: AliasRow[] = [];
  const seen = new Set<string>();

  const pushRow = (row: AliasRow): void => {
    if (!row.norm && !row.compact) return;
    const key = `${row.source}\u0000${row.sourceRef}\u0000${row.text}`;
    if (seen.has(key)) return;
    seen.add(key);
    rows.push(row);
  };

  const addLatin = (
    raw: unknown,
    lang: string,
    source: string,
    sourceRef: string,
    trust: number
  ): void => {
    const text = cleanString(raw);
    if (!text) return;
    pushRow(makeLatinAlias(text, lang, source, sourceRef, trust));
  };

  const addText = (
    raw: unknown,
    lang: string,
    source: string,
    sourceRef: string,
    trust: number,
    transliterate: boolean = true
  ): void => {
    const text = cleanString(raw);
    if (!text) return;
    const persian = isPersianText(text);

    if (persian) {
      pushRow(makePersianAlias(text, lang, source, sourceRef, trust));
      if (transliterate) {
        for (const variant of transliterateFaToLatin(text)) {
          addLatin(variant, 'fa-Latn', 'translit', sourceRef, Math.max(1, trust - 10));
        }
      }
    } else {
      pushRow(makeLatinAlias(text, lang, source, sourceRef, trust));
    }
  };

  addText(work.title_fa, 'fa', 'wikidata-label', `${qid}:label:fa`, 100);
  addText(work.title_en, 'en', 'wikidata-label', `${qid}:label:en`, 100);

  const originalTitle = cleanString(work.original_title);
  if (originalTitle) {
    addText(
      originalTitle,
      isPersianText(originalTitle) ? 'fa' : 'en',
      'original_title',
      `${qid}:original`,
      95
    );
  }

  const faPageTitle = cleanString(work.fa_wiki_title);
  const enPageTitle = cleanString(work.en_wiki_title);
  if (faPageTitle) {
    addText(faPageTitle, 'fa', 'wikidata-label', faPageTitle, 100);
  }
  if (enPageTitle) {
    addText(enPageTitle, 'en', 'wikidata-label', enPageTitle, 100);
  }

  for (const alias of getAliases(work, 'fa')) {
    addText(alias, 'fa', 'wikidata_alias_fa', `${qid}:alias:fa`, 90);
  }
  for (const alias of getAliases(work, 'en')) {
    addText(alias, 'en', 'wikidata_alias_en', `${qid}:alias:en`, 90);
  }

  if (faPageTitle) {
    for (const redirect of faRedirects.get(faPageTitle) ?? []) {
      addText(redirect, 'fa', 'wiki-redirect', faPageTitle, 80);
    }
  }
  if (enPageTitle) {
    for (const redirect of enRedirects.get(enPageTitle) ?? []) {
      addText(redirect, 'en', 'wiki-redirect', enPageTitle, 80);
    }
  }

  return rows;
}

function buildExternalIds(work: Work, qid: string): ExternalIdRow[] {
  const rows: ExternalIdRow[] = [{ source: 'wikidata', externalId: qid }];
  const seen = new Set<string>([`wikidata\u0000${qid}`]);

  const add = (source: string, externalId: string | null): void => {
    if (!externalId) return;
    const key = `${source}\u0000${externalId}`;
    if (seen.has(key)) return;
    seen.add(key);
    rows.push({ source, externalId });
  };

  add('imdb', cleanString(work.imdb_id));

  const tmdbId = cleanString(work.tmdb_id);
  if (tmdbId) {
    const loose = work as LooseWork;
    const rawSource = cleanString(loose.tmdbSource ?? loose.tmdb_source);
    let namespace: 'movie' | 'tv';
    if (rawSource) {
      const sourceText = rawSource.toLowerCase();
      namespace = sourceText.includes('tv') || sourceText.includes('series') || sourceText === 'show'
        ? 'tv'
        : 'movie';
    } else {
      const kind = String(work.kind ?? '').toLowerCase();
      namespace = kind.includes('tv') || kind.includes('series') || kind.includes('miniseries') || kind.includes('show')
        ? 'tv'
        : 'movie';
    }
    add(namespace === 'tv' ? 'tmdb_tv' : 'tmdb_movie', tmdbId);
  }

  return rows;
}

function prepareWork(
  work: Work,
  faRedirects: Map<string, string[]>,
  enRedirects: Map<string, string[]>
): PreparedWork | null {
  const qid = canonicalQid(work.qid);
  if (!qid) return null;
  return {
    qid,
    work,
    aliases: buildAliasRows(work, qid, faRedirects, enRedirects),
    externalIds: buildExternalIds(work, qid)
  };
}

function isEligibleForScope(work: Work, scope: Scope): boolean {
  if (scope === 'iran') {
    const rawCountry = (work as LooseWork).country;
    const values = Array.isArray(rawCountry)
      ? rawCountry
      : rawCountry === null || rawCountry === undefined
        ? []
        : [rawCountry];
    const tokens = values
      .flatMap((value) => String(value).split(/[,|]/))
      .map((value) => value.trim().toLowerCase())
      .filter(Boolean);
    if (tokens.length === 0) return true;
    return tokens.some((token) =>
      token === 'q794'
      || token === 'iran'
      || token === 'irn'
      || token === 'ir'
      || token.includes('ایران')
    );
  }

  const faTitle = cleanString(work.title_fa);
  const faWikiTitle = cleanString(work.fa_wiki_title);
  return Boolean(faTitle || faWikiTitle || getAliases(work, 'fa').length > 0);
}

function uniquePageTitles(works: Work[], field: 'fa_wiki_title' | 'en_wiki_title'): string[] {
  const titles: string[] = [];
  const seen = new Set<string>();
  for (const work of works) {
    const title = cleanString(work[field]);
    if (!title || seen.has(title)) continue;
    seen.add(title);
    titles.push(title);
  }
  return titles;
}

async function processBatch(
  scope: Scope | 'all',
  qids: string[],
  verifyEligibility: boolean,
  context: ProcessContext
): Promise<number> {
  const { source, dataSource, options, stats } = context;
  const works = await source.works(qids);
  const byQid = new Map<string, Work>();

  for (const work of works ?? []) {
    const qid = canonicalQid(work?.qid);
    if (!qid || byQid.has(qid)) continue;
    byQid.set(qid, work);
  }

  const ordered: Work[] = [];
  for (const qid of qids) {
    const work = byQid.get(qid);
    if (work) ordered.push(work);
  }

  stats.worksFetched += ordered.length;
  stats.worksMissing += qids.length - ordered.length;

  const faTitles = uniquePageTitles(ordered, 'fa_wiki_title');
  const enTitles = uniquePageTitles(ordered, 'en_wiki_title');
  let faRedirects = new Map<string, string[]>();
  let enRedirects = new Map<string, string[]>();

  if (faTitles.length > 0) {
    faRedirects = await source.redirects('fa', faTitles);
  }
  if (enTitles.length > 0) {
    enRedirects = await source.redirects('en', enTitles);
  }

  const prepared: PreparedWork[] = [];
  for (const work of ordered) {
    const item = prepareWork(work, faRedirects, enRedirects);
    if (item) prepared.push(item);
  }

  const eligible = verifyEligibility
    ? prepared.filter((item) => scope === 'all'
      ? isEligibleForScope(item.work, 'iran') || isEligibleForScope(item.work, 'fa')
      : isEligibleForScope(item.work, scope))
    : prepared;

  stats.worksSkipped += ordered.length - eligible.length;
  stats.worksEligible += eligible.length;

  const aliasCount = eligible.reduce((sum, item) => sum + item.aliases.length, 0);
  const externalCount = eligible.reduce((sum, item) => sum + item.externalIds.length, 0);
  stats.aliasesBuilt += aliasCount;

  if (eligible.length === 0) return 0;

  if (options.dryRun) {
    stats.batches += 1;
    return eligible.length;
  }

  if (!dataSource) throw new Error('Catalog data source is not initialized');

  await dataSource.transaction(async (manager) => {
    const workIds = new Map<string, string | number | bigint>();

    for (const item of eligible) {
      const id = await upsertWork(manager, item);
      workIds.set(item.qid, id);
    }

    const externalRows: Array<{ workId: string | number | bigint; external: ExternalIdRow }> = [];
    const aliasRows: Array<{ workId: string | number | bigint; alias: AliasRow }> = [];

    for (const item of eligible) {
      const workId = workIds.get(item.qid);
      if (workId === undefined) throw new Error(`Missing work id for ${item.qid}`);
      for (const external of item.externalIds) {
        externalRows.push({ workId, external });
      }
      for (const alias of item.aliases) {
        aliasRows.push({ workId, alias });
      }
    }

    await upsertExternalIds(manager, externalRows);
    await upsertAliases(manager, aliasRows);
  });

  stats.batches += 1;
  stats.worksCommitted += eligible.length;
  stats.aliasesCommitted += aliasCount;
  stats.externalIdsCommitted += externalCount;
  return eligible.length;
}

async function upsertWork(
  manager: EntityManager,
  item: PreparedWork
): Promise<string | number | bigint> {
  const { work, qid } = item;
  const params = [
    qid,
    cleanString(work.title_fa),
    cleanString(work.title_en),
    cleanString(work.original_title),
    cleanString(work.kind),
    normalizeBoolean(work.is_animation),
    serializeCountry((work as LooseWork).country),
    normalizeYear(work.release_year),
    cleanString(work.fa_wiki_title),
    cleanString(work.en_wiki_title),
    cleanString(work.imdb_id),
    cleanString(work.tmdb_id)
  ];

  const rows = await manager.query(
    `INSERT INTO media_work (
       qid, title_fa, title_en, original_title, kind, is_animation, country,
       release_year, fa_wiki_title, en_wiki_title, imdb_id, tmdb_id, updated_at
     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
     ON CONFLICT (qid) DO UPDATE SET
       title_fa = COALESCE(EXCLUDED.title_fa, media_work.title_fa),
       title_en = COALESCE(EXCLUDED.title_en, media_work.title_en),
       original_title = COALESCE(EXCLUDED.original_title, media_work.original_title),
       kind = COALESCE(EXCLUDED.kind, media_work.kind),
       is_animation = COALESCE(EXCLUDED.is_animation, media_work.is_animation),
       country = COALESCE(EXCLUDED.country, media_work.country),
       release_year = COALESCE(EXCLUDED.release_year, media_work.release_year),
       fa_wiki_title = COALESCE(EXCLUDED.fa_wiki_title, media_work.fa_wiki_title),
       en_wiki_title = COALESCE(EXCLUDED.en_wiki_title, media_work.en_wiki_title),
       imdb_id = COALESCE(EXCLUDED.imdb_id, media_work.imdb_id),
       tmdb_id = COALESCE(EXCLUDED.tmdb_id, media_work.tmdb_id),
       updated_at = NOW()
     RETURNING id`,
    params
  );

  const row = Array.isArray(rows) ? rows[0] : undefined;
  const id = row && typeof row === 'object' ? (row as { id?: string | number | bigint }).id : undefined;
  if (id === undefined || id === null) throw new Error(`Failed to upsert media_work for ${qid}`);
  return id;
}

async function upsertExternalIds(
  manager: EntityManager,
  rows: Array<{ workId: string | number | bigint; external: ExternalIdRow }>
): Promise<void> {
  for (let offset = 0; offset < rows.length; offset += ALIAS_INSERT_CHUNK) {
    const chunk = rows.slice(offset, offset + ALIAS_INSERT_CHUNK);
    const params: unknown[] = [];
    const tuples: string[] = [];

    for (const { workId, external } of chunk) {
      const base = params.length;
      params.push(external.source, external.externalId, workId);
      tuples.push(`($${base + 1}, $${base + 2}, $${base + 3})`);
    }

    await manager.query(
      `INSERT INTO media_external_id (source, external_id, work_id)
       VALUES ${tuples.join(', ')}
       ON CONFLICT (source, external_id) DO NOTHING`,
      params
    );
  }
}

async function upsertAliases(
  manager: EntityManager,
  rows: Array<{ workId: string | number | bigint; alias: AliasRow }>
): Promise<void> {
  for (let offset = 0; offset < rows.length; offset += ALIAS_INSERT_CHUNK) {
    const chunk = rows.slice(offset, offset + ALIAS_INSERT_CHUNK);
    const params: unknown[] = [];
    const tuples: string[] = [];

    for (const { workId, alias } of chunk) {
      const base = params.length;
      params.push(
        workId,
        alias.text,
        alias.lang,
        alias.norm,
        alias.compact,
        alias.skeleton,
        alias.latinCompact,
        alias.latinSkeleton,
        alias.source,
        alias.sourceRef,
        alias.trust,
        true
      );
      tuples.push(
        `($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, $${base + 6}, `
        + `$${base + 7}, $${base + 8}, $${base + 9}, $${base + 10}, $${base + 11}, $${base + 12}, NOW())`
      );
    }

    await manager.query(
      `INSERT INTO media_alias (
         work_id, text, lang, norm, compact, skeleton, latin_compact, latin_skeleton,
         source, source_ref, trust, active, updated_at
       ) VALUES ${tuples.join(', ')}
       ON CONFLICT (work_id, source, source_ref, (md5(text))) DO UPDATE SET
         text = EXCLUDED.text,
         lang = EXCLUDED.lang,
         norm = EXCLUDED.norm,
         compact = EXCLUDED.compact,
         skeleton = EXCLUDED.skeleton,
         latin_compact = EXCLUDED.latin_compact,
         latin_skeleton = EXCLUDED.latin_skeleton,
         trust = EXCLUDED.trust,
         updated_at = NOW()`,
      params
    );
  }
}

function checkpointPayload(
  mode: 'page' | 'qid',
  scope: Scope | null,
  cursor: number | null,
  qid: string | null,
  stats: RunStats
): Record<string, unknown> {
  return {
    mode,
    scope,
    since: cursor,
    qid,
    worksSeen: stats.worksSeen,
    worksFetched: stats.worksFetched,
    worksEligible: stats.worksEligible,
    worksCommitted: stats.worksCommitted,
    worksSkipped: stats.worksSkipped,
    aliasesBuilt: stats.aliasesBuilt,
    aliasesCommitted: stats.aliasesCommitted,
    externalIdsCommitted: stats.externalIdsCommitted,
    batches: stats.batches,
    errors: stats.errors
  };
}

function logCheckpoint(
  scope: Scope,
  cursor: number,
  stats: RunStats
): void {
  console.log(
    `[catalog-import] checkpoint ${JSON.stringify(checkpointPayload('page', scope, cursor, null, stats))}`
  );
}

function logQidCheckpoint(qid: string, stats: RunStats): void {
  console.log(
    `[catalog-import] checkpoint ${JSON.stringify(checkpointPayload('qid', null, null, qid, stats))}`
  );
}

function logDryRunBatch(
  mode: 'page' | 'qid',
  scope: Scope | null,
  cursor: number | null,
  qid: string | null,
  stats: RunStats
): void {
  console.log(
    `[catalog-import] dry-run batch ${JSON.stringify(checkpointPayload(mode, scope, cursor, qid, stats))}`
  );
}

async function importScope(
  scope: Scope,
  context: ProcessContext,
  seenQids: Set<string>
): Promise<void> {
  let cursor = context.options.sinceNumber;

  while (context.stats.worksSeen < context.options.limit) {
    const remaining = context.options.limit - context.stats.worksSeen;
    const pageLimit = Math.max(
      1,
      Math.min(
        context.options.pageSize,
        Number.isFinite(remaining) ? Math.floor(remaining) : context.options.pageSize
      )
    );
    const rawQids = await context.source.page(scope, cursor, pageLimit);
    if (!rawQids || rawQids.length === 0) break;

    const pageQids: string[] = [];
    const pageSeen = new Set<string>();

    for (const rawQid of rawQids) {
      const qid = canonicalQid(rawQid);
      if (!qid || pageSeen.has(qid)) continue;
      pageSeen.add(qid);
      pageQids.push(qid);
    }

    pageQids.sort((left, right) => {
      const leftNumber = parseQidNumber(left);
      const rightNumber = parseQidNumber(right);
      if (leftNumber === null && rightNumber === null) return left.localeCompare(right);
      if (leftNumber === null) return 1;
      if (rightNumber === null) return -1;
      if (leftNumber !== rightNumber) return leftNumber - rightNumber;
      return left.localeCompare(right);
    });

    const pageStartCursor = cursor;

    for (let offset = 0; offset < pageQids.length; offset += BATCH_SIZE) {
      if (context.stats.worksSeen >= context.options.limit) break;

      const chunkQids = pageQids.slice(offset, offset + BATCH_SIZE);
      const batch: string[] = [];
      let lastVisitedNumber: number | null = null;

      for (const qid of chunkQids) {
        if (context.stats.worksSeen >= context.options.limit) break;
        const number = parseQidNumber(qid);
        if (seenQids.has(qid)) {
          if (number !== null && number > cursor) lastVisitedNumber = number;
          continue;
        }
        seenQids.add(qid);
        batch.push(qid);
        context.stats.worksSeen += 1;
        if (number !== null && number > cursor) lastVisitedNumber = number;
      }

      if (batch.length > 0) {
        await processBatch(scope, batch, true, context);
      }

      if (lastVisitedNumber !== null && lastVisitedNumber > cursor) {
        cursor = lastVisitedNumber;
      }

      if (batch.length > 0 || lastVisitedNumber !== null) {
        if (context.options.dryRun) {
          logDryRunBatch('page', scope, cursor, null, context.stats);
        } else {
          logCheckpoint(scope, cursor, context.stats);
        }
      }
    }

    if (rawQids.length < pageLimit) break;
    if (cursor <= pageStartCursor) break;
  }
}

async function importDirectQids(
  context: ProcessContext,
  seenQids: Set<string>
): Promise<void> {
  const selected: string[] = [];

  for (const qid of context.options.qids) {
    if (context.stats.worksSeen >= context.options.limit) break;
    if (seenQids.has(qid)) continue;
    seenQids.add(qid);
    selected.push(qid);
    context.stats.worksSeen += 1;
  }

  const checkScope: Scope | 'all' =
    context.options.scopes.length === 1 ? context.options.scopes[0] : 'all';

  for (let offset = 0; offset < selected.length; offset += BATCH_SIZE) {
    const batch = selected.slice(offset, offset + BATCH_SIZE);
    await processBatch(checkScope, batch, true, context);
    const lastQid = batch[batch.length - 1];
    if (context.options.dryRun) {
      logDryRunBatch('qid', null, null, lastQid, context.stats);
    } else {
      logQidCheckpoint(lastQid, context.stats);
    }
  }
}

function resolveWikimediaTimeoutMs(fallback: number): number {
  const raw = process.env.WIKIMEDIA_TIMEOUT_MS;
  if (!raw) return fallback;
  const parsed = Number(raw.trim());
  if (!Number.isFinite(parsed) || parsed <= 0) return fallback;
  return Math.floor(parsed);
}

async function runCatalogImport(
  options: CliOptions,
  stats: RunStats
): Promise<RunStats> {
  const source = new WikimediaSource({
    timeoutMs: resolveWikimediaTimeoutMs(120_000)
  });
  let dataSource: DataSource | null = null;

  if (!options.dryRun) {
    dataSource = createCatalogDataSource();
    await dataSource.initialize();
  }

  const context: ProcessContext = { source, dataSource, options, stats };
  const seenQids = new Set<string>();

  try {
    if (options.qids.length > 0) {
      await importDirectQids(context, seenQids);
    } else {
      for (const scope of options.scopes) {
        if (stats.worksSeen >= options.limit) break;
        await importScope(scope, context, seenQids);
      }
    }
  } finally {
    if (dataSource && dataSource.isInitialized) {
      try {
        await dataSource.destroy();
      } catch (error) {
        console.error(
          `[catalog-import] failed to close database: ${error instanceof Error ? error.message : String(error)}`
        );
      }
    }
  }

  return stats;
}

async function main(): Promise<void> {
  const stats = createStats();
  try {
    const options = parseCliArgs(process.argv.slice(2));
    if (options.help) {
      console.log(USAGE);
      return;
    }
    console.log(
      `[catalog-import] start ${JSON.stringify({
        limit: Number.isFinite(options.limit) ? options.limit : 'unlimited',
        sinceQid: `Q${options.sinceNumber}`,
        dryRun: options.dryRun,
        scopes: options.scopes,
        qids: options.qids
      })}`
    );
    await runCatalogImport(options, stats);
    console.log(`[catalog-import] done ${JSON.stringify(stats)}`);
  } catch (error) {
    stats.errors += 1;
    console.error(
      `[catalog-import] failed: ${error instanceof Error ? error.stack ?? error.message : String(error)}`
    );
    console.error(`[catalog-import] failure counts ${JSON.stringify(stats)}`);
    process.exitCode = 1;
  }
}

if (require.main === module) {
  void main();
}
