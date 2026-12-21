export type Scope = "iran" | "fa";

export type WorkKind =
  | "film"
  | "animated_film"
  | "tv_series"
  | "tv_film"
  | "miniseries"
  | "anime"
  | "anime_tv_series"
  | "work";

export type TmdbSource = "movie" | "tv" | null;

export interface Work {
  qid: string;
  title_fa: string;
  title_en: string;
  original_title: string;
  kind: WorkKind;
  is_animation: boolean;
  country: string[];
  release_year: number | null;
  fa_wiki_title: string | null;
  en_wiki_title: string | null;
  imdb_id: string | null;
  tmdb_id: string | null;
  tmdbSource: TmdbSource;
  fa_aliases?: string[];
  en_aliases?: string[];
}

export interface WikimediaSourceOptions {
  userAgent?: string;
  timeoutMs?: number;
  maxRetries?: number;
  wdqsMinIntervalMs?: number;
  apiMinIntervalMs?: number;
  retryBaseMs?: number;
  fetch?: (input: string, init?: RequestInit) => Promise<Response>;
  sleep?: (ms: number) => Promise<void>;
  now?: () => number;
}

type FetchBucket = "wdqs" | "api" | "wikipedia-fa" | "wikipedia-en";

interface SparqlBindingValue {
  value?: string;
}

interface SparqlResponse {
  results?: {
    bindings?: Array<Record<string, SparqlBindingValue>>;
  };
}

interface WikidataClaim {
  rank?: string;
  mainsnak?: {
    snaktype?: string;
    datavalue?: {
      value?: unknown;
    };
  };
}

interface WikidataEntity {
  id?: string;
  missing?: string;
  labels?: Record<string, { value?: string }>;
  aliases?: Record<string, Array<{ value?: string }>>;
  claims?: Record<string, WikidataClaim[]>;
  sitelinks?: Record<string, { title?: string }>;
}

interface WbGetEntitiesResponse {
  entities?: Record<string, WikidataEntity>;
  error?: {
    code?: string;
    info?: string;
  };
}

interface QueryRedirect {
  ns?: number;
  title?: string;
}

interface QueryPage {
  title?: string;
  redirects?: QueryRedirect[];
}

interface QueryResponse {
  continue?: Record<string, string>;
  query?: {
    normalized?: Array<{ from?: string; to?: string }>;
    redirects?: Array<{ from?: string; to?: string }>;
    pages?: Record<string, QueryPage>;
  };
  error?: {
    code?: string;
    info?: string;
  };
}

const DEFAULT_USER_AGENT =
  "TelegramKeywordBot/1.0 (Wikimedia catalog sync; https://github.com/telegram-keyword-bot)";

const DEFAULT_WDQS_ENDPOINT = "https://query.wikidata.org/sparql";
const WIKIDATA_API_ENDPOINT = "https://www.wikidata.org/w/api.php";

function resolveWdqsEndpoint(): string {
  const configured = process.env.WIKIDATA_SPARQL_ENDPOINT?.trim();
  if (configured && /^https?:\/\//i.test(configured)) return configured;
  return DEFAULT_WDQS_ENDPOINT;
}

function endpointHost(url: string): string {
  try {
    return new URL(url).host;
  } catch {
    return url;
  }
}

const DIRECT_TYPES = [
  "Q11424",
  "Q202866",
  "Q5398426",
  "Q506240",
  "Q1259759",
  "Q1107",
  "Q63952888",
] as const;

const TYPE_DETAILS: Record<string, { kind: WorkKind; animation: boolean }> = {
  Q202866: { kind: "animated_film", animation: true },
  Q63952888: { kind: "anime_tv_series", animation: true },
  Q1107: { kind: "anime", animation: true },
  Q1259759: { kind: "miniseries", animation: false },
  Q506240: { kind: "tv_film", animation: false },
  Q5398426: { kind: "tv_series", animation: false },
  Q11424: { kind: "film", animation: false },
};

const TYPE_PRIORITY = [
  "Q202866",
  "Q63952888",
  "Q1107",
  "Q1259759",
  "Q506240",
  "Q5398426",
  "Q11424",
];

const ANIMATION_GENRES = new Set([
  "Q1107",
  "Q202866",
  "Q63952888",
  "Q11425",
]);

const MAX_PAGE_SIZE = 200;
const MAX_ENTITY_BATCH = 50;
const MAX_TITLE_BATCH = 50;

class HttpError extends Error {
  readonly status: number;
  readonly url: string;
  readonly retryAfterMs: number | null;

  constructor(status: number, url: string, retryAfterMs: number | null) {
    super(`HTTP ${status} from ${url}`);
    this.name = "HttpError";
    this.status = status;
    this.url = url;
    this.retryAfterMs = retryAfterMs;
  }
}

export function parseQidNumber(qidOrUri: string): number | null {
  const match = /(?:^|\/)(Q\d+)$/.exec(qidOrUri);
  if (!match) return null;
  const value = Number(match[1].slice(1));
  return Number.isFinite(value) ? value : null;
}

export function parseRetryAfter(
  value: string | null,
  nowMs: number = Date.now(),
): number | null {
  if (!value) return null;
  const trimmed = value.trim();
  if (!trimmed) return null;

  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    return Number.isFinite(seconds) ? Math.max(0, Math.round(seconds * 1000)) : null;
  }

  const dateMs = Date.parse(trimmed);
  if (Number.isNaN(dateMs)) return null;
  return Math.max(0, dateMs - nowMs);
}

function defaultSleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parsePositiveInt(value: string | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  const trimmed = value.trim();
  if (!trimmed) return fallback;
  const parsed = Number(trimmed);
  if (!Number.isFinite(parsed) || parsed <= 0) return fallback;
  return Math.floor(parsed);
}

function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 425 || status === 429 || status >= 500;
}

function asRecord(value: unknown): Record<string, unknown> | null {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return null;
}

function asString(value: unknown): string | null {
  if (typeof value === "string") {
    const trimmed = value.trim();
    return trimmed ? trimmed : null;
  }
  return null;
}

function asMonolingualText(value: unknown): string | null {
  const direct = asString(value);
  if (direct) return direct;
  const record = asRecord(value);
  return record ? asString(record.text) : null;
}

function asEntityId(value: unknown): string | null {
  const direct = asString(value);
  if (direct && /^Q\d+$/.test(direct)) return direct;
  const record = asRecord(value);
  if (!record) return null;
  const id = asString(record.id);
  return id && /^Q\d+$/.test(id) ? id : null;
}

function asYear(value: unknown): number | null {
  const record = asRecord(value);
  const time = record ? asString(record.time) : null;
  if (!time) return null;
  const match = /^([+-]?)(\d{4,})-\d{2}-\d{2}T/.exec(time);
  if (!match) return null;
  const year = Number(match[2]);
  if (!Number.isFinite(year)) return null;
  return match[1] === "-" ? -year : year;
}

function getClaimValues(
  entity: WikidataEntity,
  property: string,
): unknown[] {
  const claims = entity.claims?.[property] ?? [];
  const values: unknown[] = [];
  for (const claim of claims) {
    if (claim.rank === "deprecated") continue;
    const snak = claim.mainsnak;
    if (!snak || snak.snaktype !== "value") continue;
    const value = snak.datavalue?.value;
    if (value !== undefined && value !== null) values.push(value);
  }
  return values;
}

function firstStringClaim(entity: WikidataEntity, property: string): string | null {
  for (const value of getClaimValues(entity, property)) {
    const text = asMonolingualText(value);
    if (text) return text;
  }
  return null;
}

function firstEntityIdClaim(entity: WikidataEntity, property: string): string | null {
  for (const value of getClaimValues(entity, property)) {
    const id = asEntityId(value);
    if (id) return id;
  }
  return null;
}

function entityIdClaims(entity: WikidataEntity, property: string): string[] {
  const result: string[] = [];
  for (const value of getClaimValues(entity, property)) {
    const id = asEntityId(value);
    if (id && !result.includes(id)) result.push(id);
  }
  return result;
}

function firstYearClaim(entity: WikidataEntity, property: string): number | null {
  for (const value of getClaimValues(entity, property)) {
    const year = asYear(value);
    if (year !== null) return year;
  }
  return null;
}

function labelFor(entity: WikidataEntity, language: string): string {
  return asString(entity.labels?.[language]?.value) ?? "";
}

function aliasesFor(entity: WikidataEntity, language: string): string[] {
  const aliases = entity.aliases?.[language] ?? [];
  const result: string[] = [];
  for (const alias of aliases) {
    const value = asString(alias.value);
    if (value && !result.includes(value)) result.push(value);
  }
  return result;
}

function sitelinkTitle(entity: WikidataEntity, site: string): string | null {
  return asString(entity.sitelinks?.[site]?.title);
}

function chooseKind(typeIds: string[]): WorkKind {
  for (const typeId of TYPE_PRIORITY) {
    if (typeIds.includes(typeId)) return TYPE_DETAILS[typeId].kind;
  }
  return "work";
}

function isAnimationWork(typeIds: string[], genreIds: string[]): boolean {
  if (typeIds.some((id) => TYPE_DETAILS[id]?.animation)) return true;
  return genreIds.some((id) => ANIMATION_GENRES.has(id));
}

function isTvKind(kind: WorkKind): boolean {
  return (
    kind === "tv_series" ||
    kind === "tv_film" ||
    kind === "miniseries" ||
    kind === "anime_tv_series"
  );
}

function toEntityMap(entity: WikidataEntity, fallbackQid: string): Work | null {
  const titleFa = labelFor(entity, "fa");
  const titleEn = labelFor(entity, "en");
  if (!titleFa && !titleEn) return null;

  const qid = asEntityId(entity.id) ?? fallbackQid;
  const typeIds = entityIdClaims(entity, "P31");
  const genreIds = entityIdClaims(entity, "P136");
  const kind = chooseKind(typeIds);
  const isAnimation = isAnimationWork(typeIds, genreIds);
  const country = entityIdClaims(entity, "P495");

  const originalTitle =
    firstStringClaim(entity, "P1476") ??
    firstStringClaim(entity, "P1705") ??
    "";

  const releaseYear = firstYearClaim(entity, "P577");
  const imdbId = firstStringClaim(entity, "P345");
  const movieTmdbId = firstStringClaim(entity, "P4947");
  const tvTmdbId = firstStringClaim(entity, "P4983");

  let tmdbId: string | null = null;
  let tmdbSource: TmdbSource = null;
  if (isTvKind(kind) && tvTmdbId) {
    tmdbId = tvTmdbId;
    tmdbSource = "tv";
  } else if (movieTmdbId) {
    tmdbId = movieTmdbId;
    tmdbSource = "movie";
  } else if (tvTmdbId) {
    tmdbId = tvTmdbId;
    tmdbSource = "tv";
  }

  const work: Work = {
    qid,
    title_fa: titleFa,
    title_en: titleEn,
    original_title: originalTitle,
    kind,
    is_animation: isAnimation,
    country,
    release_year: releaseYear,
    fa_wiki_title: sitelinkTitle(entity, "fawiki"),
    en_wiki_title: sitelinkTitle(entity, "enwiki"),
    imdb_id: imdbId,
    tmdb_id: tmdbId,
    tmdbSource,
  };

  const faAliases = aliasesFor(entity, "fa");
  const enAliases = aliasesFor(entity, "en");
  if (faAliases.length > 0) work.fa_aliases = faAliases;
  if (enAliases.length > 0) work.en_aliases = enAliases;

  return work;
}

export class WikimediaSource {
  private readonly userAgent: string;
  private readonly timeoutMs: number;
  private readonly maxRetries: number;
  private readonly retryBaseMs: number | undefined;
  private readonly fetchImpl: (input: string, init?: RequestInit) => Promise<Response>;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly now: () => number;
  private readonly bucketIntervals: Record<FetchBucket, number>;
  private readonly lastStartedAt = new Map<FetchBucket, number>();
  private queue: Promise<void> = Promise.resolve();

  constructor(options: WikimediaSourceOptions = {}) {
    this.userAgent = options.userAgent ?? DEFAULT_USER_AGENT;
    this.timeoutMs =
      options.timeoutMs ??
      parsePositiveInt(process.env.WIKIMEDIA_TIMEOUT_MS, 60_000);
    this.maxRetries = options.maxRetries ?? 5;
    this.retryBaseMs = options.retryBaseMs;
    this.fetchImpl = options.fetch ?? ((input, init) => fetch(input, init));
    this.sleep = options.sleep ?? defaultSleep;
    this.now = options.now ?? (() => Date.now());
    const apiInterval = options.apiMinIntervalMs ?? 1_000;
    const wdqsInterval = options.wdqsMinIntervalMs ?? 1_000;
    this.bucketIntervals = {
      wdqs: wdqsInterval,
      api: apiInterval,
      "wikipedia-fa": apiInterval,
      "wikipedia-en": apiInterval,
    };
  }

  async page(scope: Scope, since: number, limit: number): Promise<string[]> {
    const pageLimit = Math.min(
      MAX_PAGE_SIZE,
      Math.max(0, Math.floor(Number.isFinite(limit) ? limit : 0)),
    );
    if (pageLimit === 0) return [];

    const safeSince = Math.max(
      0,
      Math.floor(Number.isFinite(since) ? since : 0),
    );
    const query = this.buildPageQuery(scope, safeSince, pageLimit);
    const params = new URLSearchParams({
      query,
      format: "json",
    });

    const endpoint = resolveWdqsEndpoint();
    const sparqlUrl = `${endpoint}?${params.toString()}`;
    let data: SparqlResponse;
    try {
      data = await this.fetchJson<SparqlResponse>(sparqlUrl, "wdqs");
    } catch (error) {
      const host = endpointHost(endpoint);
      const message = error instanceof Error ? error.message : String(error);
      if (message.includes(host)) throw error;
      throw new Error(`SPARQL query failed at ${host}: ${message}`);
    }

    const bindings = data.results?.bindings ?? [];
    const byQid = new Map<string, { qid: string; number: number }>();
    for (const binding of bindings) {
      const item = binding.item?.value;
      if (!item) continue;
      const match = /(?:^|\/)(Q\d+)$/.exec(item);
      if (!match) continue;
      const qid = match[1];
      const number = parseQidNumber(qid);
      if (number === null || number <= safeSince) continue;
      if (!byQid.has(qid)) byQid.set(qid, { qid, number });
    }

    return Array.from(byQid.values())
      .sort((a, b) => a.number - b.number || a.qid.localeCompare(b.qid))
      .slice(0, pageLimit)
      .map((entry) => entry.qid);
  }

  async works(qids: string[]): Promise<Work[]> {
    const uniqueQids: string[] = [];
    const seen = new Set<string>();
    for (const rawQid of qids) {
      const qid = rawQid.trim();
      if (!/^Q\d+$/.test(qid) || seen.has(qid)) continue;
      seen.add(qid);
      uniqueQids.push(qid);
    }

    const byQid = new Map<string, Work>();
    for (let offset = 0; offset < uniqueQids.length; offset += MAX_ENTITY_BATCH) {
      const batch = uniqueQids.slice(offset, offset + MAX_ENTITY_BATCH);
      const params = new URLSearchParams({
        action: "wbgetentities",
        ids: batch.join("|"),
        props: "claims|labels|aliases|sitelinks",
        languages: "fa|en",
        format: "json",
      });

      const data = await this.fetchJson<WbGetEntitiesResponse>(
        `${WIKIDATA_API_ENDPOINT}?${params.toString()}`,
        "api",
      );
      if (data.error) {
        throw new Error(
          `Wikidata API error: ${data.error.code ?? "unknown"}${data.error.info ? ` (${data.error.info})` : ""}`,
        );
      }

      const entities = data.entities ?? {};
      for (const qid of batch) {
        const entity = entities[qid];
        if (!entity || entity.missing !== undefined) continue;
        const work = toEntityMap(entity, qid);
        if (work) byQid.set(qid, work);
      }
    }

    return uniqueQids
      .map((qid) => byQid.get(qid))
      .filter((work): work is Work => work !== undefined);
  }

  async redirects(
    lang: "fa" | "en",
    titles: string[],
  ): Promise<Map<string, string[]>> {
    const requestedTitles: string[] = [];
    const seen = new Set<string>();
    for (const rawTitle of titles) {
      const title = rawTitle.trim();
      if (!title || seen.has(title)) continue;
      seen.add(title);
      requestedTitles.push(title);
    }

    const result = new Map<string, string[]>();
    const addRedirect = (title: string, redirectTitle: string): void => {
      const existing = result.get(title);
      if (!existing) {
        result.set(title, [redirectTitle]);
      } else if (!existing.includes(redirectTitle)) {
        existing.push(redirectTitle);
      }
    };

    for (const title of requestedTitles) result.set(title, []);

    const bucket: FetchBucket =
      lang === "fa" ? "wikipedia-fa" : "wikipedia-en";
    const apiEndpoint = `https://${lang}.wikipedia.org/w/api.php`;

    for (
      let offset = 0;
      offset < requestedTitles.length;
      offset += MAX_TITLE_BATCH
    ) {
      const batch = requestedTitles.slice(offset, offset + MAX_TITLE_BATCH);
      let continuation: Record<string, string> = {};
      const normalized = new Map<string, string>();
      const redirectMap = new Map<string, string>();

      for (let guard = 0; guard < 1_000; guard += 1) {
        const params = new URLSearchParams({
          action: "query",
          prop: "redirects",
          titles: batch.join("|"),
          redirects: "1",
          rdnamespace: "0",
          rdlimit: "max",
          format: "json",
        });
        for (const [key, value] of Object.entries(continuation)) {
          params.set(key, value);
        }

        const data = await this.fetchJson<QueryResponse>(
          `${apiEndpoint}?${params.toString()}`,
          bucket,
        );
        if (data.error) {
          throw new Error(
            `MediaWiki API error: ${data.error.code ?? "unknown"}${data.error.info ? ` (${data.error.info})` : ""}`,
          );
        }

        for (const item of data.query?.normalized ?? []) {
          if (item.from && item.to) normalized.set(item.from, item.to);
        }
        for (const item of data.query?.redirects ?? []) {
          if (item.from && item.to) redirectMap.set(item.from, item.to);
        }

        const pages = data.query?.pages ?? {};
        const pagesByTitle = new Map<string, QueryPage>();
        for (const page of Object.values(pages)) {
          if (page.title) pagesByTitle.set(page.title, page);
        }

        for (const requestedTitle of batch) {
          let pageTitle = requestedTitle;
          for (let hops = 0; hops < 10; hops += 1) {
            const next = normalized.get(pageTitle) ?? redirectMap.get(pageTitle);
            if (!next || next === pageTitle) break;
            pageTitle = next;
          }
          const page = pagesByTitle.get(pageTitle);
          for (const redirect of page?.redirects ?? []) {
            const redirectTitle = asString(redirect.title);
            if (!redirectTitle) continue;
            if (redirect.ns !== undefined && redirect.ns !== 0) continue;
            addRedirect(requestedTitle, redirectTitle);
          }
        }

        const next = data.continue;
        if (!next || Object.keys(next).length === 0) break;
        continuation = next;
        if (guard === 999) {
          throw new Error("MediaWiki redirect continuation limit exceeded");
        }
      }
    }

    return result;
  }

  private buildPageQuery(scope: Scope, since: number, limit: number): string {
    const types = DIRECT_TYPES.map((qid) => `wd:${qid}`).join(" ");
    const numericFilter = `BIND(xsd:integer(STRAFTER(STR(?item), "entity/Q")) AS ?n)
  FILTER(?n > ${since})`;

    const prefixes = `PREFIX wd: <http://www.wikidata.org/entity/>
PREFIX wdt: <http://www.wikidata.org/prop/direct/>
PREFIX schema: <http://schema.org/>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>`;

    if (scope === "iran") {
      return `${prefixes}
SELECT DISTINCT ?item ?n WHERE {
  ?item wdt:P495 wd:Q794 .
  VALUES ?type { ${types} }
  ?item wdt:P31 ?type .
  ${numericFilter}
}
ORDER BY ?n
LIMIT ${limit}`;
    }

    return `${prefixes}
SELECT DISTINCT ?item ?n WHERE {
  VALUES ?type { ${types} }
  ?item wdt:P31 ?type .
  ?faArticle schema:about ?item .
  FILTER(STRSTARTS(STR(?faArticle), "https://fa.wikipedia.org/"))
  ${numericFilter}
}
ORDER BY ?n
LIMIT ${limit}`;
  }

  private async fetchJson<T>(
    url: string,
    bucket: FetchBucket,
  ): Promise<T> {
    return this.schedule(bucket, async () => {
      let lastError: unknown;

      for (let attempt = 0; attempt <= this.maxRetries; attempt += 1) {
        const controller = new AbortController();
        let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
        const timeoutPromise = new Promise<never>((_, reject) => {
          timeoutHandle = setTimeout(() => {
            controller.abort();
            const timeoutError = new Error(
              `Request timed out after ${this.timeoutMs}ms for ${url}`,
            );
            timeoutError.name = "AbortError";
            reject(timeoutError);
          }, this.timeoutMs);
        });

        try {
          const response = await Promise.race([
            this.fetchImpl(url, {
              method: "GET",
              headers: {
                "User-Agent": this.userAgent,
                Accept:
                  bucket === "wdqs"
                    ? "application/sparql-results+json"
                    : "application/json",
              },
              signal: controller.signal,
            }),
            timeoutPromise,
          ]);

          if (response.ok) {
            return (await Promise.race([
              response.json() as Promise<T>,
              timeoutPromise,
            ])) as T;
          }

          try {
            await response.body?.cancel();
          } catch {
            // Ignore errors while discarding an error response body.
          }
          if (timeoutHandle !== undefined) {
            clearTimeout(timeoutHandle);
            timeoutHandle = undefined;
          }

          const retryAfterMs = parseRetryAfter(
            response.headers?.get("retry-after") ?? null,
            this.now(),
          );
          const error = new HttpError(response.status, url, retryAfterMs);
          if (!isRetryableStatus(response.status) || attempt === this.maxRetries) {
            throw error;
          }

          await this.sleep(this.retryDelayMs(bucket, attempt, response.status, retryAfterMs));
        } catch (error) {
          if (error instanceof HttpError) {
            lastError = error;
            if (!isRetryableStatus(error.status) || attempt === this.maxRetries) {
              throw error;
            }
            await this.sleep(
              this.retryDelayMs(bucket, attempt, error.status, error.retryAfterMs),
            );
            continue;
          }

          lastError = error;
          if (attempt === this.maxRetries) throw error;
          await this.sleep(this.retryDelayMs(bucket, attempt, 0, null));
        } finally {
          if (timeoutHandle !== undefined) clearTimeout(timeoutHandle);
        }
      }

      throw lastError instanceof Error
        ? lastError
        : new Error(`Request failed for ${url}`);
    });
  }

  private retryDelayMs(
    _bucket: FetchBucket,
    attempt: number,
    _status: number,
    retryAfterMs: number | null,
  ): number {
    const maxWait = 300_000;
    if (retryAfterMs !== null) {
      return Math.max(0, retryAfterMs);
    }
    if (this.retryBaseMs !== undefined) {
      return Math.min(maxWait, this.retryBaseMs * 2 ** attempt);
    }
    const defaultBackoffMs = [2_000, 5_000, 10_000, 20_000, 30_000];
    return defaultBackoffMs[Math.min(attempt, defaultBackoffMs.length - 1)];
  }

  private async schedule<T>(bucket: FetchBucket, task: () => Promise<T>): Promise<T> {
    let release!: () => void;
    const previous = this.queue;
    this.queue = new Promise<void>((resolve) => {
      release = resolve;
    });

    await previous;
    try {
      const interval = this.bucketIntervals[bucket];
      const lastStarted = this.lastStartedAt.get(bucket);
      if (lastStarted !== undefined) {
        const wait = lastStarted + interval - this.now();
        if (wait > 0) await this.sleep(wait);
      }
      this.lastStartedAt.set(bucket, this.now());
      return await task();
    } finally {
      release();
    }
  }
}
