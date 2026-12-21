import { normalizeFa } from './persian-text';
import { evaluateTitleSpecificity, hasTrendingTitleAnnouncement, isGenericTitle, workPrimaryTitle } from '../catalog/title-specificity';

export const TRENDING_RECENT_WINDOW_MS = 7 * 24 * 60 * 60 * 1000;
export const TRENDING_SNAPSHOT_TTL_MS = 3 * 60 * 60 * 1000;
export const TRENDING_BUDGET_MS = 75000;
export const TRENDING_PERSIST_RESERVE_MS = 3000;
export const TRENDING_MAX_CHANNELS = 20;
export const TRENDING_HISTORY_LIMIT = 100;
export const TRENDING_TOP_LIMIT = 100;
export const TRENDING_MAX_INVITE_CANDIDATES = 200;
const TRENDING_MAX_ONE_WORD_ALIAS_WORK_COUNT = 1;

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

const TITLE_CONTEXT_LABELS = new Set([
  'فیلم', 'سریال', 'انیمیشن', 'انیمه', 'کارتون', 'برنامه', 'شو',
  'دانلود', 'دوبله', 'زیرنویس', 'نسخه',
  'movie', 'movies', 'film', 'films', 'series', 'serie', 'anime', 'animation',
  'cartoon', 'cartoons', 'program', 'show', 'download', 'downloaded',
  'dubbed', 'dub', 'sub', 'subbed', 'subtitle', 'subtitles'
]);

const TITLE_CONTEXT_METADATA = new Set([
  ...INTENT_ONLY_WORDS,
  'کیفیت', 'quality', 'web', 'dl', 'bluray', 'brrip', 'hdtv',
  'x264', 'x265', 'hevc', '4k', '8k', '2160p', '1440p', '360p', 'hq', 'uhd', 'sd',
  'فارسی', 'persian', 'farsi'
]);

const AMBIGUOUS_ONE_WORD_TITLES = new Set([
  'من', 'تو', 'او', 'وی', 'ما', 'شما', 'ایشان', 'آنها', 'انها', 'اینها',
  'خود', 'خودم', 'خودت', 'خودش', 'خودمان', 'خودتان', 'خودشان', 'کسی',
  'این', 'آن', 'چه', 'چی', 'کی', 'کجا', 'چرا', 'چگونه', 'چطور',
  'از', 'به', 'با', 'در', 'بر', 'تا', 'برای', 'نزد', 'نزدیک', 'بدون', 'بی',
  'جز', 'غیر', 'مثل', 'مانند', 'روی', 'زیر', 'بین', 'میان', 'هنگام', 'سوی',
  'طرف', 'درباره', 'درون', 'بیرون', 'پیش',
  'و', 'یا', 'اما', 'ولی', 'که', 'چون', 'اگر', 'پس', 'نه', 'هم', 'نیز',
  'بلکه', 'زیرا', 'مگر', 'لیکن', 'والا', 'وگرنه', 'چنانچه',
  'ده', 'دوست',
  'i', 'me', 'my', 'mine', 'myself', 'you', 'your', 'yours', 'yourself', 'yourselves',
  'he', 'him', 'his', 'himself', 'she', 'her', 'hers', 'herself',
  'it', 'its', 'itself', 'we', 'us', 'our', 'ours', 'ourselves',
  'they', 'them', 'their', 'theirs', 'themselves',
  'this', 'that', 'these', 'those', 'who', 'whom', 'whose', 'which', 'what',
  'whoever', 'whomever', 'whichever', 'whatever', 'one',
  'a', 'an', 'the',
  'aboard', 'about', 'above', 'across', 'after', 'against', 'along', 'amid', 'among',
  'around', 'as', 'at', 'before', 'behind', 'below', 'beneath', 'beside', 'besides',
  'between', 'beyond', 'by', 'despite', 'down', 'during', 'except', 'for', 'from',
  'in', 'inside', 'into', 'like', 'near', 'of', 'off', 'on', 'onto', 'opposite',
  'out', 'outside', 'over', 'past', 'per', 'since', 'through', 'throughout', 'till',
  'to', 'toward', 'towards', 'under', 'underneath', 'until', 'up', 'upon', 'via',
  'with', 'within', 'without',
  'and', 'or', 'but', 'nor', 'so', 'yet', 'if', 'than', 'then', 'when', 'while',
  'because', 'although', 'though', 'unless', 'whether', 'both', 'either', 'neither',
  'once', 'whereas', 'wherever', 'whenever', 'however', 'therefore', 'moreover',
  'furthermore', 'nevertheless', 'otherwise', 'meanwhile', 'plus', 'also',
  'ten'
].map((word) => normalizeTrendingText(word)));

export type TrendingScript = 'fa' | 'latin';

export interface TrendingWorkInfo {
  id: string;
  title_fa?: string | null;
  title_en?: string | null;
  original_title?: string | null;
  release_year?: number | string | null;
  year?: number | string | null;
  kind?: string | null;
  is_animation?: boolean | null;
}

export interface TrendingAliasInput {
  work_id?: string | number | null;
  text?: string | null;
  lang?: string | null;
  source?: string | null;
  trust?: number | string | null;
  active?: boolean | null;
}

export interface TrendingDictionary {
  works: Map<string, TrendingWorkInfo>;
  workTitles: Map<string, string[]>;
  spaced: Map<string, string[]>;
  compact: Map<string, string[]>;
  ambiguousSingleWord: Map<string, Set<string>>;
  maxPhraseTokens: number;
  maxCompactChars: number;
  termCount: number;
}

export interface TrendingMessageInput {
  channelKey: string;
  messageId: number;
  text: string;
  dateMs: number;
  messageLink?: string | null;
}

export interface TrendingAggregate {
  workId: string;
  work: TrendingWorkInfo;
  channelCount: number;
  mentionCount: number;
  recentMentionCount: number;
  score: number;
  sampleLinks: string[];
  ambiguousTitle: boolean;
}

export interface TrendingAggregateStats {
  guardRejected: number;
  markerRejected: number;
  trendUnannouncedRejected: number;
  droppedGenericWorks: number;
  collapsedWorks: number;
  collapsedGenericWorks: number;
  ambiguousTitles: number;
}

export interface TrendingScoreInput {
  channelCount: number;
  mentionCount: number;
  recentMentionCount?: number;
}

function hasPersianScript(text: string): boolean {
  return /[\u0600-\u06FF\u0750-\u077F\u08A0-\u08FF]/.test(text);
}

function cleanText(value: unknown): string {
  return String(value ?? '').trim().replace(/\s+/g, ' ');
}

function isIntentOnly(normalized: string): boolean {
  const tokens = normalized.split(' ').filter(Boolean);
  return !tokens.length || tokens.every((token) => INTENT_ONLY_WORDS.has(token));
}

export function normalizeTrendingText(text: unknown, _script?: TrendingScript): string {
  return normalizeFa(text);
}

export function isPromoTelegramLink(link: unknown): boolean {
  const raw = String(link ?? '').trim();
  if (!raw) return false;
  if (/[?&](?:start|startgroup|startapp)=/i.test(raw)) return true;
  if (/^(?:https?:\/\/)?(?:www\.)?(?:t|telegram)\.me\/(?:s\/)?[A-Za-z0-9_]+bot(?:[/?#]|$)/i.test(raw)) return true;
  return false;
}

export function isRecentTrendingMessage(
  dateMs: number,
  nowMs: number,
  windowMs: number = TRENDING_RECENT_WINDOW_MS
): boolean {
  if (!Number.isFinite(dateMs) || dateMs <= 0) return false;
  return dateMs >= nowMs - windowMs;
}

export function computeTrendingScore(input: TrendingScoreInput): number {
  const channelCount = Math.max(0, Math.floor(Number(input.channelCount) || 0));
  const mentionCount = Math.max(0, Math.floor(Number(input.mentionCount) || 0));
  const recentMentionCount = Math.max(0, Math.floor(Number(input.recentMentionCount) || 0));
  return channelCount * 3 + Math.min(mentionCount, 10) + Math.min(recentMentionCount, 5);
}

export function buildTrendingDictionary(
  works: TrendingWorkInfo[],
  aliases: TrendingAliasInput[] = []
): TrendingDictionary {
  const workMap = new Map<string, TrendingWorkInfo>();
  const seenTerms = new Set<string>();
  const records: Array<{
    workId: string;
    script: TrendingScript;
    norm: string;
    joined: string;
    fromAlias: boolean;
  }> = [];

  for (const work of works) {
    if (work?.id === null || work?.id === undefined || String(work.id).trim() === '') continue;
    workMap.set(String(work.id), work);
  }

  const addTerm = (rawWorkId: string | number, rawText: unknown, fromAlias: boolean): void => {
    const workId = String(rawWorkId ?? '').trim();
    if (!workId || !workMap.has(workId)) return;
    const text = cleanText(rawText);
    if (!text) return;
    const script: TrendingScript = hasPersianScript(text) ? 'fa' : 'latin';
    const norm = normalizeTrendingText(text, script);
    if (!norm || isIntentOnly(norm) || /^[0-9]+$/.test(norm)) return;
    const joined = norm.replace(/ /g, '');
    if (!joined) return;
    const dedupeKey = `${workId}\u0000${script}\u0000${norm}`;
    if (seenTerms.has(dedupeKey)) return;
    seenTerms.add(dedupeKey);
    records.push({ workId, script, norm, joined, fromAlias });
  };

  for (const work of workMap.values()) {
    addTerm(work.id, work.title_fa, false);
    addTerm(work.id, work.title_en, false);
    addTerm(work.id, work.original_title, false);
  }
  for (const alias of aliases) {
    if (!alias || alias.active === false) continue;
    const source = cleanText(alias.source).toLowerCase();
    const lang = cleanText(alias.lang).toLowerCase();
    if (source.includes('translit') || lang === 'fa-latn' || lang.startsWith('fa-latn-')) continue;
    const workId = alias.work_id === null || alias.work_id === undefined ? '' : String(alias.work_id);
    addTerm(workId, alias.text, true);
  }

  const workTitles = new Map<string, string[]>();
  for (const record of records) {
    const list = workTitles.get(record.workId) || [];
    if (!list.includes(record.norm)) list.push(record.norm);
    workTitles.set(record.workId, list);
  }

  const oneWordWorks = new Map<string, Set<string>>();
  for (const record of records) {
    if (record.norm.includes(' ')) continue;
    const key = `${record.script}:${record.norm}`;
    let set = oneWordWorks.get(key);
    if (!set) {
      set = new Set<string>();
      oneWordWorks.set(key, set);
    }
    set.add(record.workId);
  }

  const spaced = new Map<string, string[]>();
  const compact = new Map<string, string[]>();
  const ambiguousSingleWord = new Map<string, Set<string>>();
  let maxPhraseTokens = 1;
  let maxCompactChars = 1;
  let termCount = 0;

  for (const record of records) {
    if (record.fromAlias && !record.norm.includes(' ')) {
      const key = `${record.script}:${record.norm}`;
      const workCount = oneWordWorks.get(key)?.size ?? 0;
      if (workCount > TRENDING_MAX_ONE_WORD_ALIAS_WORK_COUNT) continue;
    }
    termCount += 1;
    const spacedKey = `${record.script}:${record.norm}`;
    const spacedList = spaced.get(spacedKey) || [];
    if (!spacedList.includes(record.workId)) spacedList.push(record.workId);
    spaced.set(spacedKey, spacedList);

    const compactKey = `${record.script}:${record.joined}`;
    const compactList = compact.get(compactKey) || [];
    if (!compactList.includes(record.workId)) compactList.push(record.workId);
    compact.set(compactKey, compactList);

    if (!record.norm.includes(' ') && AMBIGUOUS_ONE_WORD_TITLES.has(record.norm)) {
      const ambiguousWorkIds = ambiguousSingleWord.get(spacedKey) || new Set<string>();
      ambiguousWorkIds.add(record.workId);
      ambiguousSingleWord.set(spacedKey, ambiguousWorkIds);
    }

    const phraseTokens = record.norm.split(' ').filter(Boolean).length;
    if (phraseTokens > maxPhraseTokens) maxPhraseTokens = phraseTokens;
    if (record.joined.length > maxCompactChars) maxCompactChars = record.joined.length;
  }

  return {
    works: workMap,
    workTitles,
    spaced,
    compact,
    ambiguousSingleWord,
    maxPhraseTokens: Math.max(1, maxPhraseTokens),
    maxCompactChars: Math.max(1, maxCompactChars),
    termCount
  };
}

function isTitleContextMetadataSuffix(tokens: string[]): boolean {
  let index = 0;
  while (index < tokens.length) {
    const token = tokens[index];
    const next = tokens[index + 1];
    if (
      (token === 'با' && next === 'کیفیت')
      || (token === 'with' && (next === 'quality' || next === 'hd'))
    ) {
      index += 2;
      continue;
    }
    if (
      (token === 'فصل' || token === 'season' || token === 'قسمت' || token === 'episode')
      && next
      && /^[0-9]{1,3}$/.test(next)
    ) {
      index += 2;
      continue;
    }
    if (
      /^(?:13|14|19|20)[0-9]{2}$/.test(token)
      || /^[0-9]{3,4}p$/.test(token)
      || TITLE_CONTEXT_METADATA.has(token)
    ) {
      index += 1;
      continue;
    }
    return false;
  }
  return true;
}

export function matchTrendingMessage(
  dictionary: TrendingDictionary,
  messageText: unknown
): string[] {
  const text = String(messageText ?? '');
  if (!text.trim() || dictionary.termCount === 0) return [];
  const found = new Set<string>();
  const scripts: TrendingScript[] = ['fa', 'latin'];

  const addMatches = (key: string, workIds: string[] | undefined): void => {
    const ambiguousWorkIds = dictionary.ambiguousSingleWord?.get(key);
    for (const workId of workIds || []) {
      if (ambiguousWorkIds?.has(workId)) continue;
      found.add(workId);
    }
  };

  for (const script of scripts) {
    const normalized = normalizeTrendingText(text, script);
    const tokens = normalized.split(' ').filter(Boolean);
    if (!tokens.length) continue;
    for (let start = 0; start < tokens.length; start += 1) {
      let phrase = '';
      let joined = '';
      const maxEnd = Math.min(tokens.length, start + dictionary.maxPhraseTokens);
      for (let end = start; end < maxEnd; end += 1) {
        const token = tokens[end];
        phrase = end === start ? token : `${phrase} ${token}`;
        joined += token;
        const spacedKey = `${script}:${phrase}`;
        addMatches(spacedKey, dictionary.spaced.get(spacedKey));
        if (joined.length > dictionary.maxCompactChars) break;
        const compactKey = `${script}:${joined}`;
        addMatches(compactKey, dictionary.compact.get(compactKey));
      }
    }

    for (const rawLine of text.split(/\r?\n/)) {
      const line = normalizeTrendingText(rawLine, script);
      const lineTokens = line.split(' ').filter(Boolean);
      if (!lineTokens.length) continue;
      for (let index = 0; index < lineTokens.length; index += 1) {
        const token = lineTokens[index];
        const key = `${script}:${token}`;
        const ambiguousWorkIds = dictionary.ambiguousSingleWord?.get(key);
        if (!ambiguousWorkIds?.size) continue;
        const before = lineTokens.slice(0, index);
        const after = lineTokens.slice(index + 1);
        const hasLabelPrefix = before.length > 0
          && before.every((item) => TITLE_CONTEXT_LABELS.has(item));
        if (index > 0 && !hasLabelPrefix) continue;
        if (!isTitleContextMetadataSuffix(after)) continue;
        for (const workId of dictionary.spaced.get(key) || []) {
          if (ambiguousWorkIds.has(workId)) found.add(workId);
        }
        for (const workId of dictionary.compact.get(key) || []) {
          if (ambiguousWorkIds.has(workId)) found.add(workId);
        }
      }
    }
  }

  return Array.from(found);
}

export function aggregateTrendingMessagesWithStats(
  dictionary: TrendingDictionary,
  messages: TrendingMessageInput[],
  options: {
    now?: number;
    recentWindowMs?: number;
    maxSampleLinks?: number;
  } = {}
): { aggregates: TrendingAggregate[]; stats: TrendingAggregateStats } {
  const now = Number.isFinite(options.now) ? Number(options.now) : Date.now();
  const recentWindowMs = Math.max(0, Number(options.recentWindowMs ?? TRENDING_RECENT_WINDOW_MS) || 0);
  const maxSampleLinks = Math.max(0, Math.floor(Number(options.maxSampleLinks ?? 5) || 0));
  const stats: TrendingAggregateStats = {
    guardRejected: 0,
    markerRejected: 0,
    trendUnannouncedRejected: 0,
    droppedGenericWorks: 0,
    collapsedWorks: 0,
    collapsedGenericWorks: 0,
    ambiguousTitles: 0
  };
  const matchedGenericWorkIds = new Set<string>();
  const acceptedWorkIds = new Set<string>();

  const states = new Map<string, {
    channels: Set<string>;
    messages: Set<string>;
    recent: Set<string>;
    links: string[];
    seenLinks: Set<string>;
  }>();
  const seenMessages = new Set<string>();

  for (const message of messages) {
    const channelKey = cleanText(message.channelKey);
    const messageId = Number(message.messageId);
    if (!channelKey || !Number.isFinite(messageId) || messageId <= 0) continue;
    const key = `${channelKey}:${messageId}`;
    if (seenMessages.has(key)) continue;
    seenMessages.add(key);

    const matchedWorkIds = matchTrendingMessage(dictionary, message.text);
    if (!matchedWorkIds.length) continue;
    const messageAcceptedWorkIds: string[] = [];
    for (const workId of matchedWorkIds) {
      const work = dictionary.works.get(workId);
      if (!work) continue;
      const generic = isGenericTitle(workPrimaryTitle(work));
      if (generic) matchedGenericWorkIds.add(workId);
      const specificity = evaluateTitleSpecificity(work, message.text);
      if (!specificity.passes) {
        if (specificity.rejectionReason === 'marker') {
          stats.markerRejected += 1;
        } else {
          stats.guardRejected += 1;
        }
        continue;
      }
      const year = work.release_year ?? work.year;
      const titleVariants = dictionary.workTitles?.get(workId) || [workPrimaryTitle(work)];
      const announced = titleVariants.some((titleVariant) => titleVariant
        && hasTrendingTitleAnnouncement(message.text, titleVariant, year, { generic: specificity.generic }));
      if (!announced) {
        stats.trendUnannouncedRejected += 1;
        continue;
      }
      acceptedWorkIds.add(workId);
      messageAcceptedWorkIds.push(workId);
    }
    if (!messageAcceptedWorkIds.length) continue;
    const dateMs = Number(message.dateMs);
    const recent = isRecentTrendingMessage(dateMs, now, recentWindowMs);
    const link = cleanText(message.messageLink);

    for (const workId of messageAcceptedWorkIds) {
      const work = dictionary.works.get(workId);
      if (!work) continue;
      let state = states.get(workId);
      if (!state) {
        state = {
          channels: new Set<string>(),
          messages: new Set<string>(),
          recent: new Set<string>(),
          links: [],
          seenLinks: new Set<string>()
        };
        states.set(workId, state);
      }
      state.channels.add(channelKey);
      state.messages.add(key);
      if (recent) state.recent.add(key);
      if (
        link
        && !isPromoTelegramLink(link)
        && !state.seenLinks.has(link)
        && state.links.length < maxSampleLinks
      ) {
        state.seenLinks.add(link);
        state.links.push(link);
      }
    }
  }

  const grouped = new Map<string, {
    workId: string;
    work: TrendingWorkInfo;
    workIds: Set<string>;
    channels: Set<string>;
    messages: Set<string>;
    recent: Set<string>;
    links: string[];
    seenLinks: Set<string>;
  }>();

  for (const [workId, state] of states.entries()) {
    const work = dictionary.works.get(workId);
    if (!work) continue;
    const normalizedTitle = normalizeFa(workPrimaryTitle(work));
    const key = normalizedTitle || `__work__:${workId}`;
    let group = grouped.get(key);
    if (!group) {
      group = {
        workId,
        work,
        workIds: new Set<string>(),
        channels: new Set<string>(),
        messages: new Set<string>(),
        recent: new Set<string>(),
        links: [],
        seenLinks: new Set<string>()
      };
      grouped.set(key, group);
    }
    if (compareWorkIds(workId, group.workId) < 0) {
      group.workId = workId;
      group.work = work;
    }
    group.workIds.add(workId);
    for (const channel of state.channels) group.channels.add(channel);
    for (const message of state.messages) group.messages.add(message);
    for (const recent of state.recent) group.recent.add(recent);
    for (const link of state.links) {
      if (!link || group.seenLinks.has(link) || group.links.length >= maxSampleLinks) continue;
      group.seenLinks.add(link);
      group.links.push(link);
    }
  }

  for (const workId of matchedGenericWorkIds) {
    if (!acceptedWorkIds.has(workId)) stats.droppedGenericWorks += 1;
  }

  const out: TrendingAggregate[] = [];
  for (const group of grouped.values()) {
    const channelCount = group.channels.size;
    const mentionCount = group.messages.size;
    const recentMentionCount = group.recent.size;
    const ambiguousTitle = group.workIds.size > 1;
    if (ambiguousTitle) {
      stats.ambiguousTitles += 1;
      const collapsedCount = group.workIds.size - 1;
      stats.collapsedWorks += collapsedCount;
      if (isGenericTitle(workPrimaryTitle(group.work))) {
        stats.collapsedGenericWorks += collapsedCount;
      }
    }
    out.push({
      workId: group.workId,
      work: group.work,
      channelCount,
      mentionCount,
      recentMentionCount,
      score: computeTrendingScore({ channelCount, mentionCount, recentMentionCount }),
      sampleLinks: group.links,
      ambiguousTitle
    });
  }

  out.sort((left, right) =>
    right.score - left.score
    || right.channelCount - left.channelCount
    || right.mentionCount - left.mentionCount
    || left.workId.localeCompare(right.workId)
  );
  return { aggregates: out, stats };
}

function compareWorkIds(left: string, right: string): number {
  const leftNumber = Number(left);
  const rightNumber = Number(right);
  if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber) && leftNumber !== rightNumber) {
    return leftNumber - rightNumber;
  }
  return left.localeCompare(right);
}

export function aggregateTrendingMessages(
  dictionary: TrendingDictionary,
  messages: TrendingMessageInput[],
  options: {
    now?: number;
    recentWindowMs?: number;
    maxSampleLinks?: number;
  } = {}
): TrendingAggregate[] {
  return aggregateTrendingMessagesWithStats(dictionary, messages, options).aggregates;
}

export function isTrendingSnapshotFresh(
  lastRunAt: unknown,
  nowMs: number = Date.now(),
  maxAgeMs: number = TRENDING_SNAPSHOT_TTL_MS
): boolean {
  if (lastRunAt === null || lastRunAt === undefined || lastRunAt === '') return false;
  const parsed = lastRunAt instanceof Date
    ? lastRunAt.getTime()
    : (typeof lastRunAt === 'number' ? lastRunAt : Date.parse(String(lastRunAt)));
  if (!Number.isFinite(parsed)) return false;
  const age = nowMs - parsed;
  return age >= -60000 && age <= Math.max(0, maxAgeMs);
}
