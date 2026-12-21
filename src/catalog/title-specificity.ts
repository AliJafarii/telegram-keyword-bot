import { compactFa, normalizeFa } from '../search/persian-text';
import { PERSIAN_COMMON_WORDS } from './persian-common-words';

export const COMMON_PERSIAN_TITLE_WORDS: ReadonlySet<string> = PERSIAN_COMMON_WORDS;

export const CURATED_PERSIAN_TITLE_WORDS: ReadonlySet<string> = new Set([
  'زندگی', 'دو', 'عشق', 'خانه', 'راه', 'آب', 'آتش', 'جنگ',
  'دریا', 'ماه', 'خورشید', 'شب', 'روز', 'پدر', 'مادر', 'دوست',
  'دل', 'خون', 'مرگ', 'مرد', 'زن', 'بچه', 'شهر', 'روستا',
  'سفر', 'بازی', 'داستان', 'راز', 'رویا', 'انتظار', 'جدایی',
  'غم', 'شادی', 'ترس', 'امید', 'آرزو', 'تنهایی', 'سکوت', 'اشک', 'لبخند'
].map((word) => normalizeFa(word)).filter(Boolean));

export const CURATED_COMMON_TITLE_WORDS: ReadonlySet<string> = CURATED_PERSIAN_TITLE_WORDS;

const PRESERVED_PROPER_TITLES: ReadonlySet<string> = new Set([
  'شاهزاده روم',
  'مرد عنکبوتی',
  'مرد آهنی',
  'مرد مورچه‌ای',
  'پدر خوانده',
  'خانه کاغذی',
  'شهر اشباح'
].map((title) => normalizeFa(title)).filter(Boolean));

export const MEDIA_CUE_PHRASES: readonly string[] = [
  'فیلم', 'سریال', 'انیمیشن', 'انیمه', 'کارتون', 'برنامه', 'شو',
  'قسمت', 'فصل', 'دانلود', 'زیرنویس', 'دوبله', 'کیفیت', 'تماشا',
  'به کارگردانی', 'با بازی', 'IMDb'
].map((cue) => normalizeFa(cue)).filter(Boolean);

export interface SpecificityWorkLike {
  title_fa?: unknown;
  title_en?: unknown;
  original_title?: unknown;
  title?: unknown;
  alias?: unknown;
  year?: unknown;
  release_year?: unknown;
}

function firstNonEmpty(...values: unknown[]): string {
  for (const value of values) {
    const text = String(value ?? '').trim();
    if (text) return text;
  }
  return '';
}

export function workPrimaryTitle(work?: SpecificityWorkLike | null): string {
  if (!work || typeof work !== 'object') return '';
  return firstNonEmpty(work.title_fa, work.title_en, work.original_title, work.title, work.alias);
}

export function workPrimaryYear(work?: SpecificityWorkLike | null): number | null {
  if (!work || typeof work !== 'object') return null;
  const raw = work.release_year ?? work.year;
  if (raw === null || raw === undefined || String(raw).trim() === '') return null;
  const numeric = Number(normalizeFa(raw));
  return Number.isFinite(numeric) ? numeric : null;
}

export function isGenericTitle(title: unknown): boolean {
  const normalized = normalizeFa(title);
  const compact = compactFa(title);
  if (Array.from(compact).length < 4) return true;
  if (!normalized) return true;
  if (PRESERVED_PROPER_TITLES.has(normalized)) return false;
  const tokens = normalized.split(' ').filter(Boolean);
  if (tokens.length === 1) {
    return PERSIAN_COMMON_WORDS.has(tokens[0]) || CURATED_PERSIAN_TITLE_WORDS.has(tokens[0]);
  }
  if (tokens.length === 2) {
    return tokens.every((token) => PERSIAN_COMMON_WORDS.has(token))
      || tokens.some((token) => CURATED_PERSIAN_TITLE_WORDS.has(token));
  }
  return false;
}

export function isGenericWork(work?: SpecificityWorkLike | null): boolean {
  const title = workPrimaryTitle(work);
  return Boolean(title) && isGenericTitle(title);
}

export function hasMediaCue(messageText: unknown, year?: unknown): boolean {
  const normalized = normalizeFa(messageText);
  if (!normalized) return false;
  const tokens = normalized.split(' ').filter(Boolean);

  for (const cue of MEDIA_CUE_PHRASES) {
    if (!cue) continue;
    const cueTokens = cue.split(' ').filter(Boolean);
    if (!cueTokens.length) continue;
    if (cueTokens.length > 1) {
      for (let index = 0; index + cueTokens.length <= tokens.length; index += 1) {
        if (cueTokens.every((cueToken, offset) => tokens[index + offset] === cueToken)) return true;
      }
      continue;
    }
    if (tokens.includes(cueTokens[0])) return true;
  }

  if (year !== null && year !== undefined && String(year).trim() !== '') {
    const yearText = normalizeFa(year);
    if (yearText && tokens.includes(yearText)) return true;
  }
  return false;
}

export type TitleSpecificityRejection = 'none' | 'guard' | 'marker';

export interface TitleSpecificityEvaluation {
  generic: boolean;
  mediaCue: boolean;
  explicitMarker: boolean;
  passes: boolean;
  rejectionReason: TitleSpecificityRejection;
}

const QUOTED_TITLE_PATTERNS: readonly RegExp[] = [
  /«([^»]*)»/g,
  /"([^"]*)"/g,
  /'([^']*)'/g,
  /“([^”]*)”/g,
  /\(([^)]*)\)/g
];

const HASHTAG_PATTERN = /#([\p{L}\p{N}_]+)/gu;

function tokenBoundaryIndexes(haystack: string, needle: string): number[] {
  if (!haystack || !needle) return [];
  const indexes: number[] = [];
  let from = 0;
  while (from <= haystack.length - needle.length) {
    const index = haystack.indexOf(needle, from);
    if (index < 0) break;
    const before = index > 0 ? haystack[index - 1] : '';
    const after = index + needle.length < haystack.length ? haystack[index + needle.length] : '';
    if ((!before || before === ' ') && (!after || after === ' ')) indexes.push(index);
    from = index + 1;
  }
  return indexes;
}

function occursNearYear(
  normalizedText: string,
  normalizedTitle: string,
  normalizedYear: string,
  maxDistance: number
): boolean {
  const titleIndexes = tokenBoundaryIndexes(normalizedText, normalizedTitle);
  if (!titleIndexes.length) return false;
  const yearIndexes = tokenBoundaryIndexes(normalizedText, normalizedYear);
  if (!yearIndexes.length) return false;
  for (const titleIndex of titleIndexes) {
    const titleEnd = titleIndex + normalizedTitle.length;
    for (const yearIndex of yearIndexes) {
      const yearEnd = yearIndex + normalizedYear.length;
      const gap = yearIndex >= titleEnd
        ? yearIndex - titleEnd
        : titleIndex >= yearEnd
          ? titleIndex - yearEnd
          : 0;
      if (gap <= maxDistance) return true;
    }
  }
  return false;
}

export function hasExplicitTitleMarker(
  messageText: unknown,
  title: unknown,
  year?: unknown
): boolean {
  return hasTitleMarkerWithMode(messageText, title, year, false);
}

function hasTitleMarkerWithMode(
  messageText: unknown,
  title: unknown,
  year: unknown,
  strictGeneric: boolean
): boolean {
  const normalizedTitle = normalizeFa(title);
  const compactTitle = compactFa(title);
  if (!normalizedTitle || !compactTitle) return false;
  const rawText = String(messageText ?? '');
  if (!rawText.trim()) return false;

  const matchesTitle = (value: unknown): boolean => {
    const normalizedValue = normalizeFa(value);
    if (!normalizedValue) return false;
    return normalizedValue === normalizedTitle || compactFa(value) === compactTitle;
  };

  for (const pattern of QUOTED_TITLE_PATTERNS) {
    pattern.lastIndex = 0;
    let match: RegExpExecArray | null;
    while ((match = pattern.exec(rawText)) !== null) {
      if (strictGeneric && String(match[1] ?? '').trim().startsWith('#')) continue;
      if (matchesTitle(match[1])) return true;
    }
  }

  const titleTokens = normalizedTitle.split(' ').filter(Boolean);
  HASHTAG_PATTERN.lastIndex = 0;
  let hashtagMatch: RegExpExecArray | null;
  while ((hashtagMatch = HASHTAG_PATTERN.exec(rawText)) !== null) {
    const hashtagBody = String(hashtagMatch[1] ?? '');
    if (!matchesTitle(hashtagBody)) continue;
    if (strictGeneric) {
      if (titleTokens.length <= 1) continue;
      if (!hashtagBody.includes('_')) continue;
      if (normalizeFa(hashtagBody) !== normalizedTitle) continue;
    }
    return true;
  }

  if (year !== null && year !== undefined && String(year).trim() !== '') {
    const normalizedYear = normalizeFa(year);
    if (normalizedYear) {
      const normalizedText = normalizeFa(rawText);
      if (occursNearYear(normalizedText, normalizedTitle, normalizedYear, 80)) return true;
    }
  }

  return false;
}

export function hasTrendingTitleAnnouncement(
  messageText: unknown,
  title: unknown,
  year?: unknown,
  options: { generic?: boolean } = {}
): boolean {
  const generic = options.generic ?? isGenericTitle(title);
  return hasTitleMarkerWithMode(messageText, title, year, generic);
}

export function evaluateTitleSpecificity(
  work: SpecificityWorkLike | null | undefined,
  messageText: unknown
): TitleSpecificityEvaluation {
  if (!work || !isGenericWork(work)) {
    return {
      generic: false,
      mediaCue: true,
      explicitMarker: true,
      passes: true,
      rejectionReason: 'none'
    };
  }
  const year = workPrimaryYear(work);
  const mediaCue = hasMediaCue(messageText, year);
  const explicitMarker = hasExplicitTitleMarker(messageText, workPrimaryTitle(work), year);
  if (!mediaCue) {
    return {
      generic: true,
      mediaCue,
      explicitMarker,
      passes: false,
      rejectionReason: 'guard'
    };
  }
  if (!explicitMarker) {
    return {
      generic: true,
      mediaCue,
      explicitMarker,
      passes: false,
      rejectionReason: 'marker'
    };
  }
  return {
    generic: true,
    mediaCue,
    explicitMarker,
    passes: true,
    rejectionReason: 'none'
  };
}

export function passesTitleSpecificity(
  work: SpecificityWorkLike | null | undefined,
  messageText: unknown
): boolean {
  return evaluateTitleSpecificity(work, messageText).passes;
}
