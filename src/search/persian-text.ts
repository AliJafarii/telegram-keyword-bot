export interface TitleHints {
  core: string;
  intentTokens: string[];
  year?: number;
  season?: number;
  episode?: number;
}

const PERSIAN_DIGITS: Record<string, string> = {
  '\u06F0': '0', '\u06F1': '1', '\u06F2': '2', '\u06F3': '3', '\u06F4': '4',
  '\u06F5': '5', '\u06F6': '6', '\u06F7': '7', '\u06F8': '8', '\u06F9': '9',
  '\u0660': '0', '\u0661': '1', '\u0662': '2', '\u0663': '3', '\u0664': '4',
  '\u0665': '5', '\u0666': '6', '\u0667': '7', '\u0668': '8', '\u0669': '9'
};

const LETTER_FOLD: Record<string, string> = {
  '\u064A': '\u06CC',
  '\u0649': '\u06CC',
  '\u0626': '\u06CC',
  '\u0643': '\u06A9',
  '\u0623': '\u0627',
  '\u0625': '\u0627',
  '\u0671': '\u0627',
  '\u0622': '\u0627',
  '\u0624': '\u0648',
  '\u0629': '\u0647',
  '\u06C0': '\u0647'
};

function stripEmoji(text: string): string {
  return text
    .replace(/\p{Extended_Pictographic}(?:\uFE0F|\u200D\p{Extended_Pictographic})*/gu, ' ')
    .replace(/[\u{1F1E6}-\u{1F1FF}\u{1F3FB}-\u{1F3FF}\uFE0F\u20E3]/gu, ' ');
}

function convertDigits(text: string): string {
  return text.replace(/[\u06F0-\u06F9\u0660-\u0669]/g, (ch) => PERSIAN_DIGITS[ch] || ch);
}

function foldLetters(text: string): string {
  return text.replace(/[\u064A\u0649\u0626\u0643\u0623\u0625\u0671\u0622\u0624\u0629\u06C0]/g, (ch) => LETTER_FOLD[ch] || ch);
}

function removeControlsAndMarks(text: string): string {
  return text
    .replace(/\u200C/g, ' ')
    .replace(/[\u0610-\u061A\u064B-\u065F\u0670\u06D6-\u06ED]/g, '')
    .replace(/\p{M}+/gu, '')
    .replace(/\u0640/g, '')
    .replace(/[\u061C\u200B\u200D\u200E\u200F\u202A-\u202E\u2060-\u2069\uFEFF]/g, '');
}

export function normalizeFa(text: unknown): string {
  let value = String(text ?? '').normalize('NFKC').toLowerCase();
  value = stripEmoji(value);
  value = removeControlsAndMarks(value);
  value = convertDigits(value);
  value = foldLetters(value);
  value = value.replace(/[^\p{L}\p{N}]+/gu, ' ');
  return value.replace(/\s+/g, ' ').trim();
}

export function compactFa(text: unknown): string {
  return normalizeFa(text).replace(/\s+/g, '');
}

export function skeletonFa(text: unknown): string {
  return compactFa(text).replace(/[\u0627\u0648\u06CC\u0647]/g, '');
}

// Latin/Finglish folding map (lowercase input):
// kh -> x, sh -> S, ch -> C, gh -> G, q -> G, zh -> Z, ph -> f, th -> t.
// Uppercase placeholders S/C/G/Z keep folded digraphs distinct from single letters.
export function normalizeLatin(text: unknown): string {
  let value = String(text ?? '').normalize('NFKC').toLowerCase();
  value = stripEmoji(value);
  value = value.normalize('NFD').replace(/\p{Mn}+/gu, '').normalize('NFC');
  value = removeControlsAndMarks(value);
  value = convertDigits(value);
  value = value.replace(/[^\p{L}\p{N}]+/gu, ' ');
  value = value.replace(/\s+/g, ' ').trim();
  value = value
    .replace(/kh/g, 'x')
    .replace(/sh/g, 'S')
    .replace(/ch/g, 'C')
    .replace(/gh/g, 'G')
    .replace(/q/g, 'G')
    .replace(/zh/g, 'Z')
    .replace(/ph/g, 'f')
    .replace(/th/g, 't');
  return value.replace(/(.)\1+/g, '$1');
}

export function compactLatin(text: unknown): string {
  return normalizeLatin(text).replace(/\s+/g, '');
}

export function skeletonLatin(text: unknown): string {
  return normalizeLatin(text)
    .split(' ')
    .filter(Boolean)
    .map((word) => {
      const withoutMuteH = word.replace(/eh$/i, 'e');
      return withoutMuteH.replace(/[aeiou]/g, '');
    })
    .join('');
}

const FA_TO_LATIN: Record<string, string> = {
  '\u0622': 'a', '\u0627': 'a',
  '\u0648': 'o',
  '\u06CC': 'i',
  '\u0647': 'h',
  '\u0634': 'sh',
  '\u062E': 'kh',
  '\u0686': 'ch',
  '\u0642': 'gh', '\u063A': 'gh',
  '\u0698': 'zh',
  '\u062C': 'j',
  '\u062B': 's', '\u0633': 's', '\u0635': 's',
  '\u0630': 'z', '\u0632': 'z', '\u0636': 'z', '\u0638': 'z',
  '\u0637': 't', '\u062A': 't',
  '\u062D': 'h',
  '\u0639': 'a', '\u0621': 'a',
  '\u06A9': 'k', '\u06AF': 'g', '\u067E': 'p', '\u0628': 'b',
  '\u0646': 'n', '\u0645': 'm', '\u0631': 'r', '\u0644': 'l',
  '\u062F': 'd', '\u0641': 'f'
};

const FA_VOWELISH = new Set(['\u0627', '\u0622', '\u0648', '\u06CC', '\u0647', '\u0639', '\u0621']);

function transliterateWord(word: string): { base: string; finalH: string; longVowel: string; silentE: string } {
  const chars = Array.from(word);
  let base = '';
  let longVowel = '';
  let finalH = '';
  const finalIsHe = chars.length > 0 && chars[chars.length - 1] === '\u0647';
  let hasLongVowelOption = false;

  for (let i = 0; i < chars.length; i++) {
    const ch = chars[i];
    const isLast = i === chars.length - 1;
    if (ch === '\u0648') {
      const prev = i > 0 ? chars[i - 1] : '';
      const next = i + 1 < chars.length ? chars[i + 1] : '';
      if (FA_VOWELISH.has(prev) && FA_VOWELISH.has(next)) {
        base += 'v';
        longVowel += 'v';
      } else {
        base += 'o';
        longVowel += 'oo';
        hasLongVowelOption = true;
      }
      continue;
    }
    if (ch === '\u06CC') {
      base += 'i';
      longVowel += 'ee';
      hasLongVowelOption = true;
      continue;
    }
    if (ch === '\u0647') {
      if (isLast) {
        base += 'e';
        longVowel += 'e';
      } else {
        base += 'h';
        longVowel += 'h';
      }
      continue;
    }
    if (/^[0-9]$/.test(ch)) {
      base += ch;
      longVowel += ch;
      continue;
    }
    const mapped = FA_TO_LATIN[ch];
    if (mapped !== undefined) {
      base += mapped;
      longVowel += mapped;
    }
  }

  if (finalIsHe) {
    finalH = `${base}h`;
  } else {
    finalH = base;
  }

  const endsWithConsonant = /[^aeiou]$/.test(base);
  const silentE = endsWithConsonant ? `${base}e` : base;

  return {
    base,
    finalH,
    longVowel: hasLongVowelOption ? longVowel : base,
    silentE
  };
}

export function transliterateFaToLatin(text: unknown): string[] {
  const words = normalizeFa(text).split(' ').filter(Boolean);
  if (!words.length) return [];

  const parts = words.map(transliterateWord);
  const join = (selector: (part: ReturnType<typeof transliterateWord>, index: number, last: boolean) => string) =>
    parts.map((part, index) => selector(part, index, index === parts.length - 1)).join(' ');

  const base = join((part) => part.base);
  const finalHAll = join((part) => part.finalH);
  const finalH = join((part, _index, last) => (last ? part.silentE : part.finalH));
  const longVowel = join((part) => part.longVowel);

  const variants: string[] = [];
  const add = (value: string) => {
    if (value && !variants.includes(value) && variants.length < 4) variants.push(value);
  };

  add(base);
  add(finalHAll);
  add(finalH);
  add(longVowel);

  // Common Finglish spelling writes و as "u" in some words.
  if (variants.length < 4) {
    add(parts.map((part) => part.base.replace(/o/g, 'u')).join(' '));
  }

  // Common Finglish spelling inserts a short vowel into an initial consonant cluster.
  if (variants.length < 4) {
    const addVowelAfterCluster = (word: string): string => {
      const match = word.match(/^([bcdfghjklmnpqrstvwxyz]+)/i);
      if (!match) return word;
      const cluster = match[1];
      let prefixLength = 1;
      if (cluster.length >= 2) {
        const pair = cluster.slice(0, 2).toLowerCase();
        if (['sh', 'ch', 'kh', 'gh', 'zh', 'th', 'ph'].includes(pair)) prefixLength = 2;
      }
      if (cluster.length <= prefixLength) return word;
      return `${word.slice(0, prefixLength)}a${word.slice(prefixLength)}`;
    };
    add(parts.map((part) => addVowelAfterCluster(part.base)).join(' '));
  }

  return variants;
}

const INTENT_WORDS = new Set([
  'فیلم', 'سریال', 'انیمیشن', 'انیمه', 'کارتون', 'برنامه', 'شو',
  'دانلود', 'دوبله', 'زیرنویس', 'رایگان', 'کامل', 'نسخه',
  'قسمت', 'فصل',
  'movie', 'movies', 'film', 'films', 'series', 'serie', 'anime', 'animation',
  'cartoon', 'cartoons', 'program', 'show', 'download', 'downloaded',
  'dubbed', 'dub', 'sub', 'subbed', 'subtitle', 'subtitles',
  'free', 'complete', 'full', 'version', 'episode', 'season',
  'hd', 'fhd', '1080p', '720p', '480p'
]);

const INTENT_PHRASES: string[][] = [
  ['با', 'کیفیت'],
  ['زیر', 'نویس'],
  ['with', 'quality'],
  ['with', 'hd']
];

function isPureDigits(token: string): boolean {
  return /^[0-9]+$/.test(token);
}

function isYearToken(token: string): boolean {
  return /^(?:13|14|19|20)[0-9]{2}$/.test(token);
}

function isEdgeIntentToken(token: string): boolean {
  if (INTENT_WORDS.has(token) || isPureDigits(token) || isYearToken(token)) return true;
  return /^(?:فصل|season|قسمت|episode)[0-9]{1,3}$/.test(token);
}

function extractSeasonOrEpisode(tokens: string[], keywords: string[]): number | undefined {
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i];
    for (const keyword of keywords) {
      if (token === keyword) {
        const next = tokens[i + 1];
        if (next && /^[0-9]{1,3}$/.test(next)) return Number(next);
      } else if (token.startsWith(keyword)) {
        const rest = token.slice(keyword.length);
        if (/^[0-9]{1,3}$/.test(rest)) return Number(rest);
      }
    }
  }
  return undefined;
}

export function stripIntentAndParse(input: unknown): TitleHints {
  const normalized = normalizeFa(input);
  const tokens = normalized ? normalized.split(' ') : [];

  let year: number | undefined;
  for (const token of tokens) {
    if (isYearToken(token)) {
      year = Number(token);
      break;
    }
  }
  const season = extractSeasonOrEpisode(tokens, ['فصل', 'season']);
  const episode = extractSeasonOrEpisode(tokens, ['قسمت', 'episode']);

  let left = 0;
  let right = tokens.length - 1;
  const removed = new Set<number>();

  while (left <= right) {
    let matched = 0;
    for (const phrase of INTENT_PHRASES) {
      if (left + phrase.length - 1 <= right &&
          phrase.every((part, index) => tokens[left + index] === part)) {
        matched = phrase.length;
        break;
      }
    }
    if (!matched && isEdgeIntentToken(tokens[left])) matched = 1;
    if (!matched) break;
    for (let i = left; i < left + matched; i++) removed.add(i);
    left += matched;
  }

  while (left <= right) {
    let matched = 0;
    for (const phrase of INTENT_PHRASES) {
      const start = right - phrase.length + 1;
      if (start >= left && phrase.every((part, index) => tokens[start + index] === part)) {
        matched = phrase.length;
        break;
      }
    }
    if (!matched && isEdgeIntentToken(tokens[right])) matched = 1;
    if (!matched) break;
    for (let i = right - matched + 1; i <= right; i++) removed.add(i);
    right -= matched;
  }

  const core = tokens.filter((_, index) => index >= left && index <= right).join(' ');
  const intentTokens = tokens.filter((_, index) => removed.has(index));

  return {
    core,
    intentTokens,
    year,
    season,
    episode
  };
}
