import { normalizeFa } from '../search/persian-text';

export type ChannelTag = 'animation' | 'movies' | 'series' | 'dubbing' | 'downloads' | 'general';

export const CHANNEL_TAGS: ChannelTag[] = [
  'animation',
  'movies',
  'series',
  'dubbing',
  'downloads',
  'general'
];

const TAG_RULES: Array<{ tag: ChannelTag; needles: string[]; weight: number }> = [
  {
    tag: 'animation',
    needles: ['انیمیشن', 'انیمه', 'کارتون', 'anime', 'cartoon', 'anim'],
    weight: 50
  },
  {
    tag: 'movies',
    needles: ['فیلم', 'movie', 'film', 'سینمایی'],
    weight: 40
  },
  {
    tag: 'series',
    needles: ['سریال', 'series', 'show'],
    weight: 40
  },
  {
    tag: 'dubbing',
    needles: ['دوبله'],
    weight: 20
  },
  {
    tag: 'downloads',
    needles: ['دانلود'],
    weight: 10
  }
];

const MEDIA_RELATED_NEEDLES = [
  'media',
  'film',
  'movie',
  'cinema',
  'series',
  'serial',
  'tv',
  'show',
  'video',
  'clip',
  'channel',
  'کانال',
  'فیلم',
  'سریال',
  'انیمیشن',
  'انیمه',
  'کارتون',
  'سینما',
  'دانلود',
  'رسانه',
  'مدیا',
  'ویدیو',
  'کلیپ'
];

function channelHaystack(title: unknown, username?: unknown): string {
  return normalizeFa(`${String(title ?? '')} ${String(username ?? '')}`);
}

export function classifyChannelTags(title: unknown, username?: unknown): ChannelTag[] {
  const haystack = channelHaystack(title, username);
  if (!haystack) return [];

  const tags: ChannelTag[] = [];
  for (const rule of TAG_RULES) {
    if (rule.needles.some((needle) => haystack.includes(normalizeFa(needle)))) {
      tags.push(rule.tag);
    }
  }

  if (!tags.length && MEDIA_RELATED_NEEDLES.some((needle) => haystack.includes(normalizeFa(needle)))) {
    tags.push('general');
  }

  return tags;
}

export function channelTagWeight(tags: unknown): number {
  if (!Array.isArray(tags)) return 0;
  let score = 0;
  for (const raw of tags) {
    const tag = String(raw) as ChannelTag;
    const rule = TAG_RULES.find((item) => item.tag === tag);
    if (rule) score += rule.weight;
    else if (tag === 'general') score += 1;
  }
  return score;
}

export function computeChannelPriority(tags: unknown, participants?: number | null): number {
  const specificity = channelTagWeight(tags);
  const participantBonus = Number.isFinite(Number(participants))
    ? Math.min(999, Math.max(0, Math.floor(Number(participants) / 1000)))
    : 0;
  return specificity * 1000 + participantBonus;
}

export function desiredPoolTags(input: {
  isAnimation?: boolean | null;
  kind?: string | null;
  queryText?: string | null;
  intentTokens?: string[] | null;
}): ChannelTag[] {
  const haystack = normalizeFa([
    String(input.queryText ?? ''),
    ...(input.intentTokens ?? []).map((token) => String(token))
  ].join(' '));
  const kind = normalizeFa(input.kind || '').replace(/_/g, ' ');
  const animation = Boolean(input.isAnimation)
    || kind.includes('animation')
    || kind.includes('animated')
    || kind.includes('anime')
    || kind.includes(normalizeFa('انیمیشن'))
    || kind.includes(normalizeFa('انیمه'))
    || kind.includes(normalizeFa('کارتون'))
    || TAG_RULES[0].needles.some((needle) => haystack.includes(normalizeFa(needle)));
  if (animation) return ['animation', 'movies', 'series', 'downloads'];

  const hasMovie = haystack.includes(normalizeFa('فیلم'))
    || haystack.includes(normalizeFa('movie'))
    || haystack.includes(normalizeFa('film'))
    || haystack.includes(normalizeFa('سینمایی'))
    || kind.includes('film')
    || kind.includes('movie');
  const hasSeries = haystack.includes(normalizeFa('سریال'))
    || haystack.includes(normalizeFa('series'))
    || haystack.includes(normalizeFa('show'))
    || kind.includes('series')
    || kind.includes('show')
    || kind.includes('miniseries');
  if (hasMovie && hasSeries) return ['movies', 'series'];
  if (hasMovie) return ['movies'];
  if (hasSeries) return ['series'];
  return ['movies', 'series'];
}
