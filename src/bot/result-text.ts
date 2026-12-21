import { normalizeFa } from '../search/persian-text';
import { isPromoTelegramLink } from '../search/trending';

export interface ResolutionWorkInfo {
  id?: number | string | null;
  title_fa?: string | null;
  title_en?: string | null;
  year?: number | null;
  kind?: string | null;
}

export interface ResolutionAlternativeInfo {
  title_fa?: string | null;
  title_en?: string | null;
  year?: number | null;
  kind?: string | null;
}

export interface CrawlResolutionSummary {
  resolutionStatus?: 'resolved' | 'ambiguous' | 'unresolved';
  resolvedWork?: ResolutionWorkInfo | null;
  ambiguousOptions?: ResolutionAlternativeInfo[];
  matchedAlias?: string | null;
}

const PERSIAN_DIGITS: Record<string, string> = {
  '0': '۰', '1': '۱', '2': '۲', '3': '۳', '4': '۴',
  '5': '۵', '6': '۶', '7': '۷', '8': '۸', '9': '۹'
};

export function toPersianDigits(value: unknown): string {
  return String(value ?? '').replace(/[0-9]/g, (digit) => PERSIAN_DIGITS[digit] || digit);
}

export function resolvedWorkTitle(resolution?: CrawlResolutionSummary | null): string | null {
  const work = resolution?.resolvedWork;
  if (!work) return null;
  const title = String(work.title_fa || work.title_en || '').trim();
  return title || null;
}

export function formatResolvedTitleNotification(
  keyword: string,
  resolution?: CrawlResolutionSummary | null
): string | null {
  const work = resolution?.resolvedWork;
  const title = resolvedWorkTitle(resolution);
  if (!work || !title) return null;

  const latinInput = /[A-Za-z]/.test(keyword);
  const differsFromInput = normalizeFa(title) !== normalizeFa(keyword);
  if (!latinInput && !differsFromInput) return null;

  const year = work.year !== null && work.year !== undefined && String(work.year).trim()
    ? ` (${toPersianDigits(work.year)})`
    : '';
  return `عنوان شناسایی شد: ${title}${year}`;
}

export function formatNoVerifiedMatchesMessage(
  resolution?: CrawlResolutionSummary | null
): string {
  const title = resolvedWorkTitle(resolution);
  if (title) {
    return `عنوان «${title}» شناسایی شد اما پستی با این عنوان پیدا نشد.`;
  }
  return 'عنوان شناسایی شد اما پستی با این عنوان پیدا نشد.';
}

export function formatAmbiguousOptions(options?: ResolutionAlternativeInfo[] | null): string {
  const items = (options || []).slice(0, 5);
  const lines = ['چند عنوان با این عبارت پیدا شد. لطفاً یکی را انتخاب کن:'];
  items.forEach((option, index) => {
    const title = String(option.title_fa || option.title_en || 'بدون عنوان').trim();
    const year = option.year !== null && option.year !== undefined && String(option.year).trim()
      ? ` (${toPersianDigits(option.year)})`
      : '';
    const kind = option.kind ? ` — ${option.kind}` : '';
    lines.push(`${toPersianDigits(index + 1)}. ${title}${year}${kind}`);
  });
  return lines.join('\n');
}

export function formatCrawlResultSummary(params: {
  keyword: string;
  chatsProcessed: number;
  messagesStored: number;
  displayLinksCount: number;
  resolution?: CrawlResolutionSummary | null;
  incrementalCacheUsed?: boolean;
  cachedMatches?: number;
  refreshedMatches?: number;
}): string {
  const lines = [
    'نتیجه آماده شد ✅',
    `عبارت: «${params.keyword}»`
  ];
  const resolvedLine = formatResolvedTitleNotification(params.keyword, params.resolution);
  if (resolvedLine) lines.push(resolvedLine);
  lines.push(
    `کانال‌های بررسی‌شده: ${params.chatsProcessed}`,
    `پیام‌های مرتبط: ${params.messagesStored}`,
    `لینک‌های قابل نمایش: ${params.displayLinksCount}`
  );
  if (params.incrementalCacheUsed === true) {
    lines.push(
      `نتایج از کش ذخیره‌شده: ${toPersianDigits(params.cachedMatches ?? 0)} پیام؛ پیام‌های جدید بازبینی‌شده: ${toPersianDigits(params.refreshedMatches ?? 0)}`
    );
  } else if (params.incrementalCacheUsed === false) {
    lines.push('منبع نتایج: جستجوی جدید');
  }
  return lines.join('\n');
}


const KIND_LABELS_FA: Record<string, string> = {
  film: 'فیلم',
  movie: 'فیلم',
  series: 'سریال',
  animation: 'انیمیشن',
  anime: 'انیمه',
  cartoon: 'کارتون',
  show: 'برنامه'
};

export interface TrendingReplyRow {
  titleFa?: string | null;
  titleEn?: string | null;
  year?: number | null;
  kind?: string | null;
  channelCount?: number | null;
  sampleLinks?: string[] | null;
  ambiguousTitle?: boolean | null;
  ambiguous_title?: boolean | null;
}

function trendingKindLabel(kind: unknown): string | null {
  const raw = String(kind ?? '').trim();
  if (!raw) return null;
  const key = raw.toLowerCase();
  return KIND_LABELS_FA[key] || raw;
}

export function formatTrendingReply(rows?: TrendingReplyRow[] | null): string {
  const list = (rows || []).slice(0, 10);
  if (!list.length) {
    return 'در پیام های اخیر استخر کانال ها عنوان قابل تشخیصی پیدا نشد.';
  }
  const lines: string[] = ['ترند کانال ها بر اساس پیام های اخیر:'];
  list.forEach((row, index) => {
    const title = String(row.titleFa || row.titleEn || '').trim();
    if (!title) return;
    const meta: string[] = [];
    const ambiguousTitle = row.ambiguousTitle === true || row.ambiguous_title === true;
    if (ambiguousTitle) {
      meta.push('چند اثر همنام');
    } else {
      if (row.year !== null && row.year !== undefined && String(row.year).trim()) {
        meta.push(toPersianDigits(row.year));
      }
      const kind = trendingKindLabel(row.kind);
      if (kind) meta.push(kind);
    }
    const metaText = meta.length ? ` (${meta.join('، ')})` : '';
    lines.push(
      `رتبه ${toPersianDigits(index + 1)}. ${title}${metaText} — ${toPersianDigits(Number(row.channelCount || 0))} کانال`
    );
    const links = (row.sampleLinks || [])
      .map((link) => String(link || '').trim())
      .filter((link) => link && !isPromoTelegramLink(link))
      .slice(0, 2);
    for (const link of links) lines.push(`لینک: ${link}`);
  });
  return lines.join('\n');
}
