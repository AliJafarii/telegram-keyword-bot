import puppeteer, {Browser} from 'puppeteer-core';
import {Api, TelegramClient} from 'telegram';
import {LoggerService} from '../common/logger.service';

export interface ParsedShotLink {
  link: string;
  kind: 'public' | 'private';
  username?: string;
  internalId?: string;
  messageId: number;
}

const CHROME_PATH = process.env.CHROME_PATH || '/usr/bin/google-chrome';

export function normalizeTgLink(input: string): string {
  let value = String(input || '').trim();
  value = value.replace(/[)\],.;!?،؛]+$/g, '');
  value = value.replace(/^http:\/\//i, 'https://');
  if (/^(?:t|telegram)\.me\//i.test(value)) value = `https://${value}`;
  value = value.replace(/^https?:\/\/(?:www\.)?(?:telegram\.me|t\.me)\//i, 'https://t.me/');
  return value;
}

export function parseShotLink(input: string): ParsedShotLink | null {
  const value = normalizeTgLink(input);
  const priv = value.match(/^https:\/\/t\.me\/c\/(\d+)\/(\d+)(?:[/?#].*)?$/i);
  if (priv) {
    const messageId = Number.parseInt(priv[2], 10);
    if (!Number.isFinite(messageId)) return null;
    return {
      link: `https://t.me/c/${priv[1]}/${messageId}`,
      kind: 'private',
      internalId: priv[1],
      messageId
    };
  }
  const pub = value.match(/^https:\/\/t\.me\/(?:s\/)?([A-Za-z0-9_]+)\/(\d+)(?:[/?#].*)?$/i);
  if (pub && pub[1].toLowerCase() !== 'c') {
    const messageId = Number.parseInt(pub[2], 10);
    if (!Number.isFinite(messageId)) return null;
    return {link: `https://t.me/${pub[1]}/${messageId}`, kind: 'public', username: pub[1], messageId};
  }
  return null;
}

export function extractShotLinks(text: string): ParsedShotLink[] {
  const out: ParsedShotLink[] = [];
  const seen = new Set<string>();
  const re = /(?:https?:\/\/)?(?:www\.)?(?:t|telegram)\.me\/(?:s\/)?[A-Za-z0-9_+\-/]+/gi;
  for (const raw of String(text || '').match(re) || []) {
    const parsed = parseShotLink(raw);
    if (!parsed || seen.has(parsed.link)) continue;
    seen.add(parsed.link);
    out.push(parsed);
  }
  return out;
}

function escapeHtml(value: string): string {
  return String(value || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function formatDateTime(date: Date): string {
  try {
    return new Intl.DateTimeFormat('fa-IR', {
      timeZone: 'Asia/Tehran',
      year: 'numeric',
      month: 'long',
      day: 'numeric',
      hour: '2-digit',
      minute: '2-digit'
    }).format(date);
  } catch {
    return date.toISOString();
  }
}

function hueFromString(value: string): number {
  let hash = 0;
  for (let i = 0; i < value.length; i += 1) hash = (hash * 31 + value.charCodeAt(i)) % 360;
  return hash;
}

export class ShotService {
  private browser?: Browser;

  constructor(
    private readonly logger: LoggerService,
    private readonly getClient: () => Promise<TelegramClient>
  ) {}

  async close(): Promise<void> {
    if (this.browser) {
      await this.browser.close().catch(() => undefined);
      this.browser = undefined;
    }
  }

  private async ensureBrowser(): Promise<Browser> {
    if (this.browser && this.browser.connected) return this.browser;
    this.browser = await puppeteer.launch({
      executablePath: CHROME_PATH,
      headless: true,
      args: [
        '--no-sandbox',
        '--disable-setuid-sandbox',
        '--disable-dev-shm-usage',
        '--disable-gpu',
        '--hide-scrollbars',
        '--font-render-hinting=none',
        '--force-color-profile=srgb'
      ],
      defaultViewport: {width: 760, height: 900, deviceScaleFactor: 2}
    });
    return this.browser;
  }

  async render(parsed: ParsedShotLink): Promise<Buffer> {
    const client = await this.getClient();
    const peer =
      parsed.kind === 'private'
        ? await client.getEntity(`-100${parsed.internalId}` as any)
        : await client.getEntity(parsed.username as string);

    const messages = await client.getMessages(peer, {ids: [parsed.messageId]});
    const message = messages?.[0];
    if (!message || (message as any).className === 'MessageEmpty') {
      throw new Error('پیام پیدا نشد یا حذف شده است.');
    }

    const chat: any = peer;
    const title = chat.title || chat.firstName || chat.username || 'Telegram';
    const username = chat.username ? `@${chat.username}` : '';
    const members = Number(chat.participantsCount || 0);
    const text = String((message as any).message || '').trim();
    const date = new Date(Number((message as any).date || 0) * 1000);
    const views = (message as any).views ? Number((message as any).views) : undefined;
    const sender = (message as any).sender;
    const senderName =
      sender && (sender.firstName || sender.lastName)
        ? [sender.firstName, sender.lastName].filter(Boolean).join(' ')
        : '';

    let imageData = '';
    try {
      const media: any = (message as any).media;
      if (media && media.className === 'MessageMediaPhoto') {
        const buffer = (await client.downloadMedia(message as any, {} as any)) as Buffer | undefined;
        if (buffer && Buffer.isBuffer(buffer)) {
          imageData = `data:image/jpeg;base64,${buffer.toString('base64')}`;
        }
      }
    } catch (err) {
      this.logger.warn('Shot media download failed', {
        link: parsed.link,
        error: err instanceof Error ? err.message : String(err)
      });
    }

    const replyMarkup = (message as any).replyTo
      ? '<div class="reply">در پاسخ به پیام قبلی</div>'
      : '';
    const forward = (message as any).fwdFrom ? '<div class="forward">بازارسال شده</div>' : '';
    const textHtml = text ? `<div class="text">${escapeHtml(text).replace(/\n/g, '<br/>')}</div>` : '';
    const mediaHtml = imageData
      ? `<div class="media"><img src="${imageData}" alt="media"/></div>`
      : (message as any).media
        ? '<div class="placeholder">📎 پیوست</div>'
        : '';
    const senderHtml = senderName ? `<div class="sender">${escapeHtml(senderName)}</div>` : '';
    const metaParts = [formatDateTime(date)];
    if (views !== undefined) metaParts.push(`${views.toLocaleString('fa-IR')} بازدید`);
    const metaHtml = `<div class="meta">${metaParts.map(escapeHtml).join(' · ')}</div>`;

    const html = `<!doctype html>
<html lang="fa" dir="rtl"><head><meta charset="utf-8"/>
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{background:#0e1621;font-family:Vazirmatn,"Segoe UI","Noto Naskh Arabic","Noto Sans Arabic",Tahoma,sans-serif;padding:18px}
  #shot{width:724px;background:#17212b;border-radius:16px;overflow:hidden;box-shadow:0 8px 28px rgba(0,0,0,.45)}
  .head{display:flex;align-items:center;gap:12px;padding:14px 18px;background:#1c2733;border-bottom:1px solid #101a23}
  .avatar{width:44px;height:44px;border-radius:50%;display:flex;align-items:center;justify-content:center;color:#fff;font-size:20px;font-weight:700}
  .titles{display:flex;flex-direction:column;gap:2px}
  .title{color:#f5f7fa;font-size:17px;font-weight:700}
  .sub{color:#7d8b99;font-size:12.5px}
  .body{padding:20px 18px 22px}
  .bubble{background:#182533;border-radius:14px;padding:14px 16px;max-width:640px;margin-inline-start:auto}
  .sender{color:#5eb5f7;font-size:13.5px;font-weight:600;margin-bottom:6px}
  .forward{color:#7d8b99;font-size:12px;margin-bottom:6px}
  .reply{border-inline-start:3px solid #5eb5f7;padding-inline-start:8px;color:#9fb0bf;font-size:12.5px;margin-bottom:8px}
  .text{color:#e9eef3;font-size:15.5px;line-height:1.85;white-space:pre-wrap;word-break:break-word}
  .media{margin:8px 0 6px}
  .media img{max-width:100%;border-radius:10px;display:block}
  .placeholder{color:#9fb0bf;font-size:13px;margin:8px 0 4px}
  .meta{color:#7d8b99;font-size:12px;margin-top:10px;text-align:left;direction:ltr}
</style></head>
<body><div id="shot">
  <div class="head">
    <div class="avatar" style="background:hsl(${hueFromString(title)},55%,45%)">${escapeHtml(String(Array.from(String(title))[0] || 'T'))}</div>
    <div class="titles">
      <div class="title">${escapeHtml(title)}</div>
      <div class="sub">${escapeHtml(
        [username, members ? `${members.toLocaleString('fa-IR')} عضو` : ''].filter(Boolean).join(' · ') ||
          'Telegram'
      )}</div>
    </div>
  </div>
  <div class="body"><div class="bubble">
    ${forward}${replyMarkup}${senderHtml}${textHtml}${mediaHtml}${metaHtml}
  </div></div>
</div></body></html>`;

    const browser = await this.ensureBrowser();
    let lastError: unknown;
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const page = await browser.newPage();
      try {
        await page.goto('about:blank', {waitUntil: 'domcontentloaded'});
        await page.setContent(html, {waitUntil: 'load'});
        const element = await page.$('#shot');
        if (!element) throw new Error('قالب تصویر ساخته نشد.');
        const png = await element.screenshot({type: 'png'});
        return Buffer.from(png as Uint8Array);
      } catch (err) {
        lastError = err;
        this.logger.warn('Shot page render retry', {
          link: parsed.link,
          attempt: attempt + 1,
          error: err instanceof Error ? err.message : String(err)
        });
      } finally {
        await page.close().catch(() => undefined);
      }
    }
    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }
}
