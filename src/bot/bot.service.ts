import '../imports/excel-utf8';
import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Markup, Telegraf } from 'telegraf';
import { SocksProxyAgent } from 'socks-proxy-agent';
import { ConfigService } from '@nestjs/config';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { execFile, ExecException } from 'child_process';
import { mkdir, mkdtemp, readFile, rename, rm, writeFile } from 'fs/promises';
import { ImportQueue, QueueItem } from '../imports/import-queue';
import { ImportRunner } from '../imports/import-runner';
import { createImportClient, processQueuedLink } from '../tools/import-telegram-links';
import { basename, extname, join, resolve } from 'path';
import { tmpdir } from 'os';
import { promisify } from 'util';
import ExcelJS from 'exceljs';
import {extractShotLinks, parseShotLink, ShotService} from '../shot/shot.service';
import {KeywordCrawlerService} from '../crawl/keyword-crawler.service';
import {exportCrawlExcel} from '../crawl/crawl-export';
import { TelegramClient } from 'telegram';
import { StringSession } from 'telegram/sessions';
import { LoggerService } from '../common/logger.service';
import { KeywordCrawlResultDto, SearchService } from '../search/search.service';
import { TrendingService } from '../search/trending.service';
import { resolveOwnerTelegramId, isOwnerPrivateCommandContext, isOwnerPrivateCallbackContext } from './owner';
import { UserEntity } from '../entities/user.entity';
import { SearchEntity } from '../entities/search.entity';
import { RedisStoreService } from '../storage/redis-store.service';
import {
  formatAmbiguousOptions,
  formatCrawlResultSummary,
  formatNoVerifiedMatchesMessage,
  formatTrendingReply
} from './result-text';

const execFileAsync = promisify(execFile);

type ResultSource = 'web' | 'telegram' | 'links';

interface InMemorySearchResult {
  links: string[];
  createdAt: number;
}

interface ParsedMessageLink {
  link: string;
  channelId: string;
  uid: number;
}

interface GroupedChannelLinks {
  channelId: string;
  links: string[];
}

interface SearchMessageGroup {
  uid: string;
  title: string;
  inviteLink: string;
  messageLinks: string[];
}

interface CrawlRunResult {
  searchRef: string;
  crawl: KeywordCrawlResultDto;
  resultLinks: string[];
  displayLinks: ParsedMessageLink[];
}

interface ExportLinkRow {
  keyword?: string;
  type: string;
  channel: string;
  uid: string;
  link: string;
}

interface ExportGroupRow {
  keyword?: string;
  type: string;
  uid: string;
  title: string;
  inviteLink: string;
  messageLinks: string[];
}

interface KeywordSheetBatch {
  inputSheetName: string;
  keywords: string[];
}

interface LinkImportResult {
  link?: string;
  type?: string;
  status?: string;
  chatId?: number;
  chatKey?: string;
  title?: string;
  username?: string;
  inviteLink?: string;
  extractedLinks?: string[];
  error?: string;
}

interface LinkImportPayload {
  generatedAt?: string;
  dryRun?: boolean;
  inputLinks?: number;
  processedInputLinks?: number;
  results?: LinkImportResult[];
  complete?: boolean;
  stopReason?: string;
  elapsedMs?: number;
}

type ChatInputMode = 'keyword' | 'excel' | 'links' | 'shot' | 'crawl' | 'crawlfile';

interface LinkImportExecError extends ExecException {
  stdout?: string;
  stderr?: string;
}

@Injectable()
export class BotService implements OnModuleInit, OnModuleDestroy {
  private readonly bot: Telegraf;
  private readonly importRoot = resolve(process.env.IMPORT_DATA_DIR || 'data/imports');
  private readonly importQueue = new ImportQueue(join(this.importRoot, 'queue.sqlite'), undefined, 4);
  private importRunner?: ImportRunner;
  private importClient?: Awaited<ReturnType<typeof createImportClient>>;
  private readonly maxMessageLen = 4000;
  private readonly runningChats = new Set<number>();
  private readonly inMemoryResults = new Map<string, InMemorySearchResult>();
  private readonly inMemoryTtlMs = 12 * 60 * 60 * 1000;
  private readonly pendingInputMode = new Map<number, ChatInputMode>();
  private readonly linkImportTextBuffers = new Map<number, string[]>();
  private readonly menuSearchOneKeyword = 'جستجوی یک کلمه';
  private readonly menuImportExcel = 'ارسال فایل اکسل';
  private readonly menuImportLinks = 'اضافه کردن لینک‌ها';
  private readonly menuMessageShot = 'اسکرین شات پیام';
  private readonly menuCrawlKeyword = 'کرال کلیدواژه';
  private readonly menuCrawlFile = 'کرال از فایل اکسل';
  private readonly menuTrend = 'ترند کانال ها';
  private botLaunchLoop?: Promise<void>;
  private botLaunchAttempts = 0;
  private botShutdownRequested = false;
  private readonly mainMenuKeyboard = Markup.keyboard(
    [[this.menuSearchOneKeyword], [this.menuCrawlKeyword], [this.menuCrawlFile], [this.menuTrend], [this.menuImportExcel], [this.menuImportLinks], [this.menuMessageShot]]
  ).resize();
  private readonly shotService: ShotService;
  private readonly crawler: KeywordCrawlerService;
  private shotClient?: TelegramClient;

  constructor(
    private readonly config: ConfigService,
    private readonly logger: LoggerService,
    private readonly searchService: SearchService,
    private readonly trendingService: TrendingService,
    private readonly redisStore: RedisStoreService,
    @InjectRepository(UserEntity) private readonly userRepo: Repository<UserEntity>,
    @InjectRepository(SearchEntity) private readonly searchRepo: Repository<SearchEntity>
  ) {
    const token = this.config.get<string>('botToken') || '';
    const proxyUrl = process.env.SOCKS_PROXY;
    const agent = proxyUrl ? new SocksProxyAgent(proxyUrl) : undefined;
    const handlerTimeout = Math.max(
      90000,
      Number(this.config.get<number>('botHandlerTimeoutMs') || 3600000)
    );
    this.bot = new Telegraf(token, {
      handlerTimeout,
      ...(agent ? { telegram: { agent } } : {})
    });
    this.shotService = new ShotService(this.logger, () => this.ensureShotClient());
    this.crawler = new KeywordCrawlerService(this.logger, (key: string) => this.config.get(key));
  }

  async onModuleInit() {
    this.logger.log('Bot initializing...');
    this.logger.log('Bot runtime profile', {
      envFile: process.env.ENV_FILE || '.env.production',
      proxyEnabled: Boolean(process.env.SOCKS_PROXY),
      handlerTimeoutMs: this.config.get<number>('botHandlerTimeoutMs')
    });
    this.registerHandlers();
    try {
      const me = await this.bot.telegram.getMe();
      this.logger.log(`Bot identity: @${me.username || 'unknown'}`);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.error('Bot getMe failed', message);
      throw err;
    }

    try {
      await this.bot.telegram.deleteWebhook();
      this.logger.log('Bot webhook cleared');
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.error('Bot deleteWebhook failed', message);
    }

    try {
      await this.bot.telegram.setMyCommands([
        { command: 'start', description: 'نمایش منوی اصلی' },
        { command: 'trend', description: 'نمایش ترند کانال ها' },
        { command: 'candidates', description: 'بررسی کاندیداهای دعوت' }
      ]);
      this.logger.log('Bot commands updated');
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Bot setMyCommands failed', { error: message });
    }

    this.bot.catch((err, ctx) => {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.error('Bot error', message);
      this.logger.warn('Bot error context', {
        updateType: ctx.updateType,
        chatId: ctx.chat?.id,
        fromId: ctx.from?.id
      });
    });

    this.importRunner = new ImportRunner(this.importQueue, this.importRoot, {
      process: item => this.processImportItem(item),
      fileLink: async id => String(await this.bot.telegram.getFileLink(id)),
      convert: async (source, destination) => {
        const data = await this.convertLegacyExcelToXlsx(await readFile(source), 'input.xls');
        await writeFile(destination + '.part', data, {mode: 0o600});
        await rename(destination + '.part', destination);
      },
      message: (chat, text) => this.bot.telegram.sendMessage(chat, text),
      document: (chat, filename) => this.bot.telegram.sendDocument(chat, {source: filename}),
      log: text => this.logger.log(text)
    }, 4);
    this.importRunner.start();
    this.ensureBotLaunchLoop();
  }

  async onModuleDestroy() {
    this.botShutdownRequested = true;
    this.importRunner?.stop();
    await this.shotService?.close().catch(() => undefined);
    await this.crawler?.close().catch(() => undefined);
    await this.shotClient?.disconnect().catch(() => undefined);
    await this.importClient?.disconnect().catch(() => undefined);
    try {
      this.bot.stop('shutdown');
      this.logger.log('Bot stopped');
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Bot stop failed', { error: message });
    }
  }

  private registerHandlers() {
    this.bot.start(async (ctx) => {
      const tgId = String(ctx.from?.id || '');
      const username = ctx.from?.username || undefined;
      const existing = await this.userRepo.findOne({ where: { telegram_id: tgId } });
      if (!existing) {
        await this.userRepo.save({ telegram_id: tgId, username });
      }
      if (ctx.chat?.id) {
        this.pendingInputMode.delete(ctx.chat.id);
        this.linkImportTextBuffers.delete(ctx.chat.id);
      }
      return ctx.reply(
        'سلام 👋 یکی از گزینه‌های منو را انتخاب کن.',
        this.mainMenuKeyboard
      );
    });

    this.bot.command('imports', async ctx => {
      const rows = this.importQueue.db.prepare('SELECT id,state,total,completed FROM jobs WHERE chat=? ORDER BY created DESC LIMIT 10').all(ctx.chat.id);
      return ctx.reply(rows.length ? rows.map((row: any) => `شناسه: ${row.id}\nوضعیت: ${row.state} — ${row.completed}/${row.total}`).join('\n\n') : 'صفی برای این گفتگو ثبت نشده است.');
    });
    this.bot.command('trend', async ctx => this.handleTrendCommand(ctx as any));
    this.bot.command('candidates', async ctx => this.handleCandidatesCommand(ctx as any));
    this.bot.on('text', async (ctx) => {
      const text = ((ctx.message as any)?.text || '').trim();
      if (!text || text.startsWith('/')) return;

      const chatId = ctx.chat?.id as number | undefined;
      if (!chatId) return;

      if (text === this.menuSearchOneKeyword) {
        this.pendingInputMode.set(chatId, 'keyword');
        this.linkImportTextBuffers.delete(chatId);
        return ctx.reply('لطفاً یک کلمه یا عبارت بفرست تا سریع جستجو کنم.', this.mainMenuKeyboard);
      }

      if (text === this.menuImportExcel) {
        this.pendingInputMode.set(chatId, 'excel');
        this.linkImportTextBuffers.delete(chatId);
        return ctx.reply('لطفاً فایل اکسل را بفرست؛ هر ردیف باید یک کلمه داشته باشد.', this.mainMenuKeyboard);
      }

      if (text === this.menuCrawlKeyword) {
        this.pendingInputMode.set(chatId, 'crawl');
        this.linkImportTextBuffers.delete(chatId);
        return ctx.reply(
          'یک کلیدواژه بفرست تا جست وجوی سراسری را اجرا کنم و لایه به لایه کانال ها و گروه ها را دنبال کنم. نتیجه با لینک پیام ها برمی گردد.',
          this.mainMenuKeyboard
        );
      }

      if (text === this.menuCrawlFile) {
        this.pendingInputMode.set(chatId, 'crawlfile');
        return ctx.reply(
          'فایل اکسل کلیدواژه ها را بفرست. ستون «کلیدواژه» خوانده می شود و برای هر کلیدواژه کرال لایه ای اجرا می شود؛ خروجی یک فایل اکسل دسته بندی شده است.',
          this.mainMenuKeyboard
        );
      }

      if (text === this.menuTrend) {
        this.pendingInputMode.delete(chatId);
        return this.handleTrendCommand(ctx as any);
      }

      if (text === this.menuMessageShot) {
        this.pendingInputMode.set(chatId, 'shot');
        this.linkImportTextBuffers.delete(chatId);
        return ctx.reply(
          'لینک یک پیام تلگرام را بفرست تا تصویر کامل آن را برگردانم. برای چند پیام، فایل اکسل با ستون لینک‌ها بفرست.',
          this.mainMenuKeyboard
        );
      }

      if (text === this.menuImportLinks) {
        this.pendingInputMode.set(chatId, 'links');
        this.linkImportTextBuffers.set(chatId, []);
        return ctx.reply(
          'لطفاً فایل اکسل لینک‌ها را بفرست، یا لینک‌ها را در چند پیام پشت‌سرهم بفرست و آخرش بنویس «تمام» یا «پردازش».',
          this.mainMenuKeyboard
        );
      }

      const mode = this.pendingInputMode.get(chatId);
      if (mode === 'excel') {
        return ctx.reply('حالت اکسل فعال است؛ لطفاً فایل با پسوند xlsx یا xls بفرست.', this.mainMenuKeyboard);
      }
      if (mode === 'links') {
        return this.handleLinkImportText(ctx as any, text);
      }
      if (mode === 'shot') {
        return this.handleShotText(ctx as any, text);
      }
      if (mode === 'crawl') {
        return this.handleKeywordCrawl(ctx as any, text);
      }
      if (mode === 'keyword') {
        this.pendingInputMode.delete(chatId);
      } else {
        return ctx.reply(
          'لطفاً اول از منو مشخص کن می‌خواهی جستجوی تکی انجام بدی یا فایل اکسل بفرستی.',
          this.mainMenuKeyboard
        );
      }

      return this.handleKeywordSearch(ctx as any, text, false);
    });

    this.bot.on('document', async (ctx) => {
      const chatId = ctx.chat?.id as number | undefined;
      if (chatId && this.pendingInputMode.get(chatId) === 'crawlfile') {
        return this.handleCrawlKeywordFile(ctx as any);
      }
      if (chatId && this.pendingInputMode.get(chatId) === 'links') {
        return this.handleLinkImportFile(ctx as any);
      }
      if (chatId && this.pendingInputMode.get(chatId) === 'shot') {
        return this.handleShotFile(ctx as any);
      }
      return this.handleKeywordFile(ctx as any);
    });

    this.bot.on('callback_query', async (ctx) => {
      const data = (ctx.callbackQuery as any).data as string;
      if (data?.startsWith('cand:')) return this.handleCandidateCallback(ctx as any);
      if (!data?.startsWith('pg:')) return ctx.answerCbQuery();
      await ctx.answerCbQuery();
      const [, searchId, source, pageStr] = data.split(':');
      const pageIdx = Number.parseInt(pageStr, 10);
      const chatId = ctx.callbackQuery.message?.chat.id as number;
      const msgId = ctx.callbackQuery.message?.message_id as number;
      if (!['web', 'telegram', 'links'].includes(source)) return;
      await this.sendPage(
        searchId,
        source as ResultSource,
        Number.isNaN(pageIdx) ? 0 : pageIdx,
        chatId,
        msgId
      );
    });
  }

  private ensureBotLaunchLoop() {
    if (this.botLaunchLoop) return;
    this.botLaunchLoop = this.runBotLaunchLoop()
      .catch((err) => {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.error('Bot launch loop crashed', message);
      })
      .finally(() => {
        this.botLaunchLoop = undefined;
      });
  }

  private async runBotLaunchLoop() {
    while (!this.botShutdownRequested) {
      const attempt = this.botLaunchAttempts + 1;
      const dropPendingUpdates = this.botLaunchAttempts === 0;
      this.logger.log('Bot launch requested', { attempt, dropPendingUpdates });

      try {
        await this.bot.launch({ dropPendingUpdates });
        this.logger.log('Bot launched');
        this.botLaunchAttempts = 0;
        return;
      } catch (err) {
        if (this.botShutdownRequested) return;

        const message = err instanceof Error ? err.message : String(err);
        const retryMs = this.getBotLaunchRetryDelayMs(message, this.botLaunchAttempts);
        this.botLaunchAttempts += 1;

        this.logger.error('Bot launch failed', message);
        this.logger.warn('Bot relaunch scheduled', {
          attempt: this.botLaunchAttempts + 1,
          retryMs
        });

        await new Promise((resolve) => setTimeout(resolve, retryMs));
      }
    }
  }

  private getBotLaunchRetryDelayMs(message: string, attempts: number) {
    if (/terminated by other getUpdates request/i.test(message) || /409:\s*Conflict/i.test(message)) {
      return 15000;
    }
    return Math.min(60000, 5000 * (attempts + 1));
  }

  private parseKeywordAndIterations(rawInput: string, fromCommand: boolean): { keyword: string; iterations?: number } {
    let input = rawInput.trim();
    if (fromCommand) {
      input = input.replace(/^\/[a-z0-9_]+(?:@[a-z0-9_]+)?\s*/i, '').trim();
    }
    if (!input) return { keyword: '' };

    let keyword = input;
    let iterations: number | undefined;

    const flagMatch = input.match(/\s--?(?:iter|iterations?)(?:=|\s+)(\d+)\s*$/i);
    if (flagMatch && flagMatch.index !== undefined) {
      keyword = input.slice(0, flagMatch.index).trim();
      iterations = Number.parseInt(flagMatch[1], 10);
    } else if (fromCommand) {
      const parts = input.split(/\s+/).filter(Boolean);
      const last = parts[parts.length - 1];
      if (parts.length > 1 && /^\d+$/.test(last)) {
        iterations = Number.parseInt(last, 10);
        keyword = parts.slice(0, -1).join(' ');
      }
    }

    if (iterations !== undefined && Number.isNaN(iterations)) {
      iterations = undefined;
    }
    return { keyword: keyword.trim(), iterations };
  }

  private parseJsonStringArray(raw?: string | null): string[] {
    if (!raw) return [];
    try {
      const parsed = JSON.parse(raw);
      if (!Array.isArray(parsed)) return [];
      return parsed
        .filter((item): item is string => typeof item === 'string')
        .map((item) => item.trim())
        .filter(Boolean);
    } catch {
      return [];
    }
  }

  private setInMemoryLinks(searchRef: string, links: string[]) {
    const now = Date.now();
    this.inMemoryResults.set(searchRef, { links, createdAt: now });
    for (const [key, entry] of this.inMemoryResults) {
      if (now - entry.createdAt > this.inMemoryTtlMs) {
        this.inMemoryResults.delete(key);
      }
    }
  }

  private getInMemoryLinks(searchRef: string): string[] {
    const entry = this.inMemoryResults.get(searchRef);
    if (!entry) return [];
    if (Date.now() - entry.createdAt > this.inMemoryTtlMs) {
      this.inMemoryResults.delete(searchRef);
      return [];
    }
    return entry.links;
  }

  private toNumericSearchId(searchRef: string): number | null {
    if (!/^\d+$/.test(searchRef)) return null;
    const id = Number.parseInt(searchRef, 10);
    return Number.isNaN(id) ? null : id;
  }

  private getCellText(cell: ExcelJS.Cell): string {
    const value = cell.value;
    if (value === null || value === undefined) return '';
    if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
      return String(value).trim();
    }
    if (value instanceof Date) return value.toISOString();
    if (typeof value === 'object') {
      const textValue = (value as { text?: unknown }).text;
      if (typeof textValue === 'string') return textValue.trim();

      const resultValue = (value as { result?: unknown }).result;
      if (
        typeof resultValue === 'string' ||
        typeof resultValue === 'number' ||
        typeof resultValue === 'boolean'
      ) {
        return String(resultValue).trim();
      }

      const richText = (value as { richText?: Array<{ text?: string }> }).richText;
      if (Array.isArray(richText)) {
        return richText.map((part) => part.text || '').join('').trim();
      }
    }
    return cell.text.trim();
  }

  private parseKeywordRowsFromWorksheet(sheet: ExcelJS.Worksheet): string[] {
    const out: string[] = [];
    sheet.eachRow({ includeEmpty: false }, (row) => {
      row.eachCell({ includeEmpty: false }, (cell) => {
        const keyword = this.getCellText(cell);
        if (this.isKeywordCellValue(keyword)) out.push(keyword);
      });
    });
    return out;
  }

  private isKeywordCellValue(value: string): boolean {
    const normalized = value.trim().replace(/\s+/g, ' ');
    if (!normalized) return false;

    const header = normalized.toLowerCase();
    const headerValues = new Set([
      'keyword',
      'keywords',
      'final keyword',
      'final keywords',
      'کلمه',
      'کلمات',
      'کلیدواژه',
      'کلید واژه',
      'عبارت',
      'عبارات'
    ]);
    return !headerValues.has(header);
  }

  private extractKeywordBatchesFromWorkbook(workbook: ExcelJS.Workbook): KeywordSheetBatch[] {
    const out: KeywordSheetBatch[] = [];
    for (const sheet of workbook.worksheets || []) {
      const sheetKeywords = this.parseKeywordRowsFromWorksheet(sheet);
      if (!sheetKeywords.length) continue;
      const dedupe = new Set<string>();
      for (const keyword of sheetKeywords) dedupe.add(keyword);
      const keywords = Array.from(dedupe);
      if (!keywords.length) continue;
      out.push({
        inputSheetName: sheet.name,
        keywords
      });
    }
    return out;
  }

  private tempExcelFileName(fileName: string): string {
    const ext = extname(fileName).toLowerCase() === '.xls' ? '.xls' : '.xlsx';
    const base = basename(fileName, extname(fileName))
      .replace(/[^A-Za-z0-9._-]+/g, '_')
      .replace(/^_+|_+$/g, '')
      .slice(0, 64);
    return `${base || 'input'}${ext}`;
  }

  private async convertLegacyExcelToXlsx(content: Buffer, fileName: string): Promise<Buffer> {
    const tmpDir = await mkdtemp(join(tmpdir(), 'telegram-keyword-bot-excel-'));
    const inputName = this.tempExcelFileName(fileName);
    const inputPath = join(tmpDir, inputName);
    const outputPath = join(tmpDir, `${basename(inputName, extname(inputName))}.xlsx`);

    try {
      await writeFile(inputPath, content);
      await execFileAsync(
        'libreoffice',
        ['--headless', '--convert-to', 'xlsx', '--outdir', tmpDir, inputPath],
        { timeout: 30000, maxBuffer: 1024 * 1024 }
      );
      return await readFile(outputPath);
    } catch (err) {
      const errWithStderr = err as Error & { code?: string; stderr?: string };
      if (errWithStderr.code === 'ENOENT') {
        throw new Error('LibreOffice is required to read legacy .xls files but was not found on this server.');
      }
      const stderr = errWithStderr.stderr?.trim();
      throw new Error(`Failed to convert .xls file to .xlsx${stderr ? `: ${stderr}` : ''}`);
    } finally {
      await rm(tmpDir, { recursive: true, force: true }).catch(() => undefined);
    }
  }

  private async loadExcelWorkbook(content: Buffer, fileName: string): Promise<ExcelJS.Workbook> {
    const workbook = new ExcelJS.Workbook();
    const workbookContent = fileName.endsWith('.xls')
      ? await this.convertLegacyExcelToXlsx(content, fileName)
      : content;
    await workbook.xlsx.load(workbookContent as unknown as Parameters<ExcelJS.Xlsx['load']>[0]);
    return workbook;
  }

  private sanitizeSheetName(name: string, fallbackIndex: number): string {
    const original = String(name || '');
    const hasInvalidChars = /[:\\/?*\[\]]/.test(original);
    if (original && !hasInvalidChars && original.length <= 31) {
      // Keep exact input sheet title when it is valid in Excel.
      return original;
    }

    const base = original
      .trim()
      .replace(/[:\\/?*\[\]]/g, ' ')
      .replace(/\s+/g, ' ')
      .slice(0, 31)
      .trim();
    if (base) return base;
    return `sheet_${fallbackIndex + 1}`;
  }

  private parseMessageLink(link: string): ParsedMessageLink | null {
    const trimmed = this.normalizeTelegramLink(link);

    const privateMatch = trimmed.match(/^https:\/\/t\.me\/c\/(\d+)\/(\d+)(?:[/?#].*)?$/i);
    if (privateMatch) {
      const uid = Number.parseInt(privateMatch[2], 10);
      if (!Number.isFinite(uid)) return null;
      return {
        link: `https://t.me/c/${privateMatch[1]}/${uid}`,
        channelId: privateMatch[1],
        uid
      };
    }

    const publicMatch = trimmed.match(/^https:\/\/t\.me\/(?:s\/)?([A-Za-z0-9_]+)\/(\d+)(?:[/?#].*)?$/i);
    if (publicMatch) {
      if (publicMatch[1].toLowerCase() === 'c') return null;
      const uid = Number.parseInt(publicMatch[2], 10);
      if (!Number.isFinite(uid)) return null;
      return {
        link: `https://t.me/${publicMatch[1]}/${uid}`,
        channelId: publicMatch[1],
        uid
      };
    }

    return null;
  }

  private normalizeTelegramLink(link: string): string {
    let normalized = link.trim();
    normalized = normalized.replace(/[)\],.;!?،؛]+$/g, '');
    normalized = normalized.replace(/^http:\/\//i, 'https://');
    if (/^(?:t|telegram)\.me\//i.test(normalized)) {
      normalized = `https://${normalized}`;
    }
    if (/^https?:\/\/(?:www\.)?(?:t|telegram)\.me\//i.test(normalized)) {
      normalized = normalized.replace(/^https?:\/\/(?:www\.)?(?:telegram\.me|t\.me)\//i, 'https://t.me/');
    }
    return normalized;
  }

  private parseBotLink(link: string): string | null {
    const normalized = this.normalizeTelegramLink(link);
    if (!/^https:\/\/t\.me\//i.test(normalized)) return null;
    if (/^https:\/\/t\.me\/c\/\d+\/\d+/i.test(normalized)) return null;
    if (/^https:\/\/t\.me\/(?:s\/)?[A-Za-z0-9_]+\/\d+/i.test(normalized)) return null;

    const usernameMatch = normalized.match(/^https:\/\/t\.me\/([A-Za-z0-9_]+)(?:[/?#].*)?$/i);
    if (!usernameMatch?.[1]) return null;
    if (!/bot$/i.test(usernameMatch[1])) return null;
    return normalized;
  }

  private parsePlainRootLink(link: string): string | null {
    const normalized = this.normalizeTelegramLink(link);
    if (!/^https:\/\/t\.me\//i.test(normalized)) return null;
    if (/^https:\/\/t\.me\/c\/\d+\/?(?:[?#].*)?$/i.test(normalized)) {
      const m = normalized.match(/^https:\/\/t\.me\/c\/(\d+)/i);
      return m ? `https://t.me/c/${m[1]}` : normalized;
    }
    if (/^https:\/\/t\.me\/c\/\d+\/\d+/i.test(normalized)) return null;
    if (/^https:\/\/t\.me\/(?:s\/)?[A-Za-z0-9_]+\/\d+/i.test(normalized)) return null;

    if (/^https:\/\/t\.me\/\+[A-Za-z0-9_-]+(?:[/?#].*)?$/i.test(normalized)) {
      const m = normalized.match(/^https:\/\/t\.me\/\+([A-Za-z0-9_-]+)/i);
      return m ? `https://t.me/+${m[1]}` : normalized;
    }
    if (/^https:\/\/t\.me\/joinchat\/[A-Za-z0-9_-]+(?:[/?#].*)?$/i.test(normalized)) {
      const m = normalized.match(/^https:\/\/t\.me\/joinchat\/([A-Za-z0-9_-]+)/i);
      return m ? `https://t.me/joinchat/${m[1]}` : normalized;
    }

    const usernameMatch = normalized.match(/^https:\/\/t\.me\/([A-Za-z0-9_]+)(?:[/?#].*)?$/i);
    if (!usernameMatch?.[1]) return null;
    if (/bot$/i.test(usernameMatch[1])) return null;
    if (usernameMatch[1].toLowerCase() === 'c') return null;
    return `https://t.me/${usernameMatch[1]}`;
  }

  private filterClientMessageLinks(rawLinks: string[]): ParsedMessageLink[] {
    const dedupe = new Map<string, ParsedMessageLink>();
    for (const link of rawLinks) {
      const parsed = this.parseMessageLink(link);
      if (!parsed) continue;
      dedupe.set(parsed.link, parsed);
    }
    return Array.from(dedupe.values()).sort((a, b) => {
      const channelCmp = a.channelId.localeCompare(b.channelId, undefined, { sensitivity: 'base' });
      if (channelCmp !== 0) return channelCmp;
      if (a.uid !== b.uid) return a.uid - b.uid;
      return a.link.localeCompare(b.link, undefined, { sensitivity: 'base' });
    });
  }

  private filterClientBotLinks(rawLinks: string[]): string[] {
    const dedupe = new Map<string, string>();
    for (const raw of rawLinks) {
      const parsed = this.parseBotLink(raw);
      if (!parsed) continue;
      dedupe.set(parsed.toLowerCase(), parsed);
    }
    return Array.from(dedupe.values()).sort((a, b) => a.localeCompare(b, undefined, { sensitivity: 'base' }));
  }

  private filterClientPlainRootLinks(rawLinks: string[]): string[] {
    const dedupe = new Map<string, string>();
    for (const raw of rawLinks) {
      const parsed = this.parsePlainRootLink(raw);
      if (!parsed) continue;
      dedupe.set(parsed.toLowerCase(), parsed);
    }
    return Array.from(dedupe.values()).sort((a, b) => a.localeCompare(b, undefined, { sensitivity: 'base' }));
  }

  private splitInviteAndRootLinks(links: string[]): { inviteLinks: string[]; rootLinks: string[] } {
    const inviteLinks: string[] = [];
    const rootLinks: string[] = [];
    for (const link of links) {
      if (/^https:\/\/t\.me\/\+/i.test(link) || /^https:\/\/t\.me\/joinchat\//i.test(link)) {
        inviteLinks.push(link);
      } else {
        rootLinks.push(link);
      }
    }
    return { inviteLinks, rootLinks };
  }

  private groupClientMessageLinks(items: ParsedMessageLink[]): GroupedChannelLinks[] {
    const grouped = new Map<string, ParsedMessageLink[]>();
    for (const item of items) {
      if (!grouped.has(item.channelId)) grouped.set(item.channelId, []);
      grouped.get(item.channelId)!.push(item);
    }

    return Array.from(grouped.entries())
      .map(([channelId, entries]) => ({
        channelId,
        links: entries
          .sort((a, b) => a.uid - b.uid)
          .map((entry) => entry.link)
      }))
      .sort((a, b) => a.channelId.localeCompare(b.channelId, undefined, { sensitivity: 'base' }));
  }

  private isPrivateTelegramLink(link: string): boolean {
    return /^https:\/\/t\.me\/c\/\d+(?:\/\d+)?$/i.test(link)
      || /^https:\/\/t\.me\/(?:\+|joinchat\/)/i.test(link);
  }

  private isPublicTelegramLink(link: string): boolean {
    return /^https:\/\/t\.me\/[A-Za-z0-9_]+(?:\/\d+)?$/i.test(link);
  }

  private formatLinkList(title: string, links: string[]): string {
    if (!links.length) return '';
    return [title, ...links.map((link) => 'ـ ' + link)].join('\n');
  }

  private formatGroupedMessages(title: string, groups: GroupedChannelLinks[]): string {
    if (!groups.length) return '';
    const body = groups
      .map((entry) => [
        'شناسه: ' + entry.channelId,
        ...entry.links.map((link) => 'ـ ' + link)
      ].join('\n'))
      .join('\n\n');
    return title + '\n' + body;
  }

  private isPromoInviteLink(link: string): boolean {
    const raw = String(link || '').trim();
    if (!raw) return false;
    if (this.parseBotLink(raw)) return true;
    const normalized = this.normalizeTelegramLink(raw);
    if (!/^https:\/\/t\.me\//i.test(normalized)) return false;
    if (this.parseMessageLink(normalized)) return false;
    return /[?&](?:start|startgroup|startapp)=/i.test(normalized);
  }

  private sanitizeGroupInviteLink(link: string): string {
    const raw = String(link || '').trim();
    if (!raw || this.isPromoInviteLink(raw)) return '';
    return raw;
  }

  private prepareMessageGroups(groups: SearchMessageGroup[]): SearchMessageGroup[] {
    const prepared: SearchMessageGroup[] = [];
    for (const group of groups || []) {
      const messageLinks: string[] = [];
      const seen = new Set<string>();
      for (const rawLink of group.messageLinks || []) {
        const raw = String(rawLink || '').trim();
        const parsed = this.parseMessageLink(raw);
        if (!parsed) continue;
        if (seen.has(parsed.link)) continue;
        seen.add(parsed.link);
        messageLinks.push(raw);
      }
      if (!messageLinks.length) continue;
      prepared.push({
        uid: group.uid,
        title: group.title,
        inviteLink: this.sanitizeGroupInviteLink(group.inviteLink),
        messageLinks
      });
    }
    return prepared;
  }

  private formatSearchMessageGroups(title: string, groups: SearchMessageGroup[]): string {
    if (!groups.length) return '';
    const body = groups
      .map((entry) => [
        '---------------------------------',
        'Telegram UID: ' + (entry.uid || ''),
        'Title: ' + (entry.title || ''),
        'Invite Link: ' + (entry.inviteLink || ''),
        ...entry.messageLinks
      ].join('\n'))
      .join('\n');
    return body + '\n---------------------------------';
  }

  private summarizeClientLinks(links: string[]): string {
    const messageLinks = this.filterClientMessageLinks(links);
    const groupedMessages = this.groupClientMessageLinks(messageLinks);
    const botLinks = this.filterClientBotLinks(links);
    const plainRootLinks = this.filterClientPlainRootLinks(links);
    const { inviteLinks, rootLinks } = this.splitInviteAndRootLinks(plainRootLinks);
    const publicRootLinks = rootLinks.filter((link) => this.isPublicTelegramLink(link));
    const privateRootLinks = rootLinks.filter((link) => this.isPrivateTelegramLink(link));
    const publicMessageGroups = groupedMessages.filter((entry) =>
      entry.links.some((link) => !this.isPrivateTelegramLink(link))
    );
    const privateMessageGroups = groupedMessages.filter((entry) =>
      entry.links.every((link) => this.isPrivateTelegramLink(link))
    );

    return [
      'خلاصه نتیجه موجود:',
      'ـ بات‌ها: ' + botLinks.length,
      'ـ لینک دعوت خصوصی: ' + inviteLinks.length,
      'ـ کانال/گروه عمومی: ' + (publicRootLinks.length + publicMessageGroups.length),
      'ـ کانال/گروه خصوصی: ' + (privateRootLinks.length + privateMessageGroups.length),
      'ـ پیام‌های قابل نمایش: ' + messageLinks.length,
      'ـ کل لینک‌ها: ' + links.length
    ].join('\n');
  }

  private buildExportRows(links: string[], sourceKeyword?: string): ExportLinkRow[] {
    const rows = new Map<string, ExportLinkRow>();

    for (const raw of links) {
      const message = this.parseMessageLink(raw);
      if (message) {
        rows.set(message.link, {
          keyword: sourceKeyword,
          type: 'message',
          channel: message.channelId,
          uid: String(message.uid),
          link: message.link
        });
        continue;
      }

      const bot = this.parseBotLink(raw);
      if (bot) {
        const usernameMatch = bot.match(/^https:\/\/t\.me\/([A-Za-z0-9_]+)/i);
        rows.set(bot, {
          keyword: sourceKeyword,
          type: 'bot',
          channel: usernameMatch?.[1] || '',
          uid: '',
          link: bot
        });
        continue;
      }

      const root = this.parsePlainRootLink(raw);
      if (!root) continue;

      if (/^https:\/\/t\.me\/c\/\d+$/i.test(root)) {
        const match = root.match(/^https:\/\/t\.me\/c\/(\d+)$/i);
        rows.set(root, {
          keyword: sourceKeyword,
          type: 'private_root',
          channel: match?.[1] || '',
          uid: '',
          link: root
        });
        continue;
      }
      if (/^https:\/\/t\.me\/\+/i.test(root) || /^https:\/\/t\.me\/joinchat\//i.test(root)) {
        rows.set(root, {
          keyword: sourceKeyword,
          type: 'invite',
          channel: '',
          uid: '',
          link: root
        });
        continue;
      }

      const usernameMatch = root.match(/^https:\/\/t\.me\/([A-Za-z0-9_]+)$/i);
      rows.set(root, {
        keyword: sourceKeyword,
        type: 'chat_root',
        channel: usernameMatch?.[1] || '',
        uid: '',
        link: root
      });
    }

    return Array.from(rows.values()).sort((a, b) => {
      const t = a.type.localeCompare(b.type, undefined, { sensitivity: 'base' });
      if (t !== 0) return t;
      const c = a.channel.localeCompare(b.channel, undefined, { sensitivity: 'base' });
      if (c !== 0) return c;
      const k = (a.keyword || '').localeCompare(b.keyword || '', undefined, { sensitivity: 'base' });
      if (k !== 0) return k;
      const u = a.uid.localeCompare(b.uid, undefined, { sensitivity: 'base' });
      if (u !== 0) return u;
      return a.link.localeCompare(b.link, undefined, { sensitivity: 'base' });
    });
  }

  private buildGroupedExportRows(rows: ExportLinkRow[]): ExportGroupRow[] {
    const groups = new Map<string, ExportGroupRow>();
    const ensureGroup = (key: string, initial: ExportGroupRow): ExportGroupRow => {
      const existing = groups.get(key);
      if (existing) {
        if (!existing.keyword && initial.keyword) existing.keyword = initial.keyword;
        if (!existing.title && initial.title) existing.title = initial.title;
        if (!existing.inviteLink && initial.inviteLink) existing.inviteLink = initial.inviteLink;
        return existing;
      }
      groups.set(key, initial);
      return initial;
    };

    for (const row of rows) {
      if (row.type === 'message') {
        const group = ensureGroup(`${row.keyword || ''}|channel|${row.channel}`, {
          keyword: row.keyword,
          type: 'channel_messages',
          uid: row.channel,
          title: '',
          inviteLink: '',
          messageLinks: []
        });
        if (!group.messageLinks.includes(row.link)) group.messageLinks.push(row.link);
        continue;
      }

      if (row.type === 'chat_root' || row.type === 'private_root' || row.type === 'invite') {
        const groupKey = row.type === 'invite'
          ? `${row.keyword || ''}|invite|${row.link}`
          : `${row.keyword || ''}|channel|${row.channel || row.link}`;
        const group = ensureGroup(groupKey, {
          keyword: row.keyword,
          type: row.type === 'invite' ? 'invite' : 'channel_root',
          uid: row.channel,
          title: row.channel,
          inviteLink: row.link,
          messageLinks: []
        });
        if (!group.inviteLink) group.inviteLink = row.link;
        continue;
      }

      const botKey = `${row.keyword || ''}|bot|${row.link}`;
      ensureGroup(botKey, {
        keyword: row.keyword,
        type: 'bot',
        uid: '',
        title: row.channel,
        inviteLink: row.link,
        messageLinks: []
      });
    }

    return Array.from(groups.values()).sort((a, b) => {
      const k = (a.keyword || '').localeCompare(b.keyword || '', undefined, { sensitivity: 'base' });
      if (k !== 0) return k;
      const t = a.type.localeCompare(b.type, undefined, { sensitivity: 'base' });
      if (t !== 0) return t;
      const u = a.uid.localeCompare(b.uid, undefined, { sensitivity: 'base' });
      if (u !== 0) return u;
      return (a.inviteLink || a.messageLinks[0] || '').localeCompare(
        b.inviteLink || b.messageLinks[0] || '',
        undefined,
        { sensitivity: 'base' }
      );
    });
  }

  private async withTimeout<T>(
    promise: Promise<T>,
    timeoutMs: number,
    label: string,
    onTimeout?: () => void
  ): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      let settled = false;
      const finish = (handler: () => void) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        handler();
      };
      const timer = setTimeout(() => {
        if (onTimeout) {
          try {
            onTimeout();
          } catch {
            // ignore timeout hook failures
          }
        }
        finish(() => reject(new Error(`${label} timeout after ${timeoutMs}ms`)));
      }, timeoutMs);

      promise.then(
        (value) => finish(() => resolve(value)),
        (err) => finish(() => reject(err))
      );
    });
  }

  private async createSearchRowOrThrow(params: {
    userId: number;
    keyword: string;
    chatId: number;
  }): Promise<SearchEntity> {
    const { userId, keyword, chatId } = params;
    const timeoutMs = Math.max(1000, Number(this.config.get<number>('searchCreateTimeoutMs') || 5000));
    const maxAttempts = Math.max(1, Number(this.config.get<number>('searchCreateMaxAttempts') || 3));
    let lastError: string | null = null;

    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      try {
        const row = await this.withTimeout(
          this.searchRepo.save({
            user_id: userId,
            keyword
          }),
          timeoutMs,
          `search_row_create_attempt_${attempt}`
        );
        if (attempt > 1) {
          this.logger.log('Search row create succeeded after retry', { chatId, keyword, attempt, searchId: row.id });
        }
        return row;
      } catch (err) {
        lastError = err instanceof Error ? err.message : String(err);
        this.logger.warn('Search row create attempt failed', {
          chatId,
          keyword,
          attempt,
          maxAttempts,
          error: lastError
        });
      }
    }

    throw new Error(
      `search_row_create failed after ${maxAttempts} attempt(s): ${lastError || 'unknown error'}`
    );
  }

  private async runCrawlAndPersist(params: {
    chatId: number;
    userId: number;
    keyword: string;
    maxIterations: number;
    crawlRuntimeMs?: number;
    durable?: boolean;
    quick?: boolean;
  }): Promise<CrawlRunResult> {
    const { chatId, userId, keyword, maxIterations } = params;
    const durable = params.durable === true;
    const dbOpTimeoutMs = Math.max(10000, Number(this.config.get<number>('dbOpTimeoutMs') || 120000));
    const configuredCrawlRuntimeMs = Math.max(
      60000,
      Number(params.crawlRuntimeMs || this.config.get<number>('crawlMaxRuntimeMs') || 300000)
    );
    // Allow a grace window after crawl runtime for in-flight Telegram calls to settle.
    const crawlTimeoutMs = Math.max(90000, configuredCrawlRuntimeMs + 60000);

    let searchRef = `tmp_${Date.now()}_${chatId}`;
    this.logger.log('Crawl job started', { chatId, userId, keyword, maxIterations, searchRef });
    try {
      const search = await this.createSearchRowOrThrow({ userId, keyword, chatId });
      const searchDbId = search.id;
      searchRef = String(searchDbId);
      this.logger.log('Search row created', { searchDbId, keyword, chatId });
      const crawlAbortController = new AbortController();

      const crawl = await this.withTimeout(
        this.searchService.crawlKeywordIterative(
          keyword,
          searchDbId,
          maxIterations,
          searchRef,
          { abortSignal: crawlAbortController.signal, quick: params.quick === true }
        ),
        crawlTimeoutMs,
        'crawlKeywordIterative',
        () => {
          crawlAbortController.abort(new Error(`crawlKeywordIterative timeout after ${crawlTimeoutMs}ms`));
          this.logger.warn('Crawl timeout reached; abort requested', {
            chatId,
            keyword,
            searchRef,
            timeoutMs: crawlTimeoutMs
          });
        }
      );
      const resolvedCatalogCrawl = crawl.resolutionStatus === 'resolved' || Boolean(crawl.resolvedWork);
      const resultLinks = crawl.clientLinks.length
        ? crawl.clientLinks
        : resolvedCatalogCrawl
          ? []
          : crawl.links;
      const displayLinks = this.filterClientMessageLinks(resultLinks);
      this.setInMemoryLinks(searchRef, resultLinks);
      this.logger.log('Crawl job completed', {
        searchRef,
        chatId,
        keyword,
        iterations: crawl.iterations,
        chatsProcessed: crawl.chatsProcessed,
        messagesStored: crawl.messagesStored,
        linksFound: resultLinks.length,
        displayLinks: displayLinks.length,
        incrementalCacheUsed: crawl.incrementalCacheUsed === true,
        cachedMatches: crawl.cachedMatches ?? 0,
        refreshedMatches: crawl.refreshedMatches ?? 0
      });

      try {
        await this.withTimeout(
          this.searchRepo.update(searchDbId, {
            results_links: JSON.stringify(resultLinks),
            results_invites: JSON.stringify(crawl.invites)
          }),
          dbOpTimeoutMs,
          'search_row_update'
        );
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Search row update failed; using in-memory results', { searchDbId, error: message });
      }

      try {
        const persisted = await this.withTimeout(
          this.searchService.persistMatchesToOracle(searchRef),
          dbOpTimeoutMs,
          'persistMatchesToOracle'
        );
        this.logger.log('Oracle channel matches persisted', {
          searchRef,
          total: persisted.total,
          inserted: persisted.inserted,
          updated: persisted.updated,
          failed: persisted.failed
        });
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Oracle channel match persistence failed', { searchRef, error: message });
      }
      return {
        searchRef,
        crawl,
        resultLinks,
        displayLinks
      };
    } catch (err) {
      // A queued import retries incomplete work; normal interactive requests may show partial findings.
      if (durable) throw err;
      const message = err instanceof Error ? err.message : String(err);
      this.logger.error('Keyword crawl failed', message);
      try {
        const partialLinks = await this.redisStore.getClientLinks(searchRef);
        if (partialLinks.length) {
          const partialMatches = await this.redisStore.getAllMatches(searchRef);
          const chatsProcessed = new Set(partialMatches.map((row) => row.channelKey).filter(Boolean)).size;
          const iterations = Math.max(
            0,
            ...partialMatches.map((row) => Number(row.iterationNo || 0)).filter((n) => Number.isFinite(n))
          );
          const displayLinks = this.filterClientMessageLinks(partialLinks);
          this.setInMemoryLinks(searchRef, partialLinks);
          const numericSearchId = this.toNumericSearchId(searchRef);

          if (numericSearchId) {
            try {
              await this.withTimeout(
                this.searchRepo.update(numericSearchId, {
                  results_links: JSON.stringify(partialLinks)
                }),
                dbOpTimeoutMs,
                'partial_search_row_update'
              );
            } catch (updateErr) {
              const updateMessage = updateErr instanceof Error ? updateErr.message : String(updateErr);
              this.logger.warn('Partial search row update failed; using Redis results', {
                searchRef,
                error: updateMessage
              });
            }
          }

          try {
            await this.withTimeout(
              this.searchService.persistMatchesToOracle(searchRef),
              dbOpTimeoutMs,
              'partial_persistMatchesToOracle'
            );
          } catch (persistErr) {
            const persistMessage = persistErr instanceof Error ? persistErr.message : String(persistErr);
            this.logger.warn('Partial channel match persistence failed', {
              searchRef,
              error: persistMessage
            });
          }

          try {
            await this.redisStore.completeSearchRun(searchRef, {
              keyword,
              partial: true,
              error: message,
              iterations,
              chatsProcessed,
              messagesStored: partialMatches.length,
              clientLinks: partialLinks.length
            });
          } catch {
            // ignore redis-store failure in user path
          }

          this.logger.warn('Returning partial crawl results after failure', {
            searchRef,
            chatId,
            keyword,
            error: message,
            matches: partialMatches.length,
            linksFound: partialLinks.length,
            displayLinks: displayLinks.length
          });

          return {
            searchRef,
            crawl: {
              seedPublics: [],
              links: partialLinks,
              clientLinks: partialLinks,
              invites: [],
              chatsProcessed,
              messagesStored: partialMatches.length,
              iterations
            },
            resultLinks: partialLinks,
            displayLinks
          };
        }
      } catch (partialErr) {
        const partialMessage = partialErr instanceof Error ? partialErr.message : String(partialErr);
        this.logger.warn('Partial crawl recovery failed', { searchRef, error: partialMessage });
      }
      try {
        await this.redisStore.failSearchRun(searchRef, message);
      } catch {
        // ignore redis-store failure in user path
      }
      throw err;
    }
  }

  private async executeCrawlJob(params: {
    chatId: number;
    userId: number;
    keyword: string;
    maxIterations: number;
  }) {
    const { chatId, userId, keyword, maxIterations } = params;
    let searchRef = `tmp_${Date.now()}_${chatId}`;
    try {
      const run = await this.runCrawlAndPersist({
        chatId,
        userId,
        keyword,
        maxIterations
      });
      searchRef = run.searchRef;
      await this.bot.telegram.sendMessage(
        chatId,
        formatCrawlResultSummary({
          keyword,
          chatsProcessed: run.crawl.chatsProcessed,
          messagesStored: run.crawl.messagesStored,
          displayLinksCount: run.displayLinks.length,
          resolution: run.crawl,
          incrementalCacheUsed: run.crawl.incrementalCacheUsed,
          cachedMatches: run.crawl.cachedMatches,
          refreshedMatches: run.crawl.refreshedMatches
        }),
        this.mainMenuKeyboard
      );

      if (run.crawl.resolutionStatus === 'ambiguous') {
        await this.bot.telegram.sendMessage(
          chatId,
          formatAmbiguousOptions(run.crawl.ambiguousOptions),
          this.mainMenuKeyboard
        );
        return;
      }

      if (!run.resultLinks.length) {
        await this.bot.telegram.sendMessage(
          chatId,
          run.crawl.resolvedWork
            ? formatNoVerifiedMatchesMessage(run.crawl)
            : 'متأسفانه برای این عبارت لینک تلگرامی قابل نمایش پیدا نشد.',
          this.mainMenuKeyboard
        );
        return;
      }

      await this.sendPage(run.searchRef, 'links', 0, chatId);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      await this.bot.telegram.sendMessage(
        chatId,
        `متأسفانه جستجو کامل نشد. لطفاً کمی بعد دوباره امتحان کن.\nجزئیات فنی: ${message.length > 250 ? `${message.slice(0, 250)}...` : message}`,
        this.mainMenuKeyboard
      );
    } finally {
      this.runningChats.delete(chatId);
      this.logger.log('Crawl job finished', { chatId, keyword, searchRef });
    }
  }

  private async resolveCatalogResolutionStatus(
    keyword?: string | null,
    searchId?: string | null
  ): Promise<'resolved' | 'ambiguous' | 'unresolved'> {
    if (!keyword) return 'unresolved';
    const service = this.searchService as any;
    const keys = [searchId ? String(searchId) : ''].filter(Boolean);
    for (const key of keys) {
      try {
        const plan = service?.searchPlans?.get?.(key);
        if (plan?.resolvedWork || plan?.status === 'resolved') return 'resolved';
        if (plan?.status === 'ambiguous') return 'ambiguous';
      } catch {
        // ignore optional runtime plan lookup failures
      }
    }
    if (typeof service?.resolveCatalogPlanForKeyword === 'function') {
      try {
        const plan = await service.resolveCatalogPlanForKeyword(keyword);
        if (plan?.resolvedWork || plan?.status === 'resolved') return 'resolved';
        if (plan?.status === 'ambiguous') return 'ambiguous';
        return 'unresolved';
      } catch {
        // fall through to optional resolved keyword helper
      }
    }
    if (typeof service?.isResolvedCatalogKeyword === 'function') {
      try {
        return (await service.isResolvedCatalogKeyword(keyword)) ? 'resolved' : 'unresolved';
      } catch {
        return 'unresolved';
      }
    }
    return 'unresolved';
  }

  private async isResolvedCatalogTitle(keyword?: string | null, searchId?: string | null): Promise<boolean> {
    return (await this.resolveCatalogResolutionStatus(keyword, searchId)) === 'resolved';
  }

  private async getVerifiedCachedGroupLinks(search: SearchEntity): Promise<string[]> {
    const numericId = this.toNumericSearchId(String(search.id));
    if (numericId === null || typeof this.searchService?.getMessageGroupsBySearchId !== 'function') return [];
    try {
      const groups = await this.searchService.getMessageGroupsBySearchId(numericId, search.keyword);
      const prepared = this.prepareMessageGroups(groups || []);
      const links = new Set<string>();
      for (const group of prepared) {
        for (const link of group.messageLinks || []) {
          const trimmed = String(link || '').trim();
          if (trimmed) links.add(trimmed);
        }
      }
      return Array.from(links);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Cached verified group lookup failed', { searchId: search.id, error: message });
      return [];
    }
  }

  private async findLatestCachedSearch(
    keyword: string,
    catalogStatus?: 'resolved' | 'ambiguous' | 'unresolved'
  ): Promise<SearchEntity | null> {
    try {
      const status = catalogStatus ?? await this.resolveCatalogResolutionStatus(keyword);
      if (status !== 'unresolved') return null;
      const cacheTtlMs = Number(this.config.get<number>('searchCacheTtlMs') ?? 7 * 24 * 60 * 60 * 1000);
      if (cacheTtlMs <= 0) return null;
      const cacheCutoff = new Date(Date.now() - cacheTtlMs);
      const candidates = await this.searchRepo
        .createQueryBuilder('search')
        .where('search.keyword = :keyword', { keyword })
        .andWhere('search.created_at >= :cacheCutoff', { cacheCutoff })
        .orderBy('search.id', 'DESC')
        .limit(5)
        .getMany();

      for (const candidate of candidates) {
        const dbLinks = this.parseJsonStringArray(candidate.results_links);
        if (dbLinks.length) return candidate;
        try {
          const redisLinks = await this.redisStore.getClientLinks(String(candidate.id));
          if (redisLinks.length) return candidate;
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err);
          this.logger.warn('Cached search redis lookup failed', {
            keyword,
            searchId: candidate.id,
            error: message
          });
        }
        try {
          const tableLinks = await this.searchService.getSearchLinksBySearchId(candidate.id);
          if (tableLinks.length) return candidate;
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err);
          this.logger.warn('Cached search link lookup failed', {
            keyword,
            searchId: candidate.id,
            error: message
          });
        }
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Cached search lookup failed', { keyword, error: message });
    }
    return null;
  }

  private async getCachedSearchLinks(
    search: SearchEntity,
    catalogStatus?: 'resolved' | 'ambiguous' | 'unresolved'
  ): Promise<string[]> {
    const status = catalogStatus ?? await this.resolveCatalogResolutionStatus(search.keyword, String(search.id));
    if (status !== 'unresolved') {
      return status === 'resolved' ? this.getVerifiedCachedGroupLinks(search) : [];
    }
    const dbLinks = this.parseJsonStringArray(search.results_links);
    if (dbLinks.length) return dbLinks;

    const cachedLinks = this.getInMemoryLinks(String(search.id));
    if (cachedLinks.length) return cachedLinks;

    try {
      const redisLinks = await this.redisStore.getClientLinks(String(search.id));
      if (redisLinks.length) return redisLinks;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Cached search redis link lookup failed', { searchId: search.id, error: message });
    }

    try {
      return await this.searchService.getSearchLinksBySearchId(search.id);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Cached search table link lookup failed', { searchId: search.id, error: message });
      return [];
    }
  }

  private getChannelPool(): any {
    return (this.searchService as any)?.channelPoolService || null;
  }

  private async handleTrendCommand(ctx: any): Promise<void> {
    const text = String((ctx?.message as any)?.text || '').trim();
    const mode: 'animation' | 'general' = /(?:^|\s)(?:animation|anime|انیمیشن|انیمه)(?:\s|$)/i.test(text)
      ? 'animation'
      : 'general';
    try {
      const snapshot = this.trendingService && typeof this.trendingService.getFreshSnapshot === 'function'
        ? await this.trendingService.getFreshSnapshot({ mode, maxAgeMs: 3 * 60 * 60 * 1000, budgetMs: 75000 })
        : null;
      await ctx.reply(formatTrendingReply(snapshot?.rows || []), this.mainMenuKeyboard);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Trend command failed', { error: message });
      await ctx.reply('ساخت ترند کانال ها در حال حاضر ممکن نشد. لطفا کمی بعد دوباره امتحان کن.', this.mainMenuKeyboard);
    }
  }

  private candidateSource(row: any): string {
    return String(row?.source_link || row?.source_chat || row?.username || row?.peer_id || '').trim();
  }

  private async handleCandidatesCommand(ctx: any): Promise<void> {
    const ownerId = resolveOwnerTelegramId(process.env);
    if (!isOwnerPrivateCommandContext(ctx, ownerId)) {
      return ctx.reply('دسترسی مجاز نیست.');
    }
    const pool = this.getChannelPool();
    if (!pool || typeof pool.listPendingCandidates !== 'function') {
      return ctx.reply('خواندن کاندیداها در حال حاضر ممکن نشد.');
    }
    const rows = await pool.listPendingCandidates(10);
    if (!Array.isArray(rows) || !rows.length) {
      return ctx.reply('کاندیدایی در انتظار تایید نیست.');
    }
    const lines: string[] = ['کاندیداهای در انتظار تایید:'];
    const keyboard: any[] = [];
    for (const row of rows) {
      const title = String(row.title || row.username || row.peer_id || 'بدون عنوان').trim();
      const source = this.candidateSource(row) || '-';
      lines.push(
        `شناسه ${row.id}: ${title}`,
        `  منبع: ${source}`,
        `  لینک دعوت: ${row.invite_link || '-'}`
      );
      keyboard.push([
        Markup.button.callback('تایید', `cand:approve:${row.id}`),
        Markup.button.callback('رد', `cand:reject:${row.id}`)
      ]);
    }
    return ctx.reply(lines.join('\n'), Markup.inlineKeyboard(keyboard));
  }

  private async handleCandidateCallback(ctx: any): Promise<void> {
    const ownerId = resolveOwnerTelegramId(process.env);
    if (!isOwnerPrivateCallbackContext(ctx, ownerId)) {
      return ctx.answerCbQuery('دسترسی مجاز نیست.');
    }
    const data = String(ctx?.callbackQuery?.data || '');
    const match = data.match(/^cand:(approve|reject):(\d+)$/);
    if (!match) return ctx.answerCbQuery();
    const status: 'approved' | 'rejected' = match[1] === 'approve' ? 'approved' : 'rejected';
    const pool = this.getChannelPool();
    const updated = pool && typeof pool.updateCandidateStatus === 'function'
      ? await pool.updateCandidateStatus(match[2], status)
      : false;
    return ctx.answerCbQuery(updated ? 'وضعیت کاندیدا ثبت شد.' : 'کاندیدا پیدا نشد.');
  }

  private async handleKeywordSearch(ctx: any, rawInput: string, fromCommand: boolean) {
    const chatId = ctx.chat?.id as number | undefined;
    if (!chatId) return;

    const { keyword, iterations } = this.parseKeywordAndIterations(rawInput, fromCommand);
    if (!keyword) {
      return ctx.reply('لطفاً یک کلمه یا عبارت برای جستجو بفرست.', this.mainMenuKeyboard);
    }

    const defaultIterations = Math.max(1, Number(this.config.get<number>('crawlIterations') || 5));
    const maxIterations = Math.max(1, Math.min(50, iterations ?? defaultIterations));
    this.logger.log('Keyword request received', { chatId, keyword, maxIterations, fromCommand });

    const tgId = String(ctx.from?.id || '');
    const user = await this.userRepo.findOne({ where: { telegram_id: tgId } });
    if (!user) return ctx.reply('لطفاً اول دستور start را بزن تا منوی اصلی فعال شود.', this.mainMenuKeyboard);

    const catalogStatus = await this.resolveCatalogResolutionStatus(keyword);
    const cachedSearch = await this.findLatestCachedSearch(keyword, catalogStatus);
    if (cachedSearch) {
      const cachedLinks = await this.getCachedSearchLinks(cachedSearch, catalogStatus);
      this.logger.log('Serving keyword from cached search results', {
        chatId,
        keyword,
        cachedSearchId: cachedSearch.id,
        cachedLinks: cachedLinks.length
      });
      await ctx.reply(
        `نتیجه موجود آماده است ✅\nعبارت: «${keyword}»\n${this.summarizeClientLinks(cachedLinks)}\n\nاین نتیجه از کش ۷ روزه آمده؛ برای سرعت، تا یک هفته از دیتابیس جواب می‌دهم و بعد از آن سرچ تازه انجام می‌شود.`,
        this.mainMenuKeyboard
      );
      await this.sendPage(String(cachedSearch.id), 'links', 0, chatId);
      return;
    }

    if (this.runningChats.has(chatId)) {
      return ctx.reply('یک جستجو هنوز در حال اجراست؛ لطفاً چند لحظه صبر کن.', this.mainMenuKeyboard);
    }

    this.runningChats.add(chatId);
    await ctx.reply(
      `جستجو برای «${keyword}» شروع شد 🔎\nدر سریع‌ترین زمان ممکن کامل‌ترین لینک‌های مرتبط را می‌فرستم.`,
      this.mainMenuKeyboard
    );

    void this.executeCrawlJob({
      chatId,
      userId: user.id,
      keyword,
      maxIterations
    });
  }

  private async handleKeywordFile(ctx: any) {
    return this.enqueueImportDocument(ctx, 'keywords');
  }

  private async enqueueImportDocument(ctx: any, kind: 'keywords' | 'links') {
    const chatId = ctx.chat?.id;
    const doc = ctx.message?.document;
    if (!chatId || !doc?.file_id) return;
    const name = String(doc.file_name || '').toLowerCase();
    if (!/\.xlsx?$/.test(name)) return ctx.reply('فقط فایل xlsx یا xls قابل قبول است.');
    if (Number(doc.file_size || 0) > 20 * 1024 * 1024) return ctx.reply('محدودیت دانلود تلگرام ۲۰ مگابایت است؛ فایل را به چند فایل کوچک‌تر تقسیم کنید.');
    const user = await this.userRepo.findOne({where: {telegram_id: String(ctx.from?.id || '')}});
    if (!user) return ctx.reply('لطفاً اول دستور /start را بزنید.');
    const caption = String(ctx.message?.caption || '');
    const iterations = Number(caption.match(/--?(?:iter|iterations?)(?:=|\s+)(\d+)/i)?.[1] || this.config.get<number>('excelCrawlIterations') || 1);
    const id = this.importQueue.createJob(kind, chatId, {
      fileId: doc.file_id, legacy: name.endsWith('.xls'), userId: user.id,
      maxIterations: Math.max(1, Math.min(50, iterations)),
      joinInvites: true, joinPublic: true, startBots: true
    });
    this.pendingInputMode.delete(chatId);
    await ctx.reply(`فایل در صف پایدار ثبت شد. پردازش پس از راه‌اندازی مجدد هم ادامه دارد.\nشناسه: ${id}\nوضعیت: /imports`, this.mainMenuKeyboard);
  }

  private async processImportItem(item: QueueItem): Promise<any> {
    if (item.kind === 'links') {
      if (!this.importClient) this.importClient = await createImportClient();
      return processQueuedLink(this.importClient, item, payload => this.importQueue.checkpointPayload(item.id, payload));
    }
    if (item.kind !== 'keywords') throw new Error('Unsupported import kind');
    // Keyword-to-link cache: each keyword searched once, all future jobs reuse the results.
    const cached = this.importQueue.lookupCache(item.payload.keyword);
    if (cached) {
      return {status: 'complete', rows: this.buildExportRows(cached.links, item.payload.keyword), cached: true};
    }
    try {
      const run = await this.searchService.withDurableRetry(() => this.runCrawlAndPersist({
        chatId: item.chat, userId: item.options.userId, keyword: item.payload.keyword,
        maxIterations: 1,
        crawlRuntimeMs: 30000,
        durable: true,
        quick: true
      }), item.job + ':' + item.key);
      this.importQueue.setCache(item.payload.keyword, run.resultLinks, item.job);
      return {status: 'complete', rows: this.buildExportRows(run.resultLinks, item.payload.keyword)};
    } finally {
      this.searchService.clearRuntimeCaches();
      this.inMemoryResults.clear();
    }
  }

  private parseImportLinksPayload(stdout: string): LinkImportPayload {
    const start = stdout.indexOf('{');
    const end = stdout.lastIndexOf('}');
    if (start < 0 || end <= start) return {};
    try {
      return JSON.parse(stdout.slice(start, end + 1));
    } catch {
      return {};
    }
  }


  private async ensureShotClient(): Promise<TelegramClient> {
    if (this.shotClient) return this.shotClient;
    const client = new TelegramClient(
      new StringSession(process.env.SESSION_STRING || ''),
      Number(process.env.API_ID || 0),
      process.env.API_HASH || '',
      {connectionRetries: 3, requestRetries: 3, floodSleepThreshold: 60}
    );
    await client.connect();
    this.shotClient = client;
    return client;
  }



  private async handleCrawlKeywordFile(ctx: any) {
    const chatId = ctx.chat?.id as number | undefined;
    const doc = ctx.message?.document;
    if (!doc) {
      return ctx.reply('فایل اکسل را به صورت سند بفرست.', this.mainMenuKeyboard);
    }
    const fileName = String(doc.file_name || '');
    if (!/\.xlsx$/i.test(fileName)) {
      return ctx.reply('فقط فایل با پسوند xlsx پشتیبانی می شود.', this.mainMenuKeyboard);
    }

    let keywords: string[] = [];
    try {
      const fileLink = await this.bot.telegram.getFileLink(doc.file_id);
      const res = await fetch(String((fileLink as any).href || fileLink));
      const buffer = Buffer.from(await res.arrayBuffer());
      const wb = new ExcelJS.Workbook();
      await wb.xlsx.load(buffer as any);
      const ws = wb.worksheets[0];
      let col = 1;
      ws.getRow(1).eachCell((cell, c) => {
        if (String(cell.text || '').trim() === 'کلیدواژه') col = c;
      });
      const seen = new Set<string>();
      ws.eachRow((row, idx) => {
        if (idx === 1) return;
        const value = String(row.getCell(col).text || '').trim();
        if (value && !seen.has(value)) {
          seen.add(value);
          keywords.push(value);
        }
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Crawl keyword file read failed', {error: message});
      return ctx.reply('خواندن فایل اکسل ناموفق بود؛ فایل را دوباره بفرست.', this.mainMenuKeyboard);
    }

    if (!keywords.length) {
      return ctx.reply('در ستون «کلیدواژه» چیزی پیدا نشد.', this.mainMenuKeyboard);
    }

    const limit = Number(process.env.CRAWL_FILE_MAX_KEYWORDS || 12);
    const selected = keywords.slice(0, limit);
    this.pendingInputMode.delete(chatId as number);
    await ctx.reply(`فایل دریافت شد: ${keywords.length} کلیدواژه. ${selected.length} مورد اول پردازش می شود.`, this.mainMenuKeyboard);
    return this.runKeywordBatch(ctx, selected);
  }

  private async runKeywordBatch(ctx: any, keywords: string[]) {
    const started = Date.now();
    const results: Array<{keyword: string; messages: number; chats: number}> = [];
    for (let i = 0; i < keywords.length; i += 1) {
      const keyword = keywords[i];
      try {
        const summary: any = await this.crawler.crawl(keyword, {
          depth: Number(process.env.CRAWL_BATCH_DEPTH || 2),
          maxChatsPerLevel: Number(process.env.CRAWL_BATCH_CHATS || 6),
          maxRuntimeMs: Number(process.env.CRAWL_BATCH_RUNTIME_MS || 90000),
          maxJoins: Number(process.env.CRAWL_BATCH_JOINS || 0)
        });
        results.push({keyword, messages: Number(summary?.messages || 0), chats: Number(summary?.chats || 0)});
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Batch crawl keyword failed', {keyword, error: message});
        results.push({keyword, messages: 0, chats: 0});
      }
      if ((i + 1) % 3 === 0 && i + 1 < keywords.length) {
        await ctx.reply(`پیشرفت: ${i + 1} از ${keywords.length} کلیدواژه انجام شد.`, this.mainMenuKeyboard).catch(() => undefined);
      }
    }

    const outPath = `/tmp/crawl-links-${Date.now()}.xlsx`;
    let exported = {rows: 0, file: outPath};
    try {
      exported = await exportCrawlExcel(this.crawler.getDbPath(), outPath, keywords);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Crawl export failed', {error: message});
      return ctx.reply('کرال انجام شد ولی ساخت فایل اکسل ناموفق بود.', this.mainMenuKeyboard);
    }

    const seconds = Math.round((Date.now() - started) / 1000);
    const totalMessages = results.reduce((sum, r) => sum + r.messages, 0);
    const caption = `خروجی کرال ${keywords.length} کلیدواژه\nردیف های پیام: ${exported.rows} — پیام های جدید: ${totalMessages} — زمان: ${seconds} ثانیه`;
    return ctx.replyWithDocument({source: exported.file, filename: 'crawl-links.xlsx'}, {caption});
  }

  private async handleKeywordCrawl(ctx: any, keyword: string): Promise<void> {
    const term = (keyword || '').trim();
    if (!term || term.length < 2) {
      await ctx.reply('کلیدواژه باید حداقل دو حرف باشد.', this.mainMenuKeyboard);
      return;
    }
    await ctx.reply(`کرال لایه‌ای برای «${term}» شروع شد؛ نتیجه را پس از پایان می‌فرستم.`);
    let summary;
    try {
      summary = await this.crawler.crawl(term, {
        depth: Number(process.env.CRAWL_DEPTH || this.config.get('crawlDepth') || 3),
        maxChatsPerLevel: Number(process.env.CRAWL_CHATS_PER_LEVEL || this.config.get('crawlChatsPerLevel') || 10),
        maxRuntimeMs: Number(process.env.CRAWL_BOT_RUNTIME_MS || this.config.get('crawlBotRuntimeMs') || 180000),
        maxJoins: Number(process.env.CRAWL_BOT_MAX_JOINS || this.config.get('crawlBotMaxJoins') || 5)
      });
    } catch (err) {
      await ctx.reply(`کرال انجام نشد: ${this.shotErrorText(err)}`, this.mainMenuKeyboard);
      return;
    }
    const local = await this.crawler.localSearch(term, 15).catch(() => []);
    const seen = new Set<string>();
    const lines: string[] = [];
    for (const hit of [...summary.hits, ...local]) {
      if (!hit.url || seen.has(hit.url)) continue;
      seen.add(hit.url);
      const title = (hit.title || '').replace(/\s+/g, ' ').slice(0, 40);
      lines.push(`${title} — ${hit.url}`);
      if (lines.length >= 25) break;
    }
    const header = [
      `نتیجه کرال «${term}»`,
      `پیام یافت‌شده: ${summary.messagesFound} — چت بازدیدشده: ${summary.chatsVisited} — عضوگیری خصوصی: ${summary.privateJoined}`,
      `دعوت دیده‌شده: ${summary.invitesSeen} — زمان: ${Math.round(summary.durationMs / 1000)} ثانیه`,
      summary.errors.length ? `هشدارها: ${summary.errors.slice(0, 2).join(' | ')}` : ''
    ].filter(Boolean).join('\n');
    const body = lines.length ? lines.join('\n') : 'پیامی با این کلیدواژه پیدا نشد.';
    const full = `${header}\n\n${body}`;
    for (let i = 0; i < full.length; i += 3500) {
      await ctx.reply(full.slice(i, i + 3500), i + 3500 >= full.length ? this.mainMenuKeyboard : undefined);
    }
  }

  private async handleShotText(ctx: any, text: string) {
    const links = extractShotLinks(text);
    if (!links.length) {
      const single = parseShotLink(text);
      if (!single) {
        return ctx.reply(
          'لینکی که فرستادی شکل پیام تلگرام را ندارد. نمونه درست: https://t.me/channel/123',
          this.mainMenuKeyboard
        );
      }
      links.push(single);
    }
    if (links.length > 1) {
      await ctx.reply(`در حال ساخت تصویر برای ${links.length} پیام...`);
    }
    for (const item of links.slice(0, 40)) {
      await this.sendShot(ctx, item.link);
    }
  }

  private async handleShotFile(ctx: any) {
    const doc = ctx.message?.document;
    if (!doc?.file_id) return;
    const name = String(doc.file_name || '').toLowerCase();
    if (!/\.xlsx$/.test(name)) {
      return ctx.reply('برای چند پیام، فایل با پسوند xlsx بفرست که ستون لینک‌ها در آن باشد.', this.mainMenuKeyboard);
    }
    if (Number(doc.file_size || 0) > 20 * 1024 * 1024) {
      return ctx.reply('حجم فایل بیشتر از حد مجاز تلگرام است.', this.mainMenuKeyboard);
    }
    let links: string[] = [];
    try {
      const fileLink = await this.bot.telegram.getFileLink(doc.file_id);
      const response = await fetch(String(fileLink));
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const workbook = new ExcelJS.Workbook();
      await workbook.xlsx.load((await response.arrayBuffer()) as any);
      const seen = new Set<string>();
      workbook.eachSheet(sheet => {
        sheet.eachRow({includeEmpty: false}, row => {
          row.eachCell({includeEmpty: false}, cell => {
            const candidates: string[] = [];
            const text = this.getCellText(cell);
            if (text) candidates.push(text);
            const hyperlink = (cell.value as any)?.hyperlink;
            if (typeof hyperlink === 'string') candidates.push(hyperlink);
            for (const candidate of candidates) {
              const parsed = parseShotLink(candidate);
              if (parsed && !seen.has(parsed.link)) {
                seen.add(parsed.link);
                links.push(parsed.link);
              }
            }
          });
        });
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      return ctx.reply(`خواندن فایل ممکن نشد: ${message}`, this.mainMenuKeyboard);
    }

    if (!links.length) {
      return ctx.reply('در فایل هیچ لینک معتبر پیامی پیدا نشد.', this.mainMenuKeyboard);
    }
    await ctx.reply(`در حال ساخت تصویر برای ${links.length} پیام...`);
    let ok = 0;
    const failed: string[] = [];
    for (const link of links.slice(0, 40)) {
      const sent = await this.sendShot(ctx, link);
      if (sent) ok += 1;
      else failed.push(link);
    }
    const suffix = links.length > 40 ? `\\n${links.length - 40} لینک باقی ماند؛ فایل را کوچک‌تر کن.` : '';
    await ctx.reply(
      `تمام شد. موفق: ${ok}، ناموفق: ${failed.length}${suffix}`,
      this.mainMenuKeyboard
    );
  }

  private shotErrorText(err: unknown): string {
    if (!err) return 'خطای نامشخص';
    if (typeof err === 'string') return err;
    const anyErr = err as any;
    const text =
      anyErr.message ||
      anyErr.errorMessage ||
      anyErr.description ||
      anyErr.error?.message ||
      (typeof anyErr.toString === 'function' && anyErr.toString() !== '[object Object]'
        ? anyErr.toString()
        : '');
    if (text) return String(text);
    try {
      return JSON.stringify(anyErr).slice(0, 300);
    } catch {
      return 'خطای نامشخص';
    }
  }

  private async sendShot(ctx: any, link: string): Promise<boolean> {
    const parsed = parseShotLink(link);
    if (!parsed) return false;
    try {
      const png = await this.shotService.render(parsed);
      await ctx.replyWithPhoto(
        {source: png, filename: 'message.png'},
        {caption: parsed.link}
      );
      return true;
    } catch (err) {
      const message = this.shotErrorText(err);
      this.logger.warn('Shot render failed', {link: parsed.link, error: message});
      await ctx.reply(`تصویر ${parsed.link} ساخته نشد: ${message}`).catch(() => undefined);
      return false;
    }
  }

  private linkImportReason(item: LinkImportResult): string {
    if (item.error) return item.error;
    if (item.status === 'stored' && item.type === 'private_message') {
      return 'لینک پیام خصوصی t.me/c است؛ بدون invite یا عضویت قبلی فقط ذخیره می‌شود و join مستقیم ندارد.';
    }
    if (item.status === 'stored' && item.type === 'public_message') {
      return 'لینک پیام عمومی ذخیره شده؛ اگر join فعال باشد، عضویت همان گروه یا چنل هم امتحان می‌شود.';
    }
    if (item.status === 'started' && item.type === 'bot' && !item.extractedLinks?.length) {
      return 'بات start شده ولی در تاریخچه اخیر لینک تلگرام قابل استخراج پیدا نشده است.';
    }
    if (item.status === 'joined') return 'عضویت انجام شد.';
    if (item.status === 'join_requested') return 'درخواست عضویت ارسال شد و نیاز به تایید ادمین دارد.';
    if (item.status === 'already_joined') return 'اکانت از قبل عضو بوده است.';
    if (item.status === 'flood_wait') return 'تلگرام برای این عملیات محدودیت زمانی FloodWait داده؛ بعد از پایان زمان انتظار باید دوباره تست شود.';
    return '';
  }

  private compactImportCounts(results: LinkImportResult[], key: 'status' | 'type'): Array<{ name: string; count: number }> {
    const counts = new Map<string, number>();
    for (const item of results) {
      const value = String(item[key] || 'unknown');
      counts.set(value, (counts.get(value) || 0) + 1);
    }
    return Array.from(counts.entries())
      .sort((a, b) => a[0].localeCompare(b[0]))
      .map(([name, count]) => ({ name, count }));
  }

  private async buildLinkImportWorkbook(payload: LinkImportPayload): Promise<Buffer> {
    const results = Array.isArray(payload.results) ? payload.results : [];
    const workbook = new ExcelJS.Workbook();
    workbook.creator = 'telegram-search-bot';
    workbook.created = new Date();

    const addRowsSheet = (name: string, columns: Partial<ExcelJS.Column>[], rows: Record<string, any>[]) => {
      const sheet = workbook.addWorksheet(name);
      sheet.columns = columns;
      sheet.addRows(rows);
      sheet.views = [{ state: 'frozen', ySplit: 1 }];
      sheet.getRow(1).font = { bold: true };
      sheet.autoFilter = {
        from: { row: 1, column: 1 },
        to: { row: Math.max(1, rows.length + 1), column: columns.length }
      };
      for (const column of sheet.columns) {
        let width = Number(column.width || 12);
        column.eachCell?.({ includeEmpty: false }, (cell) => {
          width = Math.min(Math.max(width, String(cell.value || '').length + 2), 80);
        });
        column.width = width;
      }
      return sheet;
    };

    const statusCounts = this.compactImportCounts(results, 'status');
    const typeCounts = this.compactImportCounts(results, 'type');
    const errorCounts = new Map<string, number>();
    for (const item of results) {
      if (!item.error) continue;
      errorCounts.set(item.error, (errorCounts.get(item.error) || 0) + 1);
    }

    const botRows = results
      .filter((item) => item.type === 'bot')
      .map((item) => ({
        section: 'bot_links',
        title: item.title || item.username || item.chatKey || '',
        chatKey: item.chatKey || item.username || '',
        type: item.type || '',
        inviteLink: item.link || item.inviteLink || '',
        messageLinksCount: '',
        messageLinks: ''
      }));

    const grouped = new Map<string, {
      title: string;
      chatKey: string;
      type: string;
      inviteLink: string;
      messageLinks: string[];
    }>();
    const ensureGroup = (item: LinkImportResult) => {
      const key = item.chatKey || item.inviteLink || item.username || item.link || 'unknown';
      const current = grouped.get(key) || {
        title: item.title || item.username || item.chatKey || '',
        chatKey: item.chatKey || item.username || '',
        type: item.type || '',
        inviteLink: item.inviteLink || '',
        messageLinks: []
      };
      if (!current.title && (item.title || item.username)) current.title = item.title || item.username || '';
      if (!current.chatKey && (item.chatKey || item.username)) current.chatKey = item.chatKey || item.username || '';
      if (!current.inviteLink && item.inviteLink) current.inviteLink = item.inviteLink;
      if (!current.type && item.type) current.type = item.type;
      grouped.set(key, current);
      return current;
    };
    for (const item of results) {
      if (item.type === 'bot') continue;
      const isMessage = item.type === 'public_message' || item.type === 'private_message';
      const isChat = item.type === 'public_chat' || item.type === 'private_chat' || item.type === 'invite';
      if (!isMessage && !isChat) continue;
      const group = ensureGroup(item);
      if (isMessage && item.link && !group.messageLinks.includes(item.link)) {
        group.messageLinks.push(item.link);
      }
    }
    const groupedRows = [
      ...botRows,
      ...Array.from(grouped.values())
        .sort((a, b) => (a.title || a.chatKey || a.inviteLink).localeCompare(b.title || b.chatKey || b.inviteLink))
        .map((item) => ({
          section: 'chat_or_group',
          title: item.title,
          chatKey: item.chatKey,
          type: item.type,
          inviteLink: item.inviteLink,
          messageLinksCount: item.messageLinks.length,
          messageLinks: item.messageLinks.join('\n')
        }))
    ];

    const groupedSheet = addRowsSheet('grouped_output', [
      { header: 'section', key: 'section', width: 16 },
      { header: 'title', key: 'title', width: 32 },
      { header: 'chatKey', key: 'chatKey', width: 28 },
      { header: 'type', key: 'type', width: 18 },
      { header: 'inviteLink', key: 'inviteLink', width: 60 },
      { header: 'messageLinksCount', key: 'messageLinksCount', width: 20 },
      { header: 'messageLinks', key: 'messageLinks', width: 90 }
    ], groupedRows);
    groupedSheet.getColumn('messageLinks').alignment = { wrapText: true, vertical: 'top' };

    addRowsSheet('summary', [
      { header: 'metric', key: 'metric', width: 28 },
      { header: 'value', key: 'value', width: 18 },
      { header: 'note', key: 'note', width: 70 }
    ], [
      { metric: 'generatedAt', value: payload.generatedAt || '', note: '' },
      { metric: 'inputLinks', value: payload.inputLinks ?? results.length, note: 'لینک‌های یکتای خوانده شده از فایل ورودی' },
      { metric: 'results', value: results.length, note: 'تعداد ردیف‌های پردازش شده' },
      { metric: 'extractedLinks', value: results.reduce((sum, item) => sum + (item.extractedLinks?.length || 0), 0), note: 'لینک‌های پیدا شده داخل پاسخ بات‌ها' },
      { metric: 'errors', value: results.filter((item) => item.error).length, note: 'ردیف‌هایی که خطای فنی یا تلگرامی گرفته‌اند' },
      ...statusCounts.map((item) => ({ metric: 'status:' + item.name, value: item.count, note: '' })),
      ...typeCounts.map((item) => ({ metric: 'type:' + item.name, value: item.count, note: '' }))
    ]);

    addRowsSheet('results', [
      { header: 'row', key: 'row', width: 8 },
      { header: 'link', key: 'link', width: 55 },
      { header: 'type', key: 'type', width: 18 },
      { header: 'status', key: 'status', width: 18 },
      { header: 'chatId', key: 'chatId', width: 12 },
      { header: 'chatKey', key: 'chatKey', width: 26 },
      { header: 'username', key: 'username', width: 24 },
      { header: 'title', key: 'title', width: 30 },
      { header: 'inviteLink', key: 'inviteLink', width: 55 },
      { header: 'extractedLinksCount', key: 'extractedLinksCount', width: 20 },
      { header: 'reason', key: 'reason', width: 70 },
      { header: 'error', key: 'error', width: 70 }
    ], results.map((item, index) => ({
      row: index + 1,
      link: item.link || '',
      type: item.type || '',
      status: item.status || '',
      chatId: item.chatId || '',
      chatKey: item.chatKey || '',
      username: item.username || '',
      title: item.title || '',
      inviteLink: item.inviteLink || '',
      extractedLinksCount: item.extractedLinks?.length || 0,
      reason: this.linkImportReason(item),
      error: item.error || ''
    })));

    addRowsSheet('errors', [
      { header: 'error', key: 'error', width: 90 },
      { header: 'count', key: 'count', width: 12 }
    ], Array.from(errorCounts.entries())
      .sort((a, b) => b[1] - a[1])
      .map(([error, count]) => ({ error, count })));

    addRowsSheet('extracted_links', [
      { header: 'sourceLink', key: 'sourceLink', width: 55 },
      { header: 'sourceType', key: 'sourceType', width: 18 },
      { header: 'sourceStatus', key: 'sourceStatus', width: 18 },
      { header: 'extractedLink', key: 'extractedLink', width: 55 }
    ], results.flatMap((item) => (item.extractedLinks || []).map((link) => ({
      sourceLink: item.link || '',
      sourceType: item.type || '',
      sourceStatus: item.status || '',
      extractedLink: link
    }))));

    return Buffer.from(await workbook.xlsx.writeBuffer());
  }

  private summarizeImportLinks(stdout: string): string {
    const payload = this.parseImportLinksPayload(stdout);
    const results = Array.isArray(payload.results) ? payload.results : [];
    const statusCounts = new Map<string, number>();
    const typeCounts = new Map<string, number>();
    let nestedLinks = 0;
    let errors = 0;
    for (const item of results) {
      const status = item.status || 'unknown';
      const type = item.type || 'unknown';
      statusCounts.set(status, (statusCounts.get(status) || 0) + 1);
      typeCounts.set(type, (typeCounts.get(type) || 0) + 1);
      nestedLinks += Array.isArray(item.extractedLinks) ? item.extractedLinks.length : 0;
      if (item.error) errors += 1;
    }

    const compactCounts = (counts: Map<string, number>) =>
      Array.from(counts.entries())
        .sort((a, b) => a[0].localeCompare(b[0]))
        .map(([key, value]) => `${key}: ${value}`)
        .join('\\n');

    return [
      payload.complete === false
        ? 'پردازش لینک‌ها با خروجی نیمه‌تمام متوقف شد ⚠️'
        : 'پردازش لینک‌ها تمام شد ✅',
      `لینک‌های ورودی: ${payload.inputLinks ?? results.length}`,
      `لینک‌های پردازش‌شده: ${payload.processedInputLinks ?? results.length}`,
      `نتیجه‌های ذخیره‌شده: ${results.length}`,
      `لینک‌های استخراج‌شده از بات‌ها: ${nestedLinks}`,
      `خطاها: ${errors}`,
      payload.complete === false && payload.stopReason ? `وضعیت batch: نیمه‌تمام (${payload.stopReason})` : '',
      '',
      'وضعیت‌ها:',
      compactCounts(statusCounts) || '-',
      '',
      'نوع لینک‌ها:',
      compactCounts(typeCounts) || '-'
    ].join('\\n');
  }

  private async handleLinkImportFile(ctx: any) {
    return this.enqueueImportDocument(ctx, 'links');
  }

  private async handleLinkImportText(ctx: any, text: string) {
    const chatId = ctx.chat?.id as number | undefined;
    if (!chatId) return;

    if (this.runningChats.has(chatId)) {
      return ctx.reply('یک پردازش هنوز در حال اجراست؛ لطفاً چند لحظه صبر کن.', this.mainMenuKeyboard);
    }

    if (this.isLinkImportFinishText(text)) {
      const collectedText = (this.linkImportTextBuffers.get(chatId) || []).join('\n');
      if (!collectedText) {
        return ctx.reply('هنوز لینکی جمع نشده؛ لینک‌ها را بفرست یا فایل xlsx بده.', this.mainMenuKeyboard);
      }
      return this.processBufferedLinkImportText(ctx, collectedText);
    }

    const linkCount = this.countTelegramLinks(text);
    if (!linkCount) {
      return ctx.reply('این پیام لینک t.me نداشت. لینک‌ها را بفرست و وقتی تمام شد بنویس «تمام».', this.mainMenuKeyboard);
    }

    const buffer = this.linkImportTextBuffers.get(chatId) || [];
    buffer.push(text);
    this.linkImportTextBuffers.set(chatId, buffer);
    const totalLinks = this.countTelegramLinks(buffer.join('\n'));
    return ctx.reply(
      `دریافت شد؛ این پیام ${linkCount} لینک داشت و تا الان حدود ${totalLinks} لینک جمع شده. وقتی همه پیام‌ها را فرستادی بنویس «تمام» یا «پردازش».`,
      this.mainMenuKeyboard
    );
  }

  private isLinkImportFinishText(text: string): boolean {
    return /^(?:تمام|تموم|پایان|پردازش|شروع پردازش|انجام بده|done|process)$/i.test(text.trim());
  }

  private countTelegramLinks(text: string): number {
    return (text.match(/(?:https?:\/\/)?(?:t|telegram)\.me\/[^\s<>)\]]+/gi) || []).length;
  }

  private async processBufferedLinkImportText(ctx: any, text: string) {
    const chatId = ctx.chat?.id as number | undefined;
    if (!chatId) return;
    const id = this.importQueue.createJob('links', chatId, { text: true, joinInvites: true, joinPublic: true, startBots: true }, 'staging');
    const directory = join(this.importRoot, id);
    try {
      await mkdir(directory, { recursive: true, mode: 0o700 });
      const input = join(directory, 'input.txt');
      await writeFile(input + '.part', text, { encoding: 'utf8', mode: 0o600 });
      await rename(input + '.part', input);
      this.importQueue.activateIngestion(id);
      await ctx.reply(`متن لینک‌ها در صف پایدار ثبت شد.\nشناسه: ${id}\nوضعیت: /imports`, this.mainMenuKeyboard);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.importQueue.db.prepare("UPDATE jobs SET state='failed',error=? WHERE id=?").run(message.slice(0, 1000), id);
      await this.bot.telegram.sendMessage(chatId, `ثبت متن لینک‌ها ناموفق بود.\nجزئیات فنی: ${message.slice(0, 500)}`, this.mainMenuKeyboard);
    } finally {
      this.pendingInputMode.delete(chatId);
      this.linkImportTextBuffers.delete(chatId);
      this.runningChats.delete(chatId);
    }
  }

  private async runLinkImport(ctx: any, tmpDir: string, inputArgs: string[]) {
    const chatId = ctx.chat?.id as number | undefined;
    if (!chatId) return;

    const outputPath = join(tmpDir, 'telegram-link-import-result.json');
    const timeout = Math.max(
      60000,
      Number(this.config.get<number>('linkImportTimeoutMs') || 600000)
    );
    const childMaxRuntimeMs = Math.max(30000, timeout - 60000);
    let stdout = '';
    let stderr = '';
    try {
      const result = await execFileAsync(
        'npm',
        [
          'run',
          'telegram:import-links',
          '--',
          ...inputArgs,
          '--joinInvites',
          'true',
          '--joinPublic',
          'true',
          '--startBots',
          'true',
          '--maxRuntimeMs',
          String(childMaxRuntimeMs),
          '--out',
          outputPath
        ],
        {
          cwd: process.cwd(),
          timeout,
          maxBuffer: 20 * 1024 * 1024
        }
      );
      stdout = result.stdout;
      stderr = result.stderr;
    } catch (err) {
      const execError = err as LinkImportExecError;
      const stdoutText = String(execError.stdout || '').trim();
      const stderrText = String(execError.stderr || '').trim();
      const details = [
        execError.killed ? `timeout after ${timeout}ms` : '',
        execError.code !== undefined ? `exit code ${execError.code}` : '',
        execError.signal ? `signal ${execError.signal}` : '',
        stderrText ? `stderr: ${stderrText.slice(0, 2000)}` : '',
        stdoutText ? `stdout: ${stdoutText.slice(0, 2000)}` : ''
      ].filter(Boolean).join('\n');
      this.logger.error('Telegram link import command failed', execError.stack || execError.message, {
        cwd: process.cwd(),
        timeoutMs: timeout,
        outputPath,
        details
      });
      throw new Error(details ? `${execError.message}\n${details}` : execError.message);
    }

    const resultJson = await readFile(outputPath, 'utf8').catch(() => stdout);
    const summary = this.summarizeImportLinks(resultJson || stdout);
    const workbookBuffer = await this.buildLinkImportWorkbook(this.parseImportLinksPayload(resultJson || stdout));
    await this.bot.telegram.sendDocument(chatId, {
      source: workbookBuffer,
      filename: `telegram-link-import-result-${Date.now()}.xlsx`
    } as any);
    await this.bot.telegram.sendMessage(
      chatId,
      stderr?.trim()
        ? `${summary}\n\nهشدار فنی:\n${stderr.trim().slice(0, 700)}`
        : summary,
      this.mainMenuKeyboard
    );
  }

  private splitTextIntoChunks(text: string): string[] {
    const lines = text.split('\n');
    const chunks: string[] = [];
    let current = '';

    const pushCurrent = () => {
      if (current) chunks.push(current);
      current = '';
    };

    for (const line of lines) {
      const candidate = current ? `${current}\n${line}` : line;
      if (candidate.length <= this.maxMessageLen) {
        current = candidate;
        continue;
      }

      if (current) pushCurrent();

      if (line.length <= this.maxMessageLen) {
        current = line;
        continue;
      }

      for (let i = 0; i < line.length; i += this.maxMessageLen) {
        const part = line.slice(i, i + this.maxMessageLen);
        if (part.length === this.maxMessageLen && i + this.maxMessageLen < line.length) {
          chunks.push(part);
        } else {
          current = part;
        }
      }
    }

    if (current) pushCurrent();
    return chunks.length ? chunks : [text];
  }

  private async sendInChunks(
    chatId: number,
    text: string,
    opts: Record<string, unknown> = {},
    attachOptionsToLastChunk = false
  ) {
    const chunks = this.splitTextIntoChunks(text);
    for (let i = 0; i < chunks.length; i += 1) {
      const shouldAttachOpts = !attachOptionsToLastChunk || i === chunks.length - 1;
      await this.bot.telegram.sendMessage(chatId, chunks[i], shouldAttachOpts ? opts : undefined);
    }
  }

  private safeSlice(str: string, n: number) {
    return Array.from(str).slice(0, n).join('');
  }

  private async sendPage(
    searchId: string,
    source: ResultSource,
    pageIdx: number,
    chatId: number,
    messageId?: number
  ) {
    const cachedLinks = this.getInMemoryLinks(searchId);
    let doc: SearchEntity | null = null;
    const numericId = this.toNumericSearchId(searchId);
    if (numericId !== null) {
      try {
        doc = await this.searchRepo.findOne({ where: { id: numericId } });
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Search row read failed; trying in-memory cache', { searchId, error: message });
      }
    }

    const dbLinks = this.parseJsonStringArray(doc?.results_links);
    let storedLinks: string[] = [];
    if (!cachedLinks.length) {
      try {
        storedLinks = await this.redisStore.getClientLinks(searchId);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Redis store getClientLinks failed', { searchId, error: message });
      }
      if (!storedLinks.length && numericId !== null) {
        try {
          storedLinks = await this.searchService.getSearchLinksBySearchId(numericId);
        } catch (err) {
          const message = err instanceof Error ? err.message : String(err);
          this.logger.warn('Search link table fallback failed', { searchId, error: message });
        }
      }
    }
    const bestLinks = cachedLinks.length ? cachedLinks : (storedLinks.length ? storedLinks : dbLinks);
    if (!cachedLinks.length && bestLinks.length) {
      this.setInMemoryLinks(searchId, bestLinks);
    }

    const items = source === 'web'
      ? doc?.results_web || []
      : source === 'telegram'
        ? doc?.results_telegram || []
        : bestLinks;
    const dbMessageGroups = source === 'links' && numericId !== null
      ? await this.searchService.getMessageGroupsBySearchId(numericId, doc?.keyword)
      : [];
    let displayMessageGroups: SearchMessageGroup[] = [];
    if (source === 'links') {
      displayMessageGroups = this.prepareMessageGroups(dbMessageGroups);
      if (!displayMessageGroups.length) {
        const resolvedCatalog = await this.isResolvedCatalogTitle(doc?.keyword, searchId);
        if (!resolvedCatalog) {
          const rawGroups = new Map<string, SearchMessageGroup>();
          for (const rawLink of items as string[]) {
            const raw = String(rawLink || '').trim();
            const parsed = this.parseMessageLink(raw);
            if (!parsed) continue;
            const group = rawGroups.get(parsed.channelId) || {
              uid: parsed.channelId,
              title: parsed.channelId,
              inviteLink: '',
              messageLinks: []
            };
            if (!group.messageLinks.includes(raw)) group.messageLinks.push(raw);
            rawGroups.set(parsed.channelId, group);
          }
          displayMessageGroups = this.prepareMessageGroups(Array.from(rawGroups.values()));
        }
      }
    }
    const pageSize = source === 'web'
      ? Number(this.config.get<number>('webPageSize') || 10)
      : source === 'telegram'
        ? Number(this.config.get<number>('tgPageSize') || 5)
        : Number(this.config.get<number>('linksPageSize') || 50);
    const itemCount = source === 'links'
      ? displayMessageGroups.length
      : items.length;
    if (!itemCount) {
      if (!messageId) {
        await this.bot.telegram.sendMessage(
          chatId,
          source === 'links'
            ? 'برای این جستجو لینک پیام قابل نمایش پیدا نشد.'
            : 'نتیجه‌ای برای این صفحه در حافظه نیست.'
        );
      }
      return;
    }
    const totalPages = Math.ceil(itemCount / pageSize);
    if (totalPages <= 0) return;
    const safePageIdx = Math.min(Math.max(pageIdx, 0), totalPages - 1);

    const sourceItems = source === 'links' ? displayMessageGroups : items;
    const slice = sourceItems.slice(safePageIdx * pageSize, (safePageIdx + 1) * pageSize);
    let text = source === 'web'
      ? `نتایج وب، صفحه ${safePageIdx + 1} از ${totalPages}:\n\n`
      : source === 'telegram'
        ? `نتایج تلگرام، صفحه ${safePageIdx + 1} از ${totalPages}:\n\n`
        : '';

    if (source === 'web') {
      text += slice
        .map((r: any, i: number) => `${safePageIdx * pageSize + i + 1}. ${r.title}\n${r.url}`)
        .join('\n\n');
    } else if (source === 'telegram') {
      for (const chatEntry of slice as any[]) {
        text += `[${chatEntry.category.toUpperCase()}] @${chatEntry.username}\n`;
        text += `Title: ${chatEntry.title}\n`;
        if (chatEntry.messages.length) {
          for (const m of chatEntry.messages) {
            text += `• ${this.safeSlice(m.text, 40)}…\n  ${m.url}\n`;
          }
        } else {
          text += `🔗 https://t.me/${chatEntry.username}\n`;
        }
        text += '\n';
      }
    } else {
      if ((slice as SearchMessageGroup[]).length) {
        text += this.formatSearchMessageGroups('', slice as SearchMessageGroup[]);
      }
    }

    const prevBtn = safePageIdx > 0
      ? { text: 'قبلی ◀️', callback_data: `pg:${searchId}:${source}:${safePageIdx - 1}` }
      : { text: ' ', callback_data: 'nop' };
    const nextBtn = safePageIdx < totalPages - 1
      ? { text: 'بعدی ▶️', callback_data: `pg:${searchId}:${source}:${safePageIdx + 1}` }
      : { text: ' ', callback_data: 'nop' };

    const opts = { reply_markup: { inline_keyboard: [[prevBtn, nextBtn]] } };

    if (messageId) {
      try {
        await this.bot.telegram.editMessageText(chatId, messageId, undefined, text, opts);
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Failed to edit pagination message', { searchId, source, message });
        await this.bot.telegram.sendMessage(chatId, text, opts);
      }
    } else if (text.length <= this.maxMessageLen) {
      await this.bot.telegram.sendMessage(chatId, text, opts);
    } else {
      await this.sendInChunks(chatId, text, opts, true);
    }
  }
}
