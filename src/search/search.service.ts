import { Injectable } from '@nestjs/common';
import { AsyncLocalStorage } from 'node:async_hooks';

interface DurableRetryContext {
  service: SearchService;
  active: boolean;
  failure?: unknown;
  operationKey?: string;
}

const durableRetryContext = new AsyncLocalStorage<DurableRetryContext>();

// Simple rate limiter to avoid Telegram flood waits
class RateLimiter {
  private lastRequestAt = 0;
  private forcedInterval = 0;
  constructor(private readonly minIntervalMs: number) {}
  updateInterval(ms: number): void {
    this.forcedInterval = ms;
  }
  async wait(): Promise<void> {
    const now = Date.now();
    const effective = Math.max(this.minIntervalMs, this.forcedInterval);
    const elapsed = now - this.lastRequestAt;
    if (elapsed < effective) {
      await new Promise((resolve) => setTimeout(resolve, effective - elapsed));
    }
    this.lastRequestAt = Date.now();
    this.forcedInterval = 0;
  }
}
import { TelegramClient, Api } from 'telegram';
import { StringSession } from 'telegram/sessions';
import { ConfigService } from '@nestjs/config';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { createHash, randomBytes } from 'crypto';
import { LoggerService } from '../common/logger.service';
import { CrawlStepEntity } from '../entities/crawl-step.entity';
import { ChannelMatchEntity } from '../entities/channel-match.entity';
import { SearchLinkEntity } from '../entities/search-link.entity';
import { RedisStoreService, StoredChannelType, StoreMatchInput } from '../storage/redis-store.service';
import { ChannelPoolService, DEFAULT_CHANNEL_POOL_REQUEST_LIMIT, DEFAULT_CHANNEL_POOL_MAX_CHANNELS } from './channel-pool.service';
import type { PoolScanMessage } from './channel-pool.service';
import { TrendingService } from './trending.service';
import { isPromoTelegramLink } from './trending';
import { evaluateTitleSpecificity } from '../catalog/title-specificity';
import {
  INCREMENTAL_POOL_MAX_CHANNELS,
  INCREMENTAL_POOL_MAX_REQUESTS,
  decideIncrementalCache
} from './incremental-search';
import {
  CatalogSearchPlan,
  CatalogWikiFallbackInfo,
  buildCatalogSearchPlan,
  buildUnresolvedCatalogSearchPlan,
  catalogMatchFieldsFromMediaMetadata,
  catalogMatchScore,
  catalogMatchScoreForFields
} from './catalog-search-plan';
export { catalogMatchScore } from './catalog-search-plan';

export interface CrawlResolvedWorkDto {
  id?: number | string | null;
  qid?: string | null;
  title_fa?: string | null;
  title_en?: string | null;
  kind?: string | null;
  is_animation?: boolean | null;
  year?: number | null;
}

export interface CrawlAlternativeDto {
  title_fa?: string | null;
  title_en?: string | null;
  year?: number | null;
  kind?: string | null;
}

export interface KeywordCrawlResultDto {
  seedPublics: string[];
  links: string[];
  clientLinks: string[];
  invites: string[];
  chatsProcessed: number;
  messagesStored: number;
  iterations: number;
  resolutionStatus?: 'resolved' | 'ambiguous' | 'unresolved';
  resolutionCacheHit?: boolean;
  resolutionSource?: 'resolution-cache' | 'resolver' | 'wikipedia';
  wikiFallback?: CatalogWikiFallbackInfo;
  resolvedWork?: CrawlResolvedWorkDto | null;
  ambiguousOptions?: CrawlAlternativeDto[];
  matchedAlias?: string | null;
  poolChannelsScanned?: number;
  poolRequests?: number;
  poolTotalRequests?: number;
  poolRawCandidates?: number;
  poolDiagnostics?: Array<{
    peerId: string;
    channel: string;
    seed: string;
    rawCandidates: number;
    verifiedMatches: number;
    guardRejected?: number;
    markerRejected?: number;
    error?: string;
  }>;
  verifiedMatches?: number;
  guardRejected?: number;
  markerRejected?: number;
  incrementalCacheUsed?: boolean;
  cachedMatches?: number;
  refreshedMatches?: number;
  promotedAliases?: number;
}

interface ChannelMatchTableMeta {
  tableName: string;
  tableRef: string;
  columnsByLower: Map<string, string>;
}

interface SearchLinkTableMeta {
  tableName: string;
  tableRef: string;
  columnsByLower: Map<string, string>;
}

interface FrontierChatState {
  chat: Api.TypeChat;
  discoveredViaLink?: string;
  discoveredFromMessageLink?: string;
  discoveredFromChannel?: string;
}

type ParsedTargetKind = 'invite' | 'bot' | 'public_chat' | 'public_message' | 'private_message' | 'private_chat';

interface ParsedTargetLink {
  kind: ParsedTargetKind;
  canonical: string;
  botLink?: string;
  username?: string;
  botStartParam?: string;
  privateChannelId?: string;
  messageId?: number;
}

interface CrawlRunOptions {
  abortSignal?: AbortSignal;
  quick?: boolean;
}

interface MessageMediaMetadata extends Record<string, unknown> {
  type?: string;
  mimeType?: string;
  size?: number;
  fileName?: string;
  duration?: number;
  width?: number;
  height?: number;
  title?: string;
  performer?: string;
  voice?: boolean;
  roundMessage?: boolean;
  supportsStreaming?: boolean;
}

@Injectable()
export class SearchService {
  /** Opt-in durable attempt boundary; callers schedule retries, not this method. */
  public async withDurableRetry<T>(fn: () => Promise<T>, operationKey?: string): Promise<T> {
    const context: DurableRetryContext = { service: this, active: true, operationKey };
    return durableRetryContext.run(context, async () => {
      try {
        return await fn();
      } finally {
        context.active = false;
        // Preserve the original RPC object (including FLOOD_WAIT .seconds),
        // even when a lower layer swallowed or replaced the exception.
        if (context.failure !== undefined) throw context.failure;
      }
    });
  }

  private captureDurableRetryFailure(context: DurableRetryContext | undefined, error: unknown): void {
    if (!context?.active || context.service !== this) return;
    const rpc = error as { code?: unknown; seconds?: unknown; message?: unknown; errorMessage?: unknown } | null;
    const message = `${rpc?.message || ''} ${rpc?.errorMessage || ''} ${rpc?.code || ''}`;
    const transient = rpc?.code === 420 || rpc?.code === 500 || rpc?.code === 503 ||
      /FLOOD[_ ](?:WAIT|PREMIUM_WAIT)|timeout|timed out|ETIMEDOUT|ECONNRESET|ECONNREFUSED|EPIPE|EAI_AGAIN|ENETUNREACH|network|disconnected|connection.*(?:closed|lost)/i.test(message);
    if (transient && context.failure === undefined) context.failure = error;
  }

  private rethrowDurableFailure(error: unknown): void {
    const context = durableRetryContext.getStore();
    this.captureDurableRetryFailure(context, error);
    if (context?.active && context.service === this && context.failure !== undefined) throw context.failure;
  }

  private readonly client: TelegramClient;
  private readonly apiRateLimiter: RateLimiter;
  private readonly inputPeerCache = new Map<string, Promise<Api.TypeInputPeer>>();
  private readonly historyPageCache = new Map<string, { createdAt: number; messages: Api.Message[] }>();
  private readonly chatBioLinksCache = new Map<string, Promise<string[]>>();
  private readonly historyCacheMaxPages: number;
  private sessionLoaded = false;
  private sessionInitPromise: Promise<void> | null = null;
  private channelMatchSchemaMode: 'unknown' | 'extended' | 'legacy' = 'unknown';
  private channelMatchTableMeta: ChannelMatchTableMeta | null = null;
  private searchLinkTableMeta: SearchLinkTableMeta | null = null;
  private readonly searchPlans = new Map<string, CatalogSearchPlan>();

  constructor(
    private readonly config: ConfigService,
    private readonly logger: LoggerService,
    private readonly redisStore: RedisStoreService,
    private readonly channelPoolService: ChannelPoolService,
    private readonly trendingService: TrendingService,
    @InjectRepository(CrawlStepEntity)
    private readonly crawlStepRepo: Repository<CrawlStepEntity>,
    @InjectRepository(ChannelMatchEntity)
    private readonly channelRepo: Repository<ChannelMatchEntity>,
    @InjectRepository(SearchLinkEntity)
    private readonly searchLinkRepo: Repository<SearchLinkEntity>
  ) {
    // Rate limiter: minimum interval between Telegram API calls to avoid flood waits
    const rateLimitIntervalMs = Math.max(200, Number(this.config.get<number>('crawlRateLimitMs') || 2000));
    this.apiRateLimiter = new RateLimiter(rateLimitIntervalMs);
    this.historyCacheMaxPages = Math.max(
      0,
      Number(this.config.get<number>('crawlHistoryCacheMaxPages') || 500)
    );

    const proxyUrl = process.env.SOCKS_PROXY;
    const proxy = proxyUrl
      ? { ip: '127.0.0.1', port: 10808, socksType: 5 as 5 }
      : undefined;

    this.client = new TelegramClient(
      new StringSession(this.config.get<string>('sessionString') || ''),
      Number(this.config.get<number>('apiId')),
      this.config.get<string>('apiHash') || '',
      {
        connectionRetries: 5,
        ...(proxy ? { proxy } : {})
      }
    );
  }

  private async initUserClient() {
    if (this.sessionLoaded) return;
    if (this.sessionInitPromise) {
      await this.sessionInitPromise;
      return;
    }

    this.sessionInitPromise = (async () => {
      const initTimeoutMs = Math.max(5000, Number(this.config.get<number>('mtprotoInitTimeoutMs') || 30000));
      this.logger.log('Initializing GramJS client', {
        timeoutMs: initTimeoutMs,
        proxyEnabled: Boolean(process.env.SOCKS_PROXY)
      });
      const apiId = Number(this.config.get<number>('apiId'));
      const apiHash = this.config.get<string>('apiHash') || '';
      const sessionString = this.config.get<string>('sessionString') || '';
      if (!apiId || !apiHash || !sessionString) {
        throw new Error(
          'Missing API_ID / API_HASH / SESSION_STRING in environment. Production must use a pre-generated SESSION_STRING.'
        );
      }

      try {
        await this.invokeWithTimeout(this.client.connect(), initTimeoutMs, 'mtproto_connect');
        const isAuthorized = await this.invokeWithTimeout(
          this.client.checkAuthorization(),
          initTimeoutMs,
          'mtproto_check_authorization'
        );
        if (!isAuthorized) {
          throw new Error(
            'SESSION_STRING is not authorized. Generate a valid user session string and set SESSION_STRING.'
          );
        }
      } catch (err) {
      this.rethrowDurableFailure(err);
        const errAny = err as any;
        if (errAny?.code === 420 && typeof errAny?.seconds === 'number') {
          throw new Error(
            `Telegram flood wait (${errAny.seconds}s) during auth. Avoid repeated auth attempts and use a valid persistent SESSION_STRING.`
          );
        }
        if (err instanceof Error && /timeout after/i.test(err.message)) {
          throw new Error(
            `MTProto init timeout after ${initTimeoutMs}ms. If this host cannot reach Telegram MTProto directly, configure SOCKS_PROXY.`
          );
        }
        throw err;
      }

      this.sessionLoaded = true;
      this.logger.log('MTProto client started');
    })();

    try {
      await this.sessionInitPromise;
    } finally {
      this.sessionInitPromise = null;
    }
  }

  private extractLinksFromText(text: string): string[] {
    const tg = text.match(/(?<![A-Za-z0-9._-])(?:https?:\/\/)?(?:www\.)?(?:t|telegram)\.me\/[^\s)]+/gi) || [];
    const tgScheme = text.match(/(?<![A-Za-z0-9._-])tg:\/\/join\?invite=[^\s)]+/gi) || [];
    return [...tg, ...tgScheme].map((u) => (u.startsWith('http') || u.startsWith('tg://') ? u : `https://${u}`));
  }

  private extractLinksFromEntities(text: string, entities: any[]): string[] {
    const links: string[] = [];
    for (const ent of entities || []) {
      const type = ent._ || ent.className || ent.constructor?.name || '';
      if (ent.url && (type === 'messageEntityTextUrl' || type === 'MessageEntityTextUrl')) {
        if (this.isTelegramLink(ent.url)) links.push(ent.url);
      } else if (ent.url && this.isTelegramLink(ent.url)) {
        links.push(ent.url);
      } else if (type === 'messageEntityUrl' || type === 'MessageEntityUrl') {
        const slice = text.substring(ent.offset, ent.offset + ent.length);
        if (slice && this.isTelegramLink(slice)) links.push(slice);
      }
    }
    return links;
  }

  private extractLinksFromReplyMarkup(markup: any): string[] {
    const links: string[] = [];
    const rows = markup?.rows || markup?.inlineKeyboard?.rows || [];
    for (const row of rows) {
      const buttons = row?.buttons || row;
      for (const btn of buttons || []) {
        if (btn?.url && this.isTelegramLink(btn.url)) links.push(btn.url);
      }
    }
    return links;
  }

  private collectTelegramLinks(text: string, entities: any[], replyMarkup: any): string[] {
    const links = [
      ...this.extractLinksFromText(text),
      ...this.extractLinksFromEntities(text, entities || []),
      ...this.extractLinksFromReplyMarkup(replyMarkup)
    ];
    return Array.from(
      new Set(
        links
          .map((l) => {
            const parsed = this.parseTargetLink(l);
            if (!parsed) return null;
            if (parsed.kind === 'bot') return this.normalizeLink(l);
            return parsed.canonical;
          })
          .filter((l): l is string => Boolean(l))
      )
    );
  }

  private normalizeLink(link: string): string {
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

  private isInviteLink(link: string): boolean {
    return /(?<![A-Za-z0-9._-])(?:(?:t|telegram)\.me\/(?:\+|joinchat\/)|tg:\/\/join\?invite=)/i.test(link);
  }

  private isTelegramLink(link: string): boolean {
    return /(?<![A-Za-z0-9._-])(?:t|telegram)\.me\//i.test(link) || /^tg:\/\//i.test(link);
  }

  private parseInviteHash(link: string): string | null {
    const plus = link.match(/(?<![A-Za-z0-9._-])(?:t|telegram)\.me\/\+([A-Za-z0-9_-]+)/i);
    if (plus?.[1]) return plus[1];
    const joinchat = link.match(/(?<![A-Za-z0-9._-])(?:t|telegram)\.me\/joinchat\/([A-Za-z0-9_-]+)/i);
    if (joinchat?.[1]) return joinchat[1];
    const tg = link.match(/(?<![A-Za-z0-9._-])tg:\/\/join\?invite=([A-Za-z0-9_-]+)/i);
    if (tg?.[1]) return tg[1];
    return null;
  }

  private extractBotStartParam(link: string): string | undefined {
    try {
      const parsed = new URL(link);
      const start = parsed.searchParams.get('start');
      if (start) return start;
      const startGroup = parsed.searchParams.get('startgroup');
      if (startGroup) return startGroup;
      const startApp = parsed.searchParams.get('startapp');
      if (startApp) return startApp;
      return undefined;
    } catch (err) {
      this.rethrowDurableFailure(err);
      return undefined;
    }
  }

  private canonicalizeInviteLink(link: string): string | null {
    const hash = this.parseInviteHash(link);
    if (!hash) return null;
    return `https://t.me/+${hash}`;
  }

  private canonicalizeTelegramLink(link: string): string | null {
    const normalized = this.normalizeLink(link);
    if (!normalized || !this.isTelegramLink(normalized)) return null;

    if (this.isInviteLink(normalized)) {
      return this.canonicalizeInviteLink(normalized);
    }

    const username = this.extractUsernameFromLink(normalized);
    if (!username) return null;
    return this.normalizeLink(`https://t.me/${username}`);
  }

  private parseTargetLink(link: string): ParsedTargetLink | null {
    const normalized = this.normalizeLink(link);
    if (!normalized || !this.isTelegramLink(normalized)) return null;

    if (this.isInviteLink(normalized)) {
      const invite = this.canonicalizeInviteLink(normalized);
      return invite ? { kind: 'invite', canonical: invite } : null;
    }

    const privateMsgMatch = normalized.match(/^https:\/\/t\.me\/c\/(\d+)\/(\d+)(?:[/?#].*)?$/i);
    if (privateMsgMatch) {
      const messageId = Number.parseInt(privateMsgMatch[2], 10);
      if (!Number.isFinite(messageId) || messageId <= 0) return null;
      return {
        kind: 'private_message',
        canonical: `https://t.me/c/${privateMsgMatch[1]}/${messageId}`,
        privateChannelId: privateMsgMatch[1],
        messageId
      };
    }

    const privateChatMatch = normalized.match(/^https:\/\/t\.me\/c\/(\d+)\/?(?:[?#].*)?$/i);
    if (privateChatMatch) {
      return {
        kind: 'private_chat',
        canonical: `https://t.me/c/${privateChatMatch[1]}`,
        privateChannelId: privateChatMatch[1]
      };
    }

    const publicMsgMatch = normalized.match(/^https:\/\/t\.me\/(?:s\/)?([A-Za-z0-9_]+)\/(\d+)(?:[/?#].*)?$/i);
    if (publicMsgMatch) {
      const username = this.extractUsernameFromLink(`https://t.me/${publicMsgMatch[1]}`);
      if (!username) return null;
      const messageId = Number.parseInt(publicMsgMatch[2], 10);
      if (!Number.isFinite(messageId) || messageId <= 0) return null;
      return {
        kind: 'public_message',
        canonical: `https://t.me/${username}/${messageId}`,
        username,
        messageId
      };
    }

    const username = this.extractUsernameFromLink(normalized);
    if (!username) return null;
    const canonical = this.normalizeLink(`https://t.me/${username}`);
    if (/bot$/i.test(username)) {
      return {
        kind: 'bot',
        canonical,
        botLink: normalized,
        username,
        botStartParam: this.extractBotStartParam(normalized)
      };
    }
    return {
      kind: 'public_chat',
      canonical,
      username
    };
  }

  private getChatUsername(chat: Api.TypeChat): string | undefined {
    return 'username' in chat ? chat.username : undefined;
  }

  private getChatIdentityText(chat: Api.TypeChat): string {
    const chatAny = chat as any;
    const parts: string[] = [];
    const username = this.getChatUsername(chat);
    if (username) parts.push(username);
    if (typeof chatAny?.title === 'string' && chatAny.title.trim()) parts.push(chatAny.title.trim());
    if (typeof chatAny?.firstName === 'string' && chatAny.firstName.trim()) parts.push(chatAny.firstName.trim());
    if (typeof chatAny?.lastName === 'string' && chatAny.lastName.trim()) parts.push(chatAny.lastName.trim());

    const usernames = Array.isArray(chatAny?.usernames) ? chatAny.usernames : [];
    for (const item of usernames) {
      const uname = typeof item === 'string'
        ? item
        : typeof item?.username === 'string'
          ? item.username
          : '';
      if (uname.trim()) parts.push(uname.trim());
    }

    return parts.join(' ').trim();
  }

  private getChatTitle(chat: Api.TypeChat): string {
    const chatAny = chat as any;
    const title = typeof chatAny?.title === 'string' ? chatAny.title.trim() : '';
    if (title) return title;
    const firstName = typeof chatAny?.firstName === 'string' ? chatAny.firstName.trim() : '';
    const lastName = typeof chatAny?.lastName === 'string' ? chatAny.lastName.trim() : '';
    const fullName = [firstName, lastName].filter(Boolean).join(' ').trim();
    if (fullName) return fullName;
    const username = this.getChatUsername(chat);
    return username || '';
  }

  private getTelegramUidFromMessageLink(link: string): string {
    const privateMatch = link.match(/^https:\/\/t\.me\/c\/(\d+)\/\d+/i);
    if (privateMatch?.[1]) return privateMatch[1];
    const publicMatch = link.match(/^https:\/\/t\.me\/([A-Za-z0-9_]+)\/\d+/i);
    if (publicMatch?.[1]) return publicMatch[1];
    return '';
  }

  private chatIdentityContainsKeyword(chat: Api.TypeChat, keywordTermSets: string[][]): boolean {
    const text = this.getChatIdentityText(chat);
    if (!text) return false;
    return this.messageContainsAnyKeyword(text, keywordTermSets);
  }

  private classifyChatType(chat: Api.TypeChat): StoredChannelType {
    const chatAny = chat as any;
    const kind = String(chatAny?._ || '').toLowerCase();
    if (kind.includes('user') && chatAny?.bot) return 'bot';
    if (kind.includes('channel')) {
      return chatAny?.broadcast ? 'channel' : 'group';
    }
    if (kind.includes('chat')) return 'group';
    return 'unknown';
  }

  private buildChannelLink(chat: Api.TypeChat): string | undefined {
    const username = this.getChatUsername(chat);
    if (!username) return undefined;
    return this.normalizeLink(`https://t.me/${username}`);
  }

  private buildMessageLink(chat: Api.TypeChat, messageId: number): string | undefined {
    const username = this.getChatUsername(chat);
    if (username) {
      return this.normalizeLink(`https://t.me/${username}/${messageId}`);
    }

    const chatAny = chat as any;
    const numericId = Number(chatAny?.id || 0);
    if (!numericId) return undefined;
    const abs = Math.abs(numericId);
    const absStr = String(abs);
    const internal = absStr.startsWith('100') ? absStr.slice(3) : absStr;
    if (!internal) return undefined;
    return `https://t.me/c/${internal}/${messageId}`;
  }

  private getChatKey(chat: Api.TypeChat): string {
    const username = this.getChatUsername(chat);
    return username || String((chat as any).id || '');
  }

  private normalizeForSearch(text: string): string {
    return text
      .normalize('NFKC')
      .toLowerCase()
      .replace(/\u0640/g, '')
      .replace(/\p{Cf}+/gu, '')
      .replace(/[أإٱآ]/g, 'ا')
      .replace(/ة/g, 'ه')
      .replace(/ؤ/g, 'و')
      .replace(/ئ/g, 'ی')
      .replace(/[يى]/g, 'ی')
      .replace(/ك/g, 'ک')
      .replace(/\p{M}+/gu, '');
  }

  private levenshteinWithin(a: string, b: string, maxDistance: number): boolean {
    if (a === b) return true;
    if (maxDistance <= 0) return false;
    if (Math.abs(a.length - b.length) > maxDistance) return false;

    const bLen = b.length;
    let prev = new Array<number>(bLen + 1);
    for (let j = 0; j <= bLen; j += 1) prev[j] = j;

    for (let i = 1; i <= a.length; i += 1) {
      const curr = new Array<number>(bLen + 1);
      curr[0] = i;

      const from = Math.max(1, i - maxDistance);
      const to = Math.min(bLen, i + maxDistance);

      for (let j = 1; j < from; j += 1) curr[j] = maxDistance + 1;
      let rowMin = curr[0];

      for (let j = from; j <= to; j += 1) {
        const cost = a.charCodeAt(i - 1) === b.charCodeAt(j - 1) ? 0 : 1;
        const insertCost = curr[j - 1] + 1;
        const deleteCost = prev[j] + 1;
        const replaceCost = prev[j - 1] + cost;
        const best = Math.min(insertCost, deleteCost, replaceCost);
        curr[j] = best;
        if (best < rowMin) rowMin = best;
      }

      for (let j = to + 1; j <= bLen; j += 1) curr[j] = maxDistance + 1;
      if (rowMin > maxDistance) return false;
      prev = curr;
    }

    return prev[bLen] <= maxDistance;
  }

  private fuzzyTokenMatches(token: string, term: string, maxDistance: number): boolean {
    if (!token || !term || maxDistance <= 0) return false;

    const termLen = term.length;
    if (Math.abs(token.length - termLen) > maxDistance) return false;
    if (token.charAt(0) !== term.charAt(0)) return false;
    if (termLen >= 4 && token.charAt(token.length - 1) !== term.charAt(termLen - 1)) return false;
    return this.levenshteinWithin(token, term, maxDistance);
  }

  private normalizeKeywordTerms(keywordTerms: string[]): string[] {
    const normalized: string[] = [];
    for (const raw of keywordTerms || []) {
      if (raw === null || raw === undefined) continue;
      normalized.push(...this.tokenizeForSearch(String(raw)));
    }
    return normalized;
  }

  private tokenMatchesKeywordTerm(
    token: string,
    term: string,
    fuzzyEnabled: boolean,
    fuzzyMinLen: number,
    fuzzyMaxDistanceCfg: number
  ): 0 | 1 | 2 {
    if (!token || !term) return 0;
    if (token === term || token.startsWith(term)) return 2;
    if (term.length >= 5 && token.includes(term)) return 2;
    if (!fuzzyEnabled || term.length < fuzzyMinLen || fuzzyMaxDistanceCfg <= 0) return 0;

    const adaptiveDistance = Math.max(1, Math.floor(term.length * 0.25));
    const maxDistance = Math.min(fuzzyMaxDistanceCfg, adaptiveDistance);
    if (maxDistance <= 0) return 0;
    return this.fuzzyTokenMatches(token, term, maxDistance) ? 1 : 0;
  }

  private scoreTokenTerms(text: string, terms: string[]): number {
    if (!terms.length) return 0;
    const tokens = this.tokenizeForSearch(text).filter(Boolean);
    if (!tokens.length) return 0;

    const fuzzyEnabled = this.config?.get<boolean>('crawlFuzzyEnabled') !== false;
    const fuzzyMinLen = Math.max(1, Number(this.config?.get<number>('crawlFuzzyMinTermLength') ?? 4));
    const fuzzyMaxDistanceCfg = Math.max(0, Number(this.config?.get<number>('crawlFuzzyMaxDistance') ?? 1));
    const windowSize = 8;
    const unmatched = Number.NEGATIVE_INFINITY;
    const latestAny = new Array<number>(terms.length).fill(unmatched);
    const latestNonFuzzy = new Array<number>(terms.length).fill(unmatched);
    let hasProximityMatch = false;
    let hasNonFuzzyProximity = false;

    for (let index = 0; index < tokens.length; index += 1) {
      const token = tokens[index];
      for (let termIndex = 0; termIndex < terms.length; termIndex += 1) {
        const level = this.tokenMatchesKeywordTerm(
          token,
          terms[termIndex],
          fuzzyEnabled,
          fuzzyMinLen,
          fuzzyMaxDistanceCfg
        );
        if (level > 0) latestAny[termIndex] = index;
        if (level === 2) latestNonFuzzy[termIndex] = index;
      }
      const windowStart = index - windowSize + 1;
      if (latestAny.every((position) => position >= windowStart)) {
        hasProximityMatch = true;
        if (latestNonFuzzy.every((position) => position >= windowStart)) {
          hasNonFuzzyProximity = true;
          break;
        }
      }
    }

    if (!hasProximityMatch) return 0;

    if (terms.length >= 2 && terms.length <= windowSize && hasNonFuzzyProximity) {
      // The ordered token check is the boundary-preserving exact phrase comparison; fuzzy matching is applied only per token above.
      for (let start = 0; start + terms.length <= tokens.length; start += 1) {
        let sameOrderedTokens = true;
        for (let offset = 0; offset < terms.length; offset += 1) {
          if (tokens[start + offset] !== terms[offset]) {
            sameOrderedTokens = false;
            break;
          }
        }
        if (sameOrderedTokens) return 100;
      }
    }

    if (terms.length === 1) {
      return hasNonFuzzyProximity ? 30 : 50;
    }
    return hasNonFuzzyProximity ? 70 : 50;
  }

  private scoreMessageKeyword(text: string, tokenTerms: string[]): number {
    const terms = this.normalizeKeywordTerms(tokenTerms);
    if (!terms.length) return 0;
    const score = this.scoreTokenTerms(text, terms);
    if (score > 0) return score;
    return this.containsEmojiObfuscatedKeyword(text, terms) ? 50 : 0;
  }

  private hasEmojiLikeContent(text: string): boolean {
    return /[\p{Emoji_Presentation}\p{Extended_Pictographic}\uFE0F]/u.test(text);
  }

  private stripEmojiDecorations(text: string): string {
    return String(text || '')
      .replace(/[\p{Emoji_Presentation}\p{Extended_Pictographic}\uFE0F\u200D]/gu, ' ')
      .replace(/[\p{P}\p{S}]/gu, ' ')
      .replace(/\s+/g, ' ')
      .trim();
  }

  private extractDecoratedTitleFragments(text: string): string[] {
    return Array.from(text.matchAll(/[«"'“”‘’\[\(（【](.*?)[»"'“”‘’\]\)）】]/gs))
      .map((match) => String(match[1] || '').trim())
      .filter(Boolean);
  }

  private hasMediaTitleContext(text: string): boolean {
    const tokens = new Set(this.tokenizeForSearch(text));
    return [
      'سریال',
      'فیلم',
      'فصل',
      'قسمت',
      'دانلود',
      'لینک',
      'قرار',
      'اپیزود',
      'episode',
      'season',
      'series',
      'movie'
    ].some((token) => tokens.has(token));
  }

  private containsEmojiObfuscatedKeyword(text: string, keywordTerms: string[]): boolean {
    if (!this.config?.get<boolean>('crawlFuzzyEmojiWildcard')) return false;
    if (!this.hasEmojiLikeContent(text) || !this.hasMediaTitleContext(text)) return false;

    const compactKeyword = keywordTerms.join('');
    if (!keywordTerms.length || compactKeyword.length < 3) return false;

    const fragments = this.extractDecoratedTitleFragments(text);
    if (!fragments.length) return false;

    for (const inner of fragments) {
      const cleanedInner = this.stripEmojiDecorations(inner);
      if (!cleanedInner) continue;
      if (this.scoreTokenTerms(cleanedInner, keywordTerms) > 0) return true;
      if (this.hasEmojiLikeContent(inner)) {
        const compactInner = this.compactForSearch(cleanedInner);
        if (compactInner && compactInner === compactKeyword) return true;
      }
    }
    return false;
  }

  private tokenizeForSearch(text: string): string[] {
    return this.normalizeForSearch(text).match(/[\p{L}\p{N}]+/gu) || [];
  }

  private compactForSearch(text: string): string {
    return this.tokenizeForSearch(text).join('');
  }

  private splitKeywordTerms(keyword: string): string[] {
    const tokens = this.tokenizeForSearch(keyword).filter(Boolean);
    if (tokens.length) return tokens;
    const compact = this.compactForSearch(keyword);
    return compact ? [compact] : [];
  }

  private meaningfulKeywordTerms(keyword: string): string[] {
    const stopWords = new Set([
      'و',
      'یا',
      'با',
      'به',
      'از',
      'در',
      'را',
      'برای',
      'که',
      'این',
      'آن',
      'the',
      'and',
      'or',
      'with',
      'by',
      'for',
      'of',
      'in',
      'to'
    ]);
    return this.splitKeywordTerms(keyword).filter((token) => !stopWords.has(token));
  }

  private buildBoundedAliasTermSets(terms: string[]): string[][] {
    const aliasesByTerm: Record<string, string[]> = {
      گیت: ['git'],
      گیتهاب: ['github'],
      جادی: ['jadi']
    };
    let variants: string[][] = [terms];
    for (let i = 0; i < terms.length; i += 1) {
      const aliases = aliasesByTerm[terms[i]];
      if (!aliases?.length) continue;
      const additions = variants.flatMap((variant) =>
        aliases.map((alias) => {
          const next = variant.slice();
          next[i] = alias;
          return next;
        })
      );
      variants = [...variants, ...additions].slice(0, 12);
    }
    return variants.filter((variant, index) =>
      index > 0 && variant.some((term, termIndex) => term !== terms[termIndex])
    );
  }

  private buildFocusedPhraseSeedQueries(terms: string[]): string[] {
    if (terms.length < 3) return [];
    const out: string[] = [];
    const add = (parts: string[]) => {
      const query = parts.filter(Boolean).join(' ').trim();
      if (query) out.push(query);
    };

    for (let i = 0; i < terms.length - 1; i += 1) add(terms.slice(i, i + 2));
    for (let i = 0; i < terms.length - 2; i += 1) add(terms.slice(i, i + 3));

    const important = terms.filter((term) =>
      /[a-z]/i.test(term) || /\d/.test(term) || term.length >= 4
    );
    const tail = terms[terms.length - 1];
    for (const term of important) {
      if (term !== tail) add([term, tail]);
    }

    const normalized = out.map((query) => this.normalizeForSearch(query));
    return out.filter((query, index) => normalized.indexOf(normalized[index]) === index).slice(0, 10);
  }

  private buildAliasSeedQueries(query: string): string[] {
    const aliasByTerm: Record<string, string> = {
      گیتهاب: 'github',
      گیت: 'git',
      جادی: 'jadi'
    };
    const terms = this.meaningfulKeywordTerms(query);
    const replaced = terms.map((term) => aliasByTerm[term] || term).join(' ').trim();
    const normalized = terms.join(' ').trim();
    return replaced && replaced !== normalized ? [replaced] : [];
  }

  private addKeywordQuery(out: string[], seen: Set<string>, query: string): void {
    const normalized = query.replace(/\s+/g, ' ').trim();
    if (normalized.length < 2) return;
    const key = this.normalizeForSearch(normalized);
    if (seen.has(key)) return;
    seen.add(key);
    out.push(normalized);
  }

  private transliteratePersianToken(token: string): string {
    const map: Record<string, string> = {
      ا: 'a',
      ب: 'b',
      پ: 'p',
      ت: 't',
      ث: 's',
      ج: 'j',
      چ: 'ch',
      ح: 'h',
      خ: 'kh',
      د: 'd',
      ذ: 'z',
      ر: 'r',
      ز: 'z',
      ژ: 'zh',
      س: 's',
      ش: 'sh',
      ص: 's',
      ض: 'z',
      ط: 't',
      ظ: 'z',
      ع: 'a',
      غ: 'gh',
      ف: 'f',
      ق: 'gh',
      ک: 'k',
      گ: 'g',
      ل: 'l',
      م: 'm',
      ن: 'n',
      و: 'v',
      ه: 'h',
      ی: 'y'
    };
    return Array.from(this.normalizeForSearch(token))
      .map((ch) => map[ch] || (/^[a-z0-9]$/i.test(ch) ? ch.toLowerCase() : ''))
      .join('');
  }

  private buildVowelizedLatinAliases(latin: string): string[] {
    const skeleton = latin.replace(/[^a-z0-9]/gi, '').toLowerCase();
    if (skeleton.length < 3 || /[aeiou]/i.test(skeleton)) return [];

    const out = new Set<string>();
    const firstVariants = skeleton.charAt(0) === 'k'
      ? ['k', 'c']
      : skeleton.charAt(0) === 'c'
        ? ['c', 'k']
        : [skeleton.charAt(0)];
    const vowelPatterns = [
      ['a'],
      ['e'],
      ['o'],
      ['a', 'e'],
      ['a', 'a'],
      ['o', 'o'],
      ['a', 'i'],
      ['e', 'i']
    ];

    if (skeleton.length === 4) {
      for (const first of firstVariants) {
        const chars = [first, ...skeleton.slice(1)];
        for (const firstVowel of ['a', 'e', 'o']) {
          for (const secondVowel of ['a', 'e', 'o']) {
            out.add(`${chars[0]}${firstVowel}${chars[1]}${chars[2]}${secondVowel}${chars[3]}`);
          }
        }
      }
    }

    for (const first of firstVariants) {
      const chars = [first, ...skeleton.slice(1)];
      for (const pattern of vowelPatterns) {
        let candidate = '';
        for (let i = 0; i < chars.length; i += 1) {
          candidate += chars[i];
          if (i < chars.length - 1) {
            candidate += pattern[Math.min(i, pattern.length - 1)];
          }
        }
        if (candidate.length <= 12) out.add(candidate);
      }
    }

    return Array.from(out);
  }

  private buildLatinKeywordAliases(keyword: string): string[] {
    const aliases = new Set<string>();
    const coreKeyword = this.stripMediaIntentTerms(keyword);
    const tokens = this.tokenizeForSearch(coreKeyword || keyword);
    const compact = this.compactForSearch(coreKeyword || keyword);
    if (compact && /[\u0600-\u06FF]/.test(compact) && !tokens.includes(compact)) tokens.push(compact);

    for (const token of tokens) {
      if (!/[\u0600-\u06FF]/.test(token)) continue;
      const latin = this.transliteratePersianToken(token);
      if (latin.length >= 3) {
        aliases.add(latin);
        if (latin.includes('k')) aliases.add(latin.replace(/k/g, 'c'));
        for (const vowelized of this.buildVowelizedLatinAliases(latin)) aliases.add(vowelized);
      }
    }

    return Array.from(aliases);
  }

  private stripMediaIntentTerms(keyword: string): string {
    const stopWords = new Set([
      'دانلود',
      'رایگان',
      'سریال',
      'فیلم',
      'فصل',
      'قسمت',
      'لینک',
      'اپیزود',
      'free',
      'download',
      'serial',
      'series',
      'episode',
      'season',
      'part',
      'fasl',
      'ghesmat',
      'movie',
      'tv',
      'show'
    ]);
    return this.tokenizeForSearch(keyword)
      .filter((token) => !stopWords.has(token))
      .join(' ')
      .trim();
  }

  private buildKeywordTermSets(keyword: string): string[][] {
    const sets: string[][] = [];
    const seen = new Set<string>();
    const addTerms = (terms: string[]) => {
      if (!terms.length) return;
      const key = terms.join('\u0000');
      if (seen.has(key)) return;
      seen.add(key);
      sets.push(terms);
    };
    const add = (query: string) => addTerms(this.meaningfulKeywordTerms(query));

    const meaningfulTerms = this.meaningfulKeywordTerms(keyword);
    if (!meaningfulTerms.length) return sets;
    addTerms(meaningfulTerms);
    if (meaningfulTerms.length >= 2) {
      for (const aliasTerms of this.buildBoundedAliasTermSets(meaningfulTerms)) addTerms(aliasTerms);
    } else {
      for (const alias of this.buildLatinKeywordAliases(keyword)) add(alias);
    }
    return sets;
  }

  private scoreOriginalKeyword(text: string, keyword: string): number {
    if (!keyword || !keyword.trim()) return 0;
    const fullTerms = this.splitKeywordTerms(keyword);
    if (!fullTerms.length) return 0;
    const meaningfulTerms = this.meaningfulKeywordTerms(keyword);
    const fullScore = this.scoreMessageKeyword(text, fullTerms);
    const sameTerms = meaningfulTerms.length === fullTerms.length &&
      meaningfulTerms.every((term, index) => term === fullTerms[index]);
    if (sameTerms) return fullScore;
    const meaningfulRaw = meaningfulTerms.length
      ? this.scoreMessageKeyword(text, meaningfulTerms)
      : 0;
    const meaningfulScore = meaningfulTerms.length >= 2
      ? Math.min(meaningfulRaw, 70)
      : meaningfulRaw;
    return Math.max(fullScore, meaningfulScore);
  }

  private buildKeywordSearchQueries(keyword: string): string[] {
    const expansionEnabled = this.config.get<boolean>('crawlKeywordQueryExpansion') !== false;
    const maxQueries = Math.max(1, Number(this.config.get<number>('crawlKeywordMaxSeedQueries') || 18));
    if (!expansionEnabled) return [keyword.trim()].filter(Boolean);

    const out: string[] = [];
    const seen = new Set<string>();
    const compact = this.compactForSearch(keyword);
    const coreKeyword = this.stripMediaIntentTerms(keyword);
    const meaningfulTerms = this.meaningfulKeywordTerms(keyword);
    const isMultiTermPhrase = meaningfulTerms.length >= 3;
    const baseQueries = [
      keyword,
      coreKeyword && coreKeyword !== this.normalizeForSearch(keyword).replace(/\s+/g, ' ') ? coreKeyword : '',
      compact && compact !== this.normalizeForSearch(keyword).replace(/\s+/g, '') ? compact : ''
    ].filter(Boolean);
    const latinAliases = isMultiTermPhrase ? [] : this.buildLatinKeywordAliases(keyword);

    for (const query of baseQueries) this.addKeywordQuery(out, seen, query);
    if (isMultiTermPhrase) {
      for (const query of this.buildFocusedPhraseSeedQueries(meaningfulTerms)) {
        this.addKeywordQuery(out, seen, query);
        for (const aliasQuery of this.buildAliasSeedQueries(query)) this.addKeywordQuery(out, seen, aliasQuery);
      }
    }
    for (const alias of latinAliases) this.addKeywordQuery(out, seen, alias);
    for (const alias of latinAliases) {
      this.addKeywordQuery(out, seen, `free ${alias}`);
      this.addKeywordQuery(out, seen, `${alias} series`);
      this.addKeywordQuery(out, seen, `serial ${alias}`);
      this.addKeywordQuery(out, seen, `${alias} episode`);
    }
    for (const query of baseQueries) {
      this.addKeywordQuery(out, seen, `دانلود ${query}`);
      this.addKeywordQuery(out, seen, `دانلود رایگان ${query}`);
      this.addKeywordQuery(out, seen, `سریال ${query}`);
      this.addKeywordQuery(out, seen, `${query} قسمت`);
      this.addKeywordQuery(out, seen, `${query} فصل`);
    }

    return out.slice(0, maxQueries);
  }

  private messageContainsKeyword(text: string, keywordTerms: string[]): boolean {
    return this.scoreMessageKeyword(text, keywordTerms) > 0;
  }

  private messageContainsAnyKeyword(text: string, keywordTermSets: string[][]): boolean {
    return keywordTermSets.some((terms) => this.messageContainsKeyword(text, terms));
  }

  private extractUsernameFromLink(link: string): string | null {
    const normalized = this.normalizeLink(link);
    const base = normalized.replace(/^https?:\/\/(?:www\.)?(?:t|telegram)\.me\//i, '');
    const path = base.split(/[?#]/)[0];
    const segments = path.split('/').filter(Boolean);
    if (!segments.length) return null;

    let candidate = segments[0];
    if (candidate.toLowerCase() === 's' && segments[1]) {
      candidate = segments[1];
    }
    if (candidate.startsWith('+')) return null;

    const reserved = new Set(['joinchat', 'addlist', 'c', 's', 'share', 'proxy', 'blog', 'iv']);
    if (reserved.has(candidate.toLowerCase())) return null;
    if (!/^[A-Za-z0-9_]+$/.test(candidate)) return null;
    return candidate.trim();
  }

  private isVideoOrClipMessage(msgAny: any): boolean {
    const media = msgAny?.media;
    if (!media) return false;

    const mediaType = String(media?._ || media?.className || media?.constructor?.name || '').toLowerCase();
    if (mediaType.includes('video') || mediaType.includes('roundvideo')) {
      return true;
    }

    const mimeType = String(media?.document?.mimeType || media?.mimeType || '').toLowerCase();
    if (mimeType.startsWith('video/')) {
      return true;
    }

    const attrs = Array.isArray(media?.document?.attributes)
      ? media.document.attributes
      : Array.isArray(media?.attributes)
        ? media.attributes
        : [];

    for (const attr of attrs) {
      const attrType = String(attr?._ || attr?.className || attr?.constructor?.name || '').toLowerCase();
      if (attrType.includes('documentattributevideo') || attrType.includes('roundvideo')) {
        return true;
      }
      if (typeof attr?.roundMessage === 'boolean' && attr.roundMessage) {
        return true;
      }
      if (typeof attr?.supportsStreaming === 'boolean' && attr.supportsStreaming) {
        return true;
      }
    }

    if (typeof msgAny?.video === 'boolean' && msgAny.video) return true;
    if (typeof msgAny?.roundMessage === 'boolean' && msgAny.roundMessage) return true;
    return false;
  }

  private extractMediaMetadata(msgAny: any): MessageMediaMetadata | undefined {
    const media = msgAny?.media;
    if (!media) return undefined;

    const document = media?.document || media;
    const attrs = Array.isArray(document?.attributes)
      ? document.attributes
      : Array.isArray(media?.attributes)
        ? media.attributes
        : [];

    const metadata: MessageMediaMetadata = {
      type: String(media?._ || media?.className || media?.constructor?.name || '').replace(/^MessageMedia/i, '') || undefined,
      mimeType: document?.mimeType || media?.mimeType || undefined,
      size: Number.isFinite(Number(document?.size)) ? Number(document.size) : undefined
    };

    for (const attr of attrs) {
      const attrType = String(attr?._ || attr?.className || attr?.constructor?.name || '').toLowerCase();
      if (typeof attr?.fileName === 'string' && attr.fileName.trim()) metadata.fileName = attr.fileName.trim();
      if (typeof attr?.duration === 'number') metadata.duration = attr.duration;
      if (typeof attr?.w === 'number') metadata.width = attr.w;
      if (typeof attr?.h === 'number') metadata.height = attr.h;
      if (typeof attr?.title === 'string' && attr.title.trim()) metadata.title = attr.title.trim();
      if (typeof attr?.performer === 'string' && attr.performer.trim()) metadata.performer = attr.performer.trim();
      if (typeof attr?.voice === 'boolean') metadata.voice = attr.voice;
      if (typeof attr?.roundMessage === 'boolean') metadata.roundMessage = attr.roundMessage;
      if (typeof attr?.supportsStreaming === 'boolean') metadata.supportsStreaming = attr.supportsStreaming;
      if (attrType.includes('documentattributevideo') && metadata.type === undefined) metadata.type = 'Video';
      if (attrType.includes('documentattributeaudio') && metadata.type === undefined) metadata.type = 'Audio';
    }

    const hasValue = Object.values(metadata).some((value) => value !== undefined && value !== '');
    return hasValue ? metadata : undefined;
  }

  private mediaMetadataToText(metadata?: MessageMediaMetadata): string {
    if (!metadata) return '';
    return [
      metadata.fileName,
      metadata.title,
      metadata.performer,
      metadata.mimeType,
      metadata.type
    ].filter(Boolean).join(' ');
  }

  private buildMetadataQueries(metadata?: MessageMediaMetadata): string[] {
    if (!metadata) return [];
    const candidates = new Set<string>();
    const add = (value?: string) => {
      const normalized = String(value || '')
        .replace(/\.[A-Za-z0-9]{1,6}$/g, ' ')
        .replace(/[._\-()[\]{}]+/g, ' ')
        .replace(/\s+/g, ' ')
        .trim();
      if (normalized.length >= 3) candidates.add(normalized);
    };

    add(metadata.fileName);
    add(metadata.title);
    if (metadata.title && metadata.performer) add(metadata.performer + ' ' + metadata.title);

    const text = [metadata.fileName, metadata.title, metadata.performer].filter(Boolean).join(' ');
    for (const token of this.tokenizeForSearch(text)) {
      if (token.length >= 4 && !/^\d+$/.test(token)) candidates.add(token);
    }

    return Array.from(candidates).slice(0, 6);
  }

  private async joinInviteIfNeeded(link: string, abortSignal?: AbortSignal): Promise<Api.TypeChat | null> {
    const hash = this.parseInviteHash(link);
    if (!hash) return null;
    try {
      const checked: any = await this.invokeWithTimeout(
        this.client.invoke(
          new Api.messages.CheckChatInvite({ hash } as any)
        ),
        15000,
        'iterative_check_chat_invite',
        abortSignal
      );
      if (checked?.chat) return checked.chat as Api.TypeChat;

      const res: any = await this.invokeWithTimeout(
        this.client.invoke(
          new Api.messages.ImportChatInvite({ hash } as any)
        ),
        15000,
        'iterative_import_chat_invite',
        abortSignal
      );
      if (res?.chats?.length) return res.chats[0] as Api.TypeChat;
    } catch (err) {
      this.rethrowDurableFailure(err);
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      const message = err instanceof Error ? err.message : String(err);
      if (this.isAlreadyJoinedResult(message)) {
        this.logger.log('ImportChatInvite already joined', { link, result: message });
        return null;
      }
      this.logger.warn('ImportChatInvite failed', { link, error: message });
    }
    return null;
  }

  private async leaveChannelIfNeeded(chat: Api.TypeChat, searchId: number): Promise<void> {
    const chatAny = chat as any;
    const chatType = String(chatAny?._ || '').toLowerCase();
    if (!chatType.includes('channel')) return;
    const chatKey = this.getChatKey(chat);
    try {
      await this.invokeWithTimeout(
        this.client.invoke(
          new Api.channels.LeaveChannel({
            channel: chat as any
          } as any)
        ),
        15000,
        'iterative_leave_channel'
      );
      await this.logStep(searchId, 'iterative_private_chat_left', { chat: chatKey });
    } catch (err) {
      this.rethrowDurableFailure(err);
      const message = err instanceof Error ? err.message : String(err);
      await this.logStep(searchId, 'iterative_private_chat_leave_error', { chat: chatKey, error: message });
    }
  }

  private async leaveJoinedPrivateChats(chats: Api.TypeChat[], searchId: number): Promise<void> {
    for (const chat of chats) {
      await this.leaveChannelIfNeeded(chat, searchId);
    }
  }

  private randomLong(operation = ''): bigint {
    const context = durableRetryContext.getStore();
    const raw = context?.active && context.service === this && context.operationKey
      ? createHash('sha256').update(context.operationKey + ':' + operation).digest('hex').slice(0, 16)
      : randomBytes(8).toString('hex');
    const asBigInt = BigInt(`0x${raw}`);
    return BigInt.asUintN(63, asBigInt);
  }

  private async startBotIfNeeded(
    username: string,
    startParam: string | undefined,
    searchId: number,
    abortSignal?: AbortSignal
  ): Promise<void> {
    const command = startParam ? `/start ${startParam}` : '/start';
    try {
      const peer = await this.invokeWithTimeout(
        this.client.getInputEntity(`@${username}`) as Promise<Api.TypeInputPeer>,
        15000,
        'iterative_bot_start_input',
        abortSignal
      );
      await this.invokeWithTimeout(
        this.client.invoke(
          new Api.messages.SendMessage({
            peer: peer as any,
            message: command,
            randomId: this.randomLong(`start:${username}:${command}`) as any,
            noWebpage: true
          } as any)
        ),
        15000,
        'iterative_bot_start_send',
        abortSignal
      );
      await this.logStep(searchId, 'iterative_bot_started', {
        bot: username,
        startParam: startParam || null
      });
    } catch (err) {
      this.rethrowDurableFailure(err);
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      const message = err instanceof Error ? err.message : String(err);
      await this.logStep(searchId, 'iterative_bot_start_error', {
        bot: username,
        startParam: startParam || null,
        error: message
      });
    }
  }

  private async resolveChatFromParsedLink(
    parsed: ParsedTargetLink,
    autoJoinInvites: boolean,
    abortSignal?: AbortSignal
  ): Promise<Api.TypeChat | null> {
    if (parsed.kind === 'invite') {
      if (!autoJoinInvites) return null;
      return this.joinInviteIfNeeded(parsed.canonical, abortSignal);
    }

    if (parsed.username) {
      try {
        return await this.invokeWithTimeout(
          this.client.getEntity(`@${parsed.username}`) as Promise<Api.TypeChat>,
          15000,
          'iterative_resolve_chat_by_username',
          abortSignal
        );
      } catch (err) {
      this.rethrowDurableFailure(err);
        return null;
      }
    }

    if ((parsed.kind === 'private_message' || parsed.kind === 'private_chat') && parsed.privateChannelId) {
      try {
        const fullId = BigInt(`-100${parsed.privateChannelId}`);
        return await this.invokeWithTimeout(
          this.client.getEntity(fullId as any) as Promise<Api.TypeChat>,
          15000,
          'iterative_resolve_chat_by_private_id',
          abortSignal
        );
      } catch (err) {
      this.rethrowDurableFailure(err);
        return null;
      }
    }

    return null;
  }

  private classifyClientLinkType(link: string): string {
    const parsed = this.parseTargetLink(link);
    if (!parsed) return 'message';
    if (parsed.kind === 'bot') return 'bot';
    if (parsed.kind === 'invite') return 'invite';
    if (parsed.kind === 'public_chat' || parsed.kind === 'private_chat') return 'chat';
    return 'message';
  }

  private async targetMessageContainsKeyword(
    chat: Api.TypeChat,
    messageId: number,
    keywordTermSets: string[][],
    abortSignal?: AbortSignal
  ): Promise<boolean> {
    if (!Number.isFinite(messageId) || messageId <= 0) return false;
    let inputPeer: Api.TypeInputPeer;
    try {
      inputPeer = await this.invokeWithTimeout(
        this.client.getInputEntity(chat) as Promise<Api.TypeInputPeer>,
        15000,
        'target_message_input_peer',
        abortSignal
      );
    } catch (err) {
      this.rethrowDurableFailure(err);
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      return false;
    }

    try {
      const page = await this.fetchHistoryPage(
        inputPeer,
        messageId + 1,
        5,
        15000,
        abortSignal
      );
      const exact = page.find((m) => Number((m as any)?.id || 0) === messageId);
      if (!exact) return false;
      const text = String((exact as any)?.message || '');
      return this.messageContainsAnyKeyword(text, keywordTermSets);
    } catch (err) {
      this.rethrowDurableFailure(err);
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      return false;
    }
  }

  private async extractBotBioLinks(username: string, searchId: number, abortSignal?: AbortSignal): Promise<string[]> {
    try {
      const input = await this.invokeWithTimeout(
        this.client.getInputEntity(`@${username}`) as unknown as Promise<Api.TypeInputUser>,
        15000,
        'bot_bio_input_user',
        abortSignal
      );
      const full = await this.invokeWithTimeout(
        this.client.invoke(
          new Api.users.GetFullUser({
            id: input as any
          } as any)
        ),
        15000,
        'bot_bio_get_full_user',
        abortSignal
      );
      const about = String((full as any)?.fullUser?.about || '');
      if (!about.trim()) return [];
      const links = this.collectTelegramLinks(about, [], undefined);
      await this.logStep(searchId, 'iterative_bot_bio_links', { bot: username, links: links.length });
      return links;
    } catch (err) {
      this.rethrowDurableFailure(err);
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      const message = err instanceof Error ? err.message : String(err);
      await this.logStep(searchId, 'iterative_bot_bio_links_error', { bot: username, error: message });
      return [];
    }
  }

  private async extractChatBioLinks(
    chat: Api.TypeChat,
    searchId: number,
    abortSignal?: AbortSignal
  ): Promise<string[]> {
    const chatAny = chat as any;
    const chatType = String(chatAny?._ || '').toLowerCase();
    const chatKey = this.getChatKey(chat);
    try {
      let about = '';
      if (chatType.includes('channel')) {
        const input = await this.invokeWithTimeout(
          this.client.getInputEntity(chat) as unknown as Promise<Api.TypeInputChannel>,
          15000,
          'chat_bio_input_channel',
          abortSignal
        );
        const full = await this.invokeWithTimeout(
          this.client.invoke(
            new Api.channels.GetFullChannel({
              channel: input as any
            } as any)
          ),
          15000,
          'chat_bio_get_full_channel',
          abortSignal
        );
        about = String((full as any)?.fullChat?.about || '');
      } else if (chatType.includes('chat')) {
        const chatId = Number(chatAny?.id || 0);
        if (!Number.isFinite(chatId) || chatId <= 0) return [];
        const full = await this.invokeWithTimeout(
          this.client.invoke(
            new Api.messages.GetFullChat({
              chatId: chatId as any
            } as any)
          ),
          15000,
          'chat_bio_get_full_chat',
          abortSignal
        );
        about = String((full as any)?.fullChat?.about || '');
      } else {
        return [];
      }

      if (!about.trim()) return [];
      const links = this.collectTelegramLinks(about, [], undefined);
      await this.logStep(searchId, 'iterative_chat_bio_links', { chat: chatKey, links: links.length });
      return links;
    } catch (err) {
      this.rethrowDurableFailure(err);
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      const message = err instanceof Error ? err.message : String(err);
      await this.logStep(searchId, 'iterative_chat_bio_links_error', { chat: chatKey, error: message });
      return [];
    }
  }

  private async resolveParsedLinkForFrontier(params: {
    parsed: ParsedTargetLink;
    autoJoinInvites: boolean;
    keywordTermSets: string[][];
    searchId: number;
    joinedPrivateChats: Map<string, Api.TypeChat>;
    abortSignal?: AbortSignal;
  }): Promise<Api.TypeChat | null> {
    const {
      parsed,
      autoJoinInvites,
      keywordTermSets,
      searchId,
      joinedPrivateChats,
      abortSignal
    } = params;

    let resolved: Api.TypeChat | null = null;
    if (parsed.kind === 'invite') {
      if (!autoJoinInvites) return null;
      resolved = await this.joinInviteIfNeeded(parsed.canonical, abortSignal);
      if (resolved) {
        const joinedKey = this.getChatKey(resolved);
        if (joinedKey) joinedPrivateChats.set(joinedKey, resolved);
      }
    } else {
      resolved = await this.resolveChatFromParsedLink(parsed, autoJoinInvites, abortSignal);
    }
    if (!resolved) return null;

    if (parsed.messageId) {
      const targetHasKeyword = await this.targetMessageContainsKeyword(
        resolved,
        parsed.messageId,
        keywordTermSets,
        abortSignal
      );
      if (!targetHasKeyword) {
        await this.logStep(searchId, 'iterative_link_target_keyword_miss', {
          link: parsed.canonical,
          messageId: parsed.messageId
        });
        return null;
      }
    }

    return resolved;
  }

  private isAccessDeniedError(errorMessage: string): boolean {
    return /CHANNEL_PRIVATE|USER_NOT_PARTICIPANT|CHAT_ADMIN_REQUIRED|CHANNEL_INVALID|CHANNEL_PUBLIC_GROUP_NA/i
      .test(errorMessage);
  }

  private isAlreadyJoinedResult(errorMessage: string): boolean {
    return /USER_ALREADY_PARTICIPANT|INVITE_REQUEST_SENT|ALREADY/i.test(errorMessage);
  }

  private async tryJoinChat(
    chat: Api.TypeChat,
    searchId: number,
    reason: string,
    abortSignal?: AbortSignal
  ): Promise<boolean> {
    const chatAny = chat as any;
    const chatType = String(chatAny?._ || '').toLowerCase();
    if (!chatType.includes('channel')) return false;

    const chatKey = this.getChatKey(chat);
    try {
      await this.invokeWithTimeout(
        this.client.invoke(
          new Api.channels.JoinChannel({
            channel: chat as any
          } as any)
        ),
        15000,
        `${reason}_join_channel`,
        abortSignal
      );
      await this.logStep(searchId, 'iterative_chat_joined', { chat: chatKey, reason });
      return true;
    } catch (err) {
      this.rethrowDurableFailure(err);
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      const message = err instanceof Error ? err.message : String(err);
      if (this.isAlreadyJoinedResult(message)) {
        await this.logStep(searchId, 'iterative_chat_join_ack', { chat: chatKey, reason, result: message });
        return true;
      }
      await this.logStep(searchId, 'iterative_chat_join_error', { chat: chatKey, reason, error: message });
      return false;
    }
  }

  private async getInputPeerForChat(
    chat: Api.TypeChat,
    chatKey: string,
    label: string,
    abortSignal?: AbortSignal
  ): Promise<Api.TypeInputPeer> {
    const existing = this.inputPeerCache.get(chatKey);
    if (existing) return existing;

    const promise = this.invokeWithTimeout(
      this.client.getInputEntity(chat) as Promise<Api.TypeInputPeer>,
      15000,
      label,
      abortSignal
    );
    this.inputPeerCache.set(chatKey, promise);
    return promise;
  }

  private async fetchHistoryPage(
    peer: Api.TypeInputPeer,
    offsetId: number,
    limit: number,
    timeoutMs: number,
    abortSignal?: AbortSignal,
    cacheKey?: string
  ): Promise<Api.Message[]> {
    const now = Date.now();
    if (cacheKey) {
      const cached = this.historyPageCache.get(cacheKey);
      if (cached && now - cached.createdAt < 60 * 60 * 1000) {
        return cached.messages;
      }
    }

    const hist = await this.invokeWithTimeout(
      this.client.invoke(
        new Api.messages.GetHistory({
          peer: peer as any,
          offsetId: offsetId as any,
          addOffset: 0,
          limit,
          maxId: 0 as any,
          minId: 0 as any,
          hash: 0 as any
        } as any)
      ),
      timeoutMs,
      'iterative_chat_history_page',
      abortSignal
    );
    const histAny = hist as any;
    const messages = (histAny.messages || []).filter((m: any) => Boolean(m?.message)) as Api.Message[];
    if (cacheKey) {
      this.historyPageCache.set(cacheKey, { createdAt: now, messages });
      if (this.historyCacheMaxPages === 0) {
        this.historyPageCache.clear();
      } else if (this.historyPageCache.size > this.historyCacheMaxPages) {
        const overflow = this.historyPageCache.size - this.historyCacheMaxPages;
        const keysToDelete = Array.from(this.historyPageCache.keys()).slice(0, Math.max(overflow, 50));
        for (const key of keysToDelete) this.historyPageCache.delete(key);
      }
    }
    return messages;
  }

  clearRuntimeCaches() {
    this.inputPeerCache.clear();
    this.historyPageCache.clear();
    this.chatBioLinksCache.clear();
  }

  private normalizeAbortReason(reason: unknown, label: string): Error {
    if (reason instanceof Error) return reason;
    const reasonText = typeof reason === 'string' && reason.trim() ? `: ${reason.trim()}` : '';
    const err = new Error(`${label} aborted${reasonText}`);
    err.name = 'AbortError';
    return err;
  }

  private throwIfAborted(abortSignal: AbortSignal | undefined, label: string): void {
    if (!abortSignal?.aborted) return;
    throw this.normalizeAbortReason(abortSignal.reason, label);
  }

  private async invokeWithTimeout<T>(
    promise: Promise<T>,
    timeoutMs: number,
    label: string,
    abortSignal?: AbortSignal
  ): Promise<T> {
    // Bind to this invocation, never a mutable global/current attempt. A timed
    // out RPC can settle after a subsequent durable attempt has already begun.
    const retryContext = durableRetryContext.getStore();
    this.throwIfAborted(abortSignal, label);
    const startedAt = Date.now();
    const guardedPromise = promise.then(
      (value) => ({ ok: true as const, value }),
      (err) => ({ ok: false as const, err })
    );
    // Rate limit before any Telegram API call to avoid flood waits
    await this.apiRateLimiter.wait();

    return new Promise<T>((resolve, reject) => {
      let settled = false;
      let timer: NodeJS.Timeout | null = null;
      const finish = (handler: () => void) => {
        if (settled) return;
        settled = true;
        const elapsedMs = Date.now() - startedAt;
        if (elapsedMs >= 5000) {
          this.logger.warn('Slow Telegram API call', { label, elapsedMs, timeoutMs });
        }
        if (timer) clearTimeout(timer);
        if (abortSignal) {
          abortSignal.removeEventListener('abort', onAbort);
        }
        handler();
      };

      const onAbort = () => {
        finish(() => reject(this.normalizeAbortReason(abortSignal?.reason, label)));
      };

      if (abortSignal) {
        abortSignal.addEventListener('abort', onAbort, { once: true });
      }

      timer = setTimeout(() => {
        finish(() => reject(new Error(`${label} timeout after ${timeoutMs}ms`)));
      }, timeoutMs);

      guardedPromise.then((result) => {
        if (result.ok) {
          finish(() => resolve(result.value));
        } else {
          // If Telegram returns a flood wait, update the rate limiter to respect it.
          const errAny = result.err as any;
          if (errAny?.code === 420 && typeof errAny?.seconds === 'number' && errAny.seconds > 0) {
            const floodMs = (errAny.seconds + 5) * 1000;
            if (typeof (this.apiRateLimiter as any)?.updateInterval === 'function') {
              this.apiRateLimiter.updateInterval(floodMs);
            }
          }
          finish(() => reject(result.err));
        }
      });
    }).catch((error) => {
      this.captureDurableRetryFailure(retryContext, error);
      throw error;
    });
  }

  private async logStep(searchId: number, step: string, details?: Record<string, unknown>) {
    this.logger.log(`Crawl step: ${step}`, details ? { details } : undefined);
    const persistSteps = this.config.get<boolean>('crawlPersistSteps') === true;
    if (!persistSteps) return;
    const timeoutMs = Math.max(500, Number(this.config.get<number>('crawlDbTimeoutMs') || 5000));
    try {
      await this.invokeWithTimeout(
        this.crawlStepRepo.save({
          search_id: searchId,
          step,
          details: details ? JSON.stringify(details) : undefined
        }),
        timeoutMs,
        'crawl_step_save'
      );
    } catch (err) {
      this.rethrowDurableFailure(err);
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Crawl step save failed', { step, error: message });
    }
  }

  private isOracleUniqueViolation(errorMessage: string): boolean {
    return /ORA-00001|unique constraint/i.test(errorMessage);
  }

  private isOracleInvalidIdentifier(errorMessage: string): boolean {
    return /ORA-00904|invalid identifier/i.test(errorMessage);
  }

  private quoteIdentifier(identifier: string): string {
    return `"${identifier.replace(/"/g, '""')}"`;
  }

  private tableRefForName(tableName: string): string {
    if (/^[A-Z][A-Z0-9_$#]*$/.test(tableName)) return tableName;
    return this.quoteIdentifier(tableName);
  }

  private truncateVarchar(value: string, maxLength: number): string {
    if (value.length <= maxLength) return value;
    return value.slice(0, maxLength);
  }

  private async getChannelMatchTableMeta(forceRefresh = false): Promise<ChannelMatchTableMeta> {
    if (!forceRefresh && this.channelMatchTableMeta) {
      return this.channelMatchTableMeta;
    }

    const tableRows = await this.channelRepo.query(`
      SELECT TABLE_NAME
      FROM USER_TABLES
      WHERE LOWER(TABLE_NAME) = 'channel_matches'
      ORDER BY CASE
        WHEN TABLE_NAME = 'channel_matches' THEN 0
        WHEN TABLE_NAME = 'CHANNEL_MATCHES' THEN 1
        ELSE 2
      END
    `);
    if (!tableRows?.length) {
      throw new Error('channel_matches table not found in current Oracle schema');
    }
    const tableName = String(tableRows[0]?.TABLE_NAME || tableRows[0]?.table_name || '').trim();
    if (!tableName) {
      throw new Error('channel_matches table name resolution failed');
    }
    const safeTableName = tableName.replace(/'/g, "''");
    const columnRows = await this.channelRepo.query(
      `SELECT COLUMN_NAME FROM USER_TAB_COLS WHERE TABLE_NAME = '${safeTableName}'`
    );
    const columnsByLower = new Map<string, string>();
    for (const row of columnRows || []) {
      const columnName = String(row?.COLUMN_NAME || row?.column_name || '').trim();
      if (!columnName) continue;
      if (!columnsByLower.has(columnName.toLowerCase())) {
        columnsByLower.set(columnName.toLowerCase(), columnName);
      }
    }

    this.channelMatchTableMeta = {
      tableName,
      tableRef: this.tableRefForName(tableName),
      columnsByLower
    };
    return this.channelMatchTableMeta;
  }

  private async getSearchLinkTableMeta(forceRefresh = false): Promise<SearchLinkTableMeta> {
    if (!forceRefresh && this.searchLinkTableMeta) {
      return this.searchLinkTableMeta;
    }

    const tableRows = await this.searchLinkRepo.query(`
      SELECT TABLE_NAME
      FROM USER_TABLES
      WHERE LOWER(TABLE_NAME) = 'search_links'
      ORDER BY CASE
        WHEN TABLE_NAME = 'search_links' THEN 0
        WHEN TABLE_NAME = 'SEARCH_LINKS' THEN 1
        ELSE 2
      END
    `);
    if (!tableRows?.length) {
      throw new Error('search_links table not found in current Oracle schema');
    }
    const tableName = String(tableRows[0]?.TABLE_NAME || tableRows[0]?.table_name || '').trim();
    if (!tableName) {
      throw new Error('search_links table name resolution failed');
    }
    const safeTableName = tableName.replace(/'/g, "''");
    const columnRows = await this.searchLinkRepo.query(
      `SELECT COLUMN_NAME FROM USER_TAB_COLS WHERE TABLE_NAME = '${safeTableName}'`
    );
    const columnsByLower = new Map<string, string>();
    for (const row of columnRows || []) {
      const columnName = String(row?.COLUMN_NAME || row?.column_name || '').trim();
      if (!columnName) continue;
      if (!columnsByLower.has(columnName.toLowerCase())) {
        columnsByLower.set(columnName.toLowerCase(), columnName);
      }
    }

    this.searchLinkTableMeta = {
      tableName,
      tableRef: this.tableRefForName(tableName),
      columnsByLower
    };
    return this.searchLinkTableMeta;
  }

  private resolveTableColumn(meta: ChannelMatchTableMeta, logicalName: string): string | undefined {
    return meta.columnsByLower.get(logicalName.toLowerCase());
  }

  private resolveSearchLinkTableColumn(meta: SearchLinkTableMeta, logicalName: string): string | undefined {
    return meta.columnsByLower.get(logicalName.toLowerCase());
  }

  private isBotUsernameLink(link: string): boolean {
    const match = link.match(/^https:\/\/t\.me\/([A-Za-z0-9_]+)(?:[/?#].*)?$/i);
    return Boolean(match?.[1] && /bot$/i.test(match[1]));
  }

  private getBotUsernameFromLink(link: string): string | null {
    const match = link.match(/^https:\/\/t\.me\/([A-Za-z0-9_]+)(?:[/?#].*)?$/i);
    if (!match?.[1] || !/bot$/i.test(match[1])) return null;
    return match[1].toLowerCase();
  }

  private toClientLinkFromParsedTarget(parsed: ParsedTargetLink): string | null {
    switch (parsed.kind) {
      case 'bot':
        return parsed.botLink || parsed.canonical;
      case 'invite':
      case 'public_chat':
      case 'private_chat':
        return parsed.canonical;
      case 'private_message':
        return parsed.privateChannelId ? `https://t.me/c/${parsed.privateChannelId}` : null;
      default:
        return null;
    }
  }

  private buildClientLinksFromStoredRow(row: {
    channelType?: string;
    channelLink?: string;
    messageLink?: string;
    discoveredViaLink?: string;
    relatedLinks?: string[];
  }): string[] {
    const out = new Set<string>();
    const parsedMessage = row.messageLink ? this.parseTargetLink(row.messageLink) : null;
    const isPrivateMessage = parsedMessage?.kind === 'private_message';

    if ((row.channelType || '').toLowerCase() === 'bot') {
      const parsedChannel = row.channelLink ? this.parseTargetLink(row.channelLink) : null;
      const botRoot = parsedChannel && parsedChannel.kind === 'bot'
        ? parsedChannel.canonical
        : null;
      if (botRoot) out.add(botRoot);
    } else if (row.messageLink) {
      out.add(row.messageLink);
      if (isPrivateMessage && parsedMessage.privateChannelId) {
        out.add(`https://t.me/c/${parsedMessage.privateChannelId}`);
      }
    }

    if (isPrivateMessage) {
      const parsedVia = row.discoveredViaLink ? this.parseTargetLink(row.discoveredViaLink) : null;
      if (parsedVia) {
        const viaLink = this.toClientLinkFromParsedTarget(parsedVia);
        if (viaLink) out.add(viaLink);
      }
    }

    for (const related of row.relatedLinks || []) {
      const parsedRelated = this.parseTargetLink(related);
      if (parsedRelated) {
        const relatedLink = this.toClientLinkFromParsedTarget(parsedRelated);
        if (relatedLink) out.add(relatedLink);
      }
    }
    return Array.from(out);
  }

  private buildChannelMatchValues(
    meta: ChannelMatchTableMeta,
    mode: 'extended' | 'legacy',
    row: {
      searchId?: number;
      searchRef: string;
      channelType?: string;
      channelLink?: string;
      messageLink?: string;
      messageId: number;
      messageDate?: number;
      matchReason?: 'keyword_hyperlink' | 'keyword_video' | 'keyword_metadata';
      iterationNo?: number;
      discoveredViaLink?: string;
      discoveredFromMessageLink?: string;
      discoveredFromChannel?: string;
      messageText: string;
      relatedLinks: string[];
      mediaMetadata?: { [key: string]: unknown };
      metadataQuery?: string;
      workId?: number | string | null;
      catalogScore?: number | null;
      catalogTier?: string | null;
      scannedAt?: number | null;
    },
    channel: string
  ): Record<string, unknown> | null {
    const colChannel = this.resolveTableColumn(meta, 'channel');
    const colMessageId = this.resolveTableColumn(meta, 'message_id');
    const colSearchId = this.resolveTableColumn(meta, 'search_id');
    const colSearchRef = this.resolveTableColumn(meta, 'search_ref');
    const colChannelLink = this.resolveTableColumn(meta, 'channel_link');
    const colMessageLink = this.resolveTableColumn(meta, 'message_link');
    const colChannelType = this.resolveTableColumn(meta, 'channel_type');
    const colDate = this.resolveTableColumn(meta, 'date');
    const colText = this.resolveTableColumn(meta, 'text');
    const colLinks = this.resolveTableColumn(meta, 'links');
    const colMatchReason = this.resolveTableColumn(meta, 'match_reason');
    const colIterationNo = this.resolveTableColumn(meta, 'iteration_no');
    const colDiscoveredViaLink = this.resolveTableColumn(meta, 'discovered_via_link');
    const colDiscoveredFromMessageLink = this.resolveTableColumn(meta, 'discovered_from_message_link');
    const colDiscoveredFromChannel = this.resolveTableColumn(meta, 'discovered_from_channel');
    const colMediaMetadata = this.resolveTableColumn(meta, 'media_metadata');
    const colMetadataQuery = this.resolveTableColumn(meta, 'metadata_query');
    const colWorkId = this.resolveTableColumn(meta, 'work_id');
    const colCatalogScore = this.resolveTableColumn(meta, 'catalog_score');
    const colCatalogTier = this.resolveTableColumn(meta, 'catalog_tier');
    const colScannedAt = this.resolveTableColumn(meta, 'scanned_at');
    if (!colChannel || !colMessageId) return null;

    const values: Record<string, unknown> = {
      [colChannel]: channel,
      [colMessageId]: row.messageId
    };
    if (colSearchId) {
      values[colSearchId] = typeof row.searchId === 'number' ? row.searchId : null;
    }
    if (colChannelType) {
      values[colChannelType] = row.channelType || null;
    }
    if (colChannelLink) {
      values[colChannelLink] = row.channelLink || null;
    }
    if (colMessageLink) {
      values[colMessageLink] = row.messageLink || null;
    }
    if (mode === 'extended' && colSearchRef) {
      values[colSearchRef] = row.searchRef;
    }
    if (colDate) values[colDate] = row.messageDate ? new Date(row.messageDate) : new Date();
    if (colText) values[colText] = row.messageText;
    if (colMatchReason) values[colMatchReason] = row.matchReason || null;
    if (colIterationNo) values[colIterationNo] = Number.isFinite(row.iterationNo) ? row.iterationNo : null;
    if (colDiscoveredViaLink) values[colDiscoveredViaLink] = row.discoveredViaLink || null;
    if (colDiscoveredFromMessageLink) values[colDiscoveredFromMessageLink] = row.discoveredFromMessageLink || null;
    if (colDiscoveredFromChannel) values[colDiscoveredFromChannel] = row.discoveredFromChannel || null;
    if (colMediaMetadata) values[colMediaMetadata] = row.mediaMetadata ? JSON.stringify(row.mediaMetadata) : null;
    if (colMetadataQuery) values[colMetadataQuery] = row.metadataQuery || null;
    if (colWorkId) values[colWorkId] = row.workId ?? null;
    if (colCatalogScore) values[colCatalogScore] = row.catalogScore ?? null;
    if (colCatalogTier) values[colCatalogTier] = row.catalogTier ?? null;
    if (colScannedAt) values[colScannedAt] = row.scannedAt ? new Date(row.scannedAt) : new Date();
    if (colLinks) {
      const includeMessageLinkInLinks = !colMessageLink;
      const payload = mode === 'extended'
        ? JSON.stringify(row.relatedLinks || [])
        : JSON.stringify([
            ...(includeMessageLinkInLinks && row.messageLink ? [row.messageLink] : []),
            ...(row.relatedLinks || [])
          ]);
      values[colLinks] = this.truncateVarchar(payload, 4000);
    }

    return values;
  }

  private async insertChannelMatchRow(meta: ChannelMatchTableMeta, values: Record<string, unknown>): Promise<void> {
    const columns = Object.keys(values);
    const sql = `INSERT INTO ${meta.tableRef} (${columns.map((c) => this.quoteIdentifier(c)).join(', ')})
      VALUES (${columns.map((_, i) => `:${i + 1}`).join(', ')})`;
    const binds = columns.map((column) => values[column]);
    await this.channelRepo.query(sql, binds);
  }

  private async updateChannelMatchRow(
    meta: ChannelMatchTableMeta,
    values: Record<string, unknown>,
    channelColumn: string,
    messageIdColumn: string,
    searchIdColumn?: string
  ): Promise<void> {
    const setColumns = Object.keys(values).filter(
      (column) => column !== channelColumn && column !== messageIdColumn
    );
    if (!setColumns.length) return;
    const setSql = setColumns.map((column, i) => `${this.quoteIdentifier(column)} = :${i + 1}`).join(', ');
    const whereChannelIdx = setColumns.length + 1;
    const whereMessageIdx = setColumns.length + 2;
    const hasSearchFilter = Boolean(searchIdColumn && Object.prototype.hasOwnProperty.call(values, searchIdColumn));
    const whereSearchIdx = setColumns.length + 3;
    const sql = `UPDATE ${meta.tableRef}
      SET ${setSql}
      WHERE ${this.quoteIdentifier(channelColumn)} = :${whereChannelIdx}
        AND ${this.quoteIdentifier(messageIdColumn)} = :${whereMessageIdx}
        ${hasSearchFilter ? `AND ${this.quoteIdentifier(searchIdColumn!)} ${values[searchIdColumn!] === null ? 'IS NULL' : `= :${whereSearchIdx}`}` : ''}`;
    const binds = [
      ...setColumns.map((column) => values[column]),
      values[channelColumn],
      values[messageIdColumn]
    ];
    if (hasSearchFilter && values[searchIdColumn!] !== null) {
      binds.push(values[searchIdColumn!]);
    }
    await this.channelRepo.query(sql, binds);
  }

  private async findChannelMatchId(
    meta: ChannelMatchTableMeta,
    channelColumn: string,
    messageIdColumn: string,
    channel: string,
    messageId: number,
    searchIdColumn?: string,
    searchId?: number | null
  ): Promise<number | null> {
    const idColumn = this.resolveTableColumn(meta, 'id');
    if (!idColumn) return null;

    let sql = `SELECT ${this.quoteIdentifier(idColumn)} AS ID
      FROM ${meta.tableRef}
      WHERE ${this.quoteIdentifier(channelColumn)} = :1
        AND ${this.quoteIdentifier(messageIdColumn)} = :2`;
    const binds: unknown[] = [channel, messageId];

    if (searchIdColumn) {
      if (typeof searchId === 'number') {
        sql += ` AND ${this.quoteIdentifier(searchIdColumn)} = :3`;
        binds.push(searchId);
      } else {
        sql += ` AND ${this.quoteIdentifier(searchIdColumn)} IS NULL`;
      }
    }

    const rows = await this.channelRepo.query(sql, binds);
    const first = rows?.[0];
    const value = first?.ID ?? first?.id;
    if (value === undefined || value === null) return null;
    const asNumber = Number(value);
    return Number.isFinite(asNumber) ? asNumber : null;
  }

  private async upsertSearchLinkRow(
    searchId: number,
    link: string,
    linkType: string,
    channelMatchId?: number | null
  ): Promise<void> {
    const botUsername = linkType === 'bot' ? this.getBotUsernameFromLink(link) : null;
    if (botUsername) {
      const existingBotRows = await this.searchLinkRepo.find({
        where: { search_id: searchId, link_type: 'bot' } as any,
        order: { id: 'ASC' } as any
      });
      const existingBot = existingBotRows.find((row) =>
        this.getBotUsernameFromLink(String(row.link || '')) === botUsername
      );
      if (existingBot) {
        if (channelMatchId && !existingBot.channel_match_id) {
          await this.searchLinkRepo.update(existingBot.id, { channel_match_id: channelMatchId } as any);
        }
        return;
      }
    }

    const existing = await this.searchLinkRepo.findOne({
      where: { search_id: searchId, link } as any
    });

    if (existing) {
      const updatePayload: Partial<SearchLinkEntity> = { link_type: linkType };
      if (channelMatchId) updatePayload.channel_match_id = existing.channel_match_id ?? channelMatchId;
      await this.searchLinkRepo.update(existing.id, updatePayload as any);
      return;
    }

    await this.searchLinkRepo.save({
      search_id: searchId,
      link: this.truncateVarchar(link, 512),
      link_type: this.truncateVarchar(linkType, 32),
      channel_match_id: channelMatchId ?? null
    } as any);
  }

  async getSearchLinksBySearchId(searchId: number): Promise<string[]> {
    if (!Number.isFinite(searchId) || searchId <= 0) return [];
    try {
      const rows = await this.searchLinkRepo.find({
        where: { search_id: searchId } as any,
        order: { created_at: 'ASC', id: 'ASC' } as any
      });
      return rows
        .filter((row) => (row.link_type || '').toLowerCase() !== 'related')
        .map((row) => String(row.link || '').trim())
        .filter(Boolean);
    } catch (err) {
      this.rethrowDurableFailure(err);
      return [];
    }
  }

  async getMessageGroupsBySearchId(
    searchId: number,
    keyword?: string | null,
    plan?: CatalogSearchPlan | null
  ): Promise<Array<{
    uid: string;
    title: string;
    inviteLink: string;
    messageLinks: string[];
  }>> {
    if (!Number.isFinite(searchId) || searchId <= 0) return [];
    try {
      const rows = await this.channelRepo.find({
        where: { search_id: searchId } as any,
        order: { channel: 'ASC', message_id: 'ASC', id: 'ASC' } as any
      });
      const storedPlan = plan !== undefined ? plan : (this.searchPlans?.get(String(searchId)) || null);
      let resolvedPlan = storedPlan?.resolvedWork ? storedPlan : null;
      if (
        !resolvedPlan &&
        !storedPlan &&
        keyword &&
        this.channelPoolService &&
        typeof this.channelPoolService.getDataSource === 'function'
      ) {
        const catalogPlan = await this.resolveCatalogPlanForKeyword(keyword);
        if (catalogPlan?.resolvedWork) resolvedPlan = catalogPlan;
      }
      const scoredRows = rows
        .filter((row) => String(row.channel_type || '').toLowerCase() !== 'bot')
        .map((row) => {
          let score = resolvedPlan
            ? catalogMatchScoreForFields(
                [
                  String(row.text || ''),
                  ...catalogMatchFieldsFromMediaMetadata((row as any).media_metadata ?? (row as any).mediaMetadata ?? (row as any).MEDIA_METADATA)
                ],
                resolvedPlan
              ).score
            : keyword
              ? this.scoreOriginalKeyword(String(row.text || ''), keyword)
              : 0;
          if (
            resolvedPlan
            && score > 0
            && !evaluateTitleSpecificity(resolvedPlan.resolvedWork, String(row.text || '')).passes
          ) {
            score = 0;
          }
          return {
            row,
            score,
            dateMs: row.date instanceof Date && Number.isFinite(row.date.getTime()) ? row.date.getTime() : 0,
            messageId: Number(row.message_id || 0)
          };
        });
      scoredRows.sort((a, b) => {
        if (b.score !== a.score) return b.score - a.score;
        if (resolvedPlan && b.dateMs !== a.dateMs) return b.dateMs - a.dateMs;
        if (!resolvedPlan && b.dateMs !== a.dateMs) return b.dateMs - a.dateMs;
        if (b.messageId !== a.messageId) return b.messageId - a.messageId;
        const idDiff = Number(a.row.id || 0) - Number(b.row.id || 0);
        if (idDiff !== 0) return idDiff;
        return 0;
      });
      const groups = new Map<string, { uid: string; title: string; inviteLink: string; messageLinks: string[] }>();
      for (const { row, score } of scoredRows) {
        if (resolvedPlan && score === 0) continue;
        const messageLink = String(row.message_link || '').trim();
        if (!messageLink) continue;
        const channelLink = String(row.channel_link || '').trim();
        const discoveredVia = String(row.discovered_via_link || '').trim();
        const uid = this.getTelegramUidFromMessageLink(messageLink) || String(row.channel || '').trim();
        const title = String(row.discovered_from_channel || row.channel || channelLink || '').trim();
        const inviteLink = discoveredVia || channelLink;
        const key = channelLink || discoveredVia || String(row.channel || '').trim() || messageLink;
        const group = groups.get(key) || { uid, title, inviteLink, messageLinks: [] };
        if (!group.uid && uid) group.uid = uid;
        if (!group.title && title) group.title = title;
        if (!group.inviteLink && inviteLink) group.inviteLink = inviteLink;
        if (!group.messageLinks.includes(messageLink)) group.messageLinks.push(messageLink);
        groups.set(key, group);
      }
      return Array.from(groups.values());
    } catch (err) {
      this.rethrowDurableFailure(err);
      return [];
    }
  }

  async countSearchLinks(searchId: number): Promise<number> {
    if (!Number.isFinite(searchId) || searchId <= 0) return 0;
    try {
      const rows = await this.searchLinkRepo.find({ where: { search_id: searchId } as any });
      return rows.filter((row) => (row.link_type || '').toLowerCase() !== 'related').length;
    } catch (err) {
      this.rethrowDurableFailure(err);
      return 0;
    }
  }

  private async detectChannelMatchSchemaMode(): Promise<'extended' | 'legacy'> {
    this.channelMatchSchemaMode = 'extended';
    return 'extended';
  }

  async persistMatchesToOracle(searchRef: string): Promise<{ total: number; inserted: number; updated: number; failed: number }> {
    const rows = await this.redisStore.getAllMatches(searchRef);
    let inserted = 0;
    let updated = 0;
    let failed = 0;
    const failureSamples: string[] = [];

    for (const row of rows) {
      const channel = this.truncateVarchar(row.channelLink || row.channelKey || '', 128);
      if (!channel || !row.messageId) {
        failed += 1;
        continue;
      }

      const searchIdFromRow = typeof row.searchId === 'number' && Number.isFinite(row.searchId)
        ? row.searchId
        : (/^\d+$/.test(row.searchRef || '') ? Number.parseInt(row.searchRef, 10) : undefined);

      const relatedLinks = row.relatedLinks || [];
      let matchId: number | null = null;

      try {
        const existing = await this.channelRepo.findOne({
          where: {
            search_id: searchIdFromRow ?? null,
            channel,
            message_id: row.messageId
          } as any
        });

        const payload = {
          search_id: searchIdFromRow ?? null,
          channel,
          channel_type: row.channelType || null,
          channel_link: row.channelLink ? this.truncateVarchar(row.channelLink, 512) : null,
          message_link: row.messageLink ? this.truncateVarchar(row.messageLink, 512) : null,
          message_id: row.messageId,
          date: row.messageDate ? new Date(row.messageDate) : new Date(),
          match_reason: row.matchReason || null,
          iteration_no: Number.isFinite(row.iterationNo) ? row.iterationNo : null,
          discovered_via_link: row.discoveredViaLink ? this.truncateVarchar(row.discoveredViaLink, 512) : null,
          discovered_from_message_link: row.discoveredFromMessageLink
            ? this.truncateVarchar(row.discoveredFromMessageLink, 512)
            : null,
          discovered_from_channel: row.discoveredFromChannel
            ? this.truncateVarchar(row.discoveredFromChannel, 128)
            : null,
          text: row.messageText || null,
          links: this.truncateVarchar(JSON.stringify(relatedLinks), 4000),
          media_metadata: row.mediaMetadata ? JSON.stringify(row.mediaMetadata) : null,
          metadata_query: row.metadataQuery ? this.truncateVarchar(row.metadataQuery, 256) : null,
          work_id: row.workId === undefined || row.workId === null || row.workId === '' ? null : Number(row.workId),
          catalog_score: row.catalogScore === undefined || row.catalogScore === null ? null : Number(row.catalogScore),
          catalog_tier: row.catalogTier || null,
          scanned_at: row.scannedAt ? new Date(row.scannedAt) : new Date()
        };

        if (existing) {
          await this.channelRepo.update(existing.id, payload as any);
          matchId = existing.id;
          updated += 1;
        } else {
          const saved = await this.channelRepo.save(payload as any) as ChannelMatchEntity;
          matchId = saved.id;
          inserted += 1;
        }

        if (typeof searchIdFromRow === 'number' && searchIdFromRow > 0) {
          const clientLinks = this.buildClientLinksFromStoredRow({
            channelType: row.channelType,
            channelLink: row.channelLink,
            messageLink: row.messageLink,
            discoveredViaLink: row.discoveredViaLink,
            relatedLinks
          });
          for (const link of clientLinks) {
            await this.upsertSearchLinkRow(
              searchIdFromRow,
              link,
              this.classifyClientLinkType(link),
              matchId
            );
          }
        }
      } catch (err) {
      this.rethrowDurableFailure(err);
        failed += 1;
        const message = err instanceof Error ? err.message : String(err);
        if (failureSamples.length < 5) failureSamples.push(message);
      }
    }

    if (failed > 0 && failureSamples.length) {
      this.logger.warn('Channel match row persistence failures', {
        searchRef,
        failed,
        samples: failureSamples
      });
    }

    return { total: rows.length, inserted, updated, failed };
  }

  public async resolveCatalogPlanForKeyword(
    keyword: string,
    fallbackTermSets?: string[][]
  ): Promise<CatalogSearchPlan> {
    const fallback = fallbackTermSets?.length ? fallbackTermSets : this.buildKeywordTermSets(keyword);
    return this.buildCatalogPlanForKeyword(keyword, fallback);
  }

  public async isResolvedCatalogKeyword(keyword: string): Promise<boolean> {
    const plan = await this.resolveCatalogPlanForKeyword(keyword);
    return plan.status === 'resolved' || Boolean(plan.resolvedWork);
  }

  private async buildCatalogPlanForKeyword(
    keyword: string,
    fallbackTermSets: string[][]
  ): Promise<CatalogSearchPlan> {
    if (!this.channelPoolService || typeof this.channelPoolService.getDataSource !== 'function') {
      return buildUnresolvedCatalogSearchPlan(keyword, fallbackTermSets);
    }
    try {
      const dataSource = await this.channelPoolService.getDataSource();
      return await buildCatalogSearchPlan(keyword, { dataSource, fallbackTermSets });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Catalog search plan fallback to legacy matching', { keyword, error: message });
      return buildUnresolvedCatalogSearchPlan(keyword, fallbackTermSets);
    }
  }

  private async invokePoolTelegramRequest<T>(
    request: any,
    label: string,
    abortSignal?: AbortSignal
  ): Promise<T> {
    let lastError: unknown;
    for (let attempt = 0; attempt < 2; attempt += 1) {
      try {
        return await this.invokeWithTimeout(
          this.client.invoke(request),
          15000,
          label,
          abortSignal
        );
      } catch (err) {
        lastError = err;
        this.rethrowDurableFailure(err);
        this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
        const errAny = err as any;
        const message = `${errAny?.errorMessage || ''} ${errAny?.message || ''}`;
        const isFlood = errAny?.code === 420 || /FLOOD_WAIT|FLOOD_PREMIUM_WAIT/i.test(message);
        if (!isFlood || attempt > 0) throw err;
        // invokeWithTimeout updated the shared rate limiter; the retry waits there.
      }
    }
    throw lastError instanceof Error ? lastError : new Error('Channel pool request failed');
  }

  private resolutionDto(plan: CatalogSearchPlan): Pick<
    KeywordCrawlResultDto,
    'resolutionStatus' | 'resolutionCacheHit' | 'resolutionSource' | 'wikiFallback' | 'resolvedWork' | 'ambiguousOptions' | 'matchedAlias'
  > {
    const work = plan.resolvedWork;
    return {
      resolutionStatus: plan.status,
      resolutionCacheHit: plan.resolutionCacheHit === true,
      resolutionSource: plan.resolutionSource || (plan.resolutionCacheHit ? 'resolution-cache' : 'resolver'),
      wikiFallback: plan.wikiFallback || { attempted: false, disposition: 'not-needed' },
      resolvedWork: work
        ? {
            id: work.id ?? null,
            qid: work.qid ?? null,
            title_fa: work.title_fa ?? null,
            title_en: work.title_en ?? null,
            kind: work.kind ?? null,
            is_animation: work.is_animation ?? null,
            year: work.year !== undefined && work.year !== null ? Number(work.year) : null
          }
        : null,
      ambiguousOptions: plan.status === 'ambiguous'
        ? (plan.alternatives || []).slice(0, 5).map((alt) => ({
            title_fa: alt.title_fa ?? null,
            title_en: alt.title_en ?? null,
            year: alt.year ?? null,
            kind: alt.kind ?? null
          }))
        : [],
      matchedAlias: plan.matchedAlias ?? null
    };
  }

  private async loadCachedWorkMatches(workId: number | string): Promise<ChannelMatchEntity[]> {
    if (!this.channelRepo || typeof this.channelRepo.find !== 'function') return [];
    try {
      const rows = await this.channelRepo.find({
        where: { work_id: workId } as any,
        order: { scanned_at: 'DESC' } as any,
        take: 500
      });
      return Array.isArray(rows) ? rows : [];
    } catch {
      return [];
    }
  }

  private parseJsonValue(value: unknown): unknown {
    if (value === null || value === undefined) return null;
    if (typeof value !== 'string') return value;
    try {
      return JSON.parse(value);
    } catch {
      return null;
    }
  }

  private cachedRowToStoreMatch(
    row: ChannelMatchEntity,
    params: {
      plan: CatalogSearchPlan;
      keyword: string;
      searchRef: string;
      searchId: number;
      workId: number | string;
      scannedAt: number;
    },
    stats?: { guardRejected?: number; markerRejected?: number }
  ): StoreMatchInput | null {
    if (!row) return null;
    const channelKey = String(row.channel || row.channel_link || row.message_link || '').trim();
    const messageId = Number(row.message_id);
    if (!channelKey || !Number.isFinite(messageId) || messageId <= 0) return null;
    const linksRaw = this.parseJsonValue(row.links);
    const relatedLinks = Array.isArray(linksRaw)
      ? linksRaw.map((link) => String(link ?? '')).filter(Boolean)
      : [];
    const metaRaw = this.parseJsonValue(row.media_metadata);
    const mediaMetadata = metaRaw && typeof metaRaw === 'object' && !Array.isArray(metaRaw)
      ? metaRaw as { [key: string]: unknown }
      : undefined;
    let catalogScore = Number(row.catalog_score ?? 0);
    let catalogTier = row.catalog_tier || null;
    if (!Number.isFinite(catalogScore) || catalogScore <= 0) {
      const match = catalogMatchScoreForFields(
        [String(row.text || ''), ...catalogMatchFieldsFromMediaMetadata(mediaMetadata)],
        params.plan
      );
      catalogScore = match.score;
      catalogTier = match.tier;
    }
    if (!Number.isFinite(catalogScore) || catalogScore <= 0) return null;
    const specificity = evaluateTitleSpecificity(params.plan.resolvedWork, String(row.text || ''));
    if (!specificity.passes) {
      if (stats) {
        if (specificity.rejectionReason === 'marker') {
          stats.markerRejected = Number(stats.markerRejected || 0) + 1;
        } else {
          stats.guardRejected = Number(stats.guardRejected || 0) + 1;
        }
      }
      return null;
    }
    const rawReason = String(row.match_reason || '');
    const matchReason: StoreMatchInput['matchReason'] = rawReason === 'keyword_hyperlink'
      || rawReason === 'keyword_video'
      || rawReason === 'keyword_metadata'
      ? rawReason
      : (relatedLinks.length ? 'keyword_hyperlink' : mediaMetadata ? 'keyword_metadata' : 'keyword_video');
    const rawType = String(row.channel_type || '').toLowerCase();
    const channelType: StoredChannelType = rawType === 'channel' || rawType === 'group' || rawType === 'bot'
      ? rawType
      : 'unknown';
    const dateMs = row.date instanceof Date ? row.date.getTime() : Date.parse(String(row.date || ''));
    const rowScannedRaw = row.scanned_at;
    const rowScannedMs = rowScannedRaw instanceof Date
      ? rowScannedRaw.getTime()
      : (typeof rowScannedRaw === 'string' || typeof rowScannedRaw === 'number'
          ? Date.parse(String(rowScannedRaw))
          : NaN);
    return {
      searchRef: params.searchRef,
      searchId: params.searchId > 0 ? params.searchId : undefined,
      keyword: params.keyword,
      channelKey,
      channelType,
      channelLink: row.channel_link || undefined,
      messageId,
      messageLink: row.message_link || undefined,
      messageText: String(row.text || ''),
      messageDate: Number.isFinite(dateMs) ? dateMs : undefined,
      matchReason,
      iterationNo: 0,
      discoveredViaLink: row.discovered_via_link || undefined,
      discoveredFromMessageLink: row.discovered_from_message_link || undefined,
      discoveredFromChannel: row.discovered_from_channel || undefined,
      relatedLinks,
      mediaMetadata,
      metadataQuery: row.metadata_query || params.plan.displayTitle,
      workId: params.workId,
      catalogScore,
      catalogTier,
      scannedAt: Number.isFinite(rowScannedMs) ? rowScannedMs : params.scannedAt
    };
  }

  private async fetchTrendSampleMessage(
    inputPeer: Api.TypeInputPeer,
    messageId: number,
    abortSignal?: AbortSignal
  ): Promise<any | null> {
    if (!Number.isFinite(messageId) || messageId <= 0) return null;
    const history = await this.invokeWithTimeout(
      this.client.invoke(
        new Api.messages.GetHistory({
          peer: inputPeer as any,
          offsetId: messageId + 1,
          addOffset: 0,
          limit: 10,
          maxId: 0,
          minId: 0,
          hash: 0 as any
        } as any)
      ),
      15000,
      'trend_sample_message',
      abortSignal
    );
    const messages = Array.isArray((history as any)?.messages) ? (history as any).messages : [];
    return messages.find((message: any) => Number(message?.id) === messageId) || null;
  }

  private async refetchLatestTrendSampleMatchesWithStats(
    plan: CatalogSearchPlan,
    searchId: number,
    abortSignal?: AbortSignal
  ): Promise<{ matches: PoolScanMessage[]; guardRejected: number; markerRejected: number }> {
    const workId = plan.resolvedWork?.id;
    if (workId === null || workId === undefined || workId === '') {
      return { matches: [], guardRejected: 0, markerRejected: 0 };
    }
    if (!this.trendingService || typeof this.trendingService.getSampleLinksForWork !== 'function') {
      return { matches: [], guardRejected: 0, markerRejected: 0 };
    }
    let links: string[] = [];
    try {
      links = await this.trendingService.getSampleLinksForWork(workId, 5);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Trend sample link read failed', { workId: String(workId), error: message });
      return { matches: [], guardRejected: 0, markerRejected: 0 };
    }
    if (!links.length) return { matches: [], guardRejected: 0, markerRejected: 0 };
    const out: PoolScanMessage[] = [];
    let guardRejected = 0;
    let markerRejected = 0;
    for (const link of links) {
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      const parsed = this.parseTargetLink(link);
      if (!parsed || !parsed.messageId) continue;
      if (parsed.kind !== 'public_message' && parsed.kind !== 'private_message') continue;
      if (isPromoTelegramLink(link)) continue;
      try {
        const chat = await this.resolveChatFromParsedLink(parsed, false, abortSignal);
        if (!chat) continue;
        const chatKey = this.getChatKey(chat);
        if (!chatKey) continue;
        const inputPeer = await this.getInputPeerForChat(chat, chatKey, 'trend_sample_input_peer', abortSignal);
        const rawMessage = await this.fetchTrendSampleMessage(inputPeer, parsed.messageId, abortSignal);
        if (!rawMessage || Number(rawMessage.id) !== parsed.messageId) continue;
        const text = String(rawMessage.message ?? rawMessage.text ?? '');
        const metadata = this.extractMediaMetadata(rawMessage);
        const metadataFields = catalogMatchFieldsFromMediaMetadata(metadata);
        const match = catalogMatchScoreForFields([text, ...metadataFields], plan);
        if (!match || match.score <= 0) continue;
        const specificity = evaluateTitleSpecificity(plan.resolvedWork, text);
        if (!specificity.passes) {
          if (specificity.rejectionReason === 'marker') {
            markerRejected += 1;
          } else {
            guardRejected += 1;
          }
          continue;
        }
        const relatedLinks = this.collectTelegramLinks(
          text,
          Array.isArray(rawMessage.entities) ? rawMessage.entities : [],
          rawMessage.replyMarkup
        ).filter((related) => !this.isInviteLink(related));
        out.push({
          channel: chatKey,
          channelType: this.classifyChatType(chat) === 'group' ? 'group' : 'channel',
          channelLink: this.buildChannelLink(chat),
          messageId: parsed.messageId,
          messageLink: parsed.canonical || this.buildMessageLink(chat, parsed.messageId),
          messageText: text,
          messageDate: Number(rawMessage.date || 0) * 1000,
          relatedLinks,
          mediaMetadata: metadata,
          peer_id: String((chat as any)?.id ?? chatKey),
          message_id: parsed.messageId,
          text,
          title: this.getChatTitle(chat) || chatKey,
          username: this.getChatUsername(chat) || undefined,
          via: 'channel_pool',
          matchScore: match.score,
          matchTier: match.tier
        });
      } catch (err) {
        this.rethrowDurableFailure(err);
        this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Trend sample refetch failed', { link, workId: String(workId), error: message });
      }
    }
    if (out.length || guardRejected > 0 || markerRejected > 0) {
      await this.logStep(searchId, 'trend_sample_refetch_done', {
        workId: String(workId),
        links: links.length,
        verifiedMatches: out.length,
        guard_rejected: guardRejected,
        marker_rejected: markerRejected
      });
    }
    return { matches: out, guardRejected, markerRejected };
  }

  private async refetchLatestTrendSampleMatches(
    plan: CatalogSearchPlan,
    searchId: number,
    abortSignal?: AbortSignal
  ): Promise<PoolScanMessage[]> {
    const result = await this.refetchLatestTrendSampleMatchesWithStats(plan, searchId, abortSignal);
    return result.matches;
  }

  private async tryIncrementalResolvedCrawl(params: {
    plan: CatalogSearchPlan;
    keyword: string;
    searchRef: string;
    searchId: number;
    abortSignal?: AbortSignal;
    deadlineAt: number;
  }): Promise<KeywordCrawlResultDto | null> {
    const work = params.plan.resolvedWork;
    if (!work || work.id === null || work.id === undefined || work.id === '') return null;

    const existingRows = await this.loadCachedWorkMatches(work.id);
    const now = Date.now();
    const decision = decideIncrementalCache(existingRows, {
      workId: work.id,
      now
    });
    await this.logStep(params.searchId, 'iterative_incremental_cache_check', {
      workId: work.id,
      useCache: decision.useCache,
      reason: decision.reason,
      totalCount: decision.totalCount,
      verifiedCount: decision.verifiedCount,
      freshCount: decision.freshCount,
      minMatches: decision.minMatches,
      maxAgeMs: decision.maxAgeMs
    });
    if (!decision.useCache) return null;

    let refreshResult: any = null;
    let poolChannelsScanned = 0;
    let poolRequests = 0;
    let poolTotalRequests = 0;
    let poolRawCandidates = 0;
    let poolDiagnostics: KeywordCrawlResultDto['poolDiagnostics'] = [];
    let promotedAliases = 0;
    let guardRejected = 0;
    let markerRejected = 0;
    if (this.channelPoolService && typeof this.channelPoolService.discoverForPlan === 'function') {
      try {
        refreshResult = await this.channelPoolService.discoverForPlan(params.plan, {
          searchId: params.searchId,
          searchRef: params.searchRef,
          abortSignal: params.abortSignal,
          deadlineAt: params.deadlineAt,
          invoke: (request, label) => this.invokePoolTelegramRequest(request, label, params.abortSignal),
          extractLinks: (text, entities, markup) => this.collectTelegramLinks(text, entities, markup),
          maxChannels: INCREMENTAL_POOL_MAX_CHANNELS,
          maxRequests: INCREMENTAL_POOL_MAX_REQUESTS,
          maxVerified: 30,
          refreshSinceLastMessage: true
        });
        poolChannelsScanned = Number(refreshResult?.scannedChannels || 0);
        poolRequests = Number(refreshResult?.requests || 0);
        poolTotalRequests = Number(refreshResult?.totalRequests || 0);
        poolRawCandidates = Number(refreshResult?.rawCandidates || 0);
        poolDiagnostics = Array.isArray(refreshResult?.diagnostics) ? refreshResult.diagnostics : [];
        promotedAliases = Number(refreshResult?.promotedAliases || 0);
        guardRejected += Number(refreshResult?.guardRejected || 0);
        markerRejected += Number(refreshResult?.markerRejected || 0);
        if (this.channelPoolService && typeof this.channelPoolService.promoteSearchHitChannels === 'function') {
          try {
            await this.channelPoolService.promoteSearchHitChannels();
          } catch {
            // Promotion is best-effort after a refresh scan.
          }
        }
        await this.logStep(params.searchId, 'iterative_incremental_pool_refresh', {
          channels: poolChannelsScanned,
          requests: poolRequests,
          totalRequests: poolTotalRequests,
          rawCandidates: poolRawCandidates,
          matches: Number(refreshResult?.verifiedMatches || 0),
          guard_rejected: Number(refreshResult?.guardRejected || 0),
          marker_rejected: Number(refreshResult?.markerRejected || 0),
          promotedAliases,
          seeds: Array.isArray(refreshResult?.seeds) ? refreshResult.seeds : [],
          diagnostics: poolDiagnostics
        });
      } catch (err) {
        this.rethrowDurableFailure(err);
        this.throwIfAborted(params.abortSignal, 'crawlKeywordIterative');
        const message = err instanceof Error ? err.message : String(err);
        await this.logStep(params.searchId, 'iterative_incremental_pool_refresh_error', { error: message });
      }
    }

    const inputs = new Map<string, StoreMatchInput>();
    let cachedCount = 0;
    const cacheGuardStats: { guardRejected: number; markerRejected: number } = { guardRejected: 0, markerRejected: 0 };
    for (const row of decision.freshMatches as ChannelMatchEntity[]) {
      const input = this.cachedRowToStoreMatch(row, {
        plan: params.plan,
        keyword: params.keyword,
        searchRef: params.searchRef,
        searchId: params.searchId,
        workId: work.id,
        scannedAt: now
      }, cacheGuardStats);
      if (!input) continue;
      const key = `${input.channelKey}:${input.messageId}`;
      if (!inputs.has(key)) {
        inputs.set(key, input);
        cachedCount += 1;
      }
    }
    guardRejected += cacheGuardStats.guardRejected;
    markerRejected += cacheGuardStats.markerRejected;

    let trendSampleMatches: PoolScanMessage[] = [];
    try {
      const trendRefetch = await this.refetchLatestTrendSampleMatchesWithStats(
        params.plan,
        params.searchId,
        params.abortSignal
      );
      trendSampleMatches = trendRefetch.matches;
      guardRejected += trendRefetch.guardRejected;
      markerRejected += trendRefetch.markerRejected;
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Incremental trend sample refetch failed', { error: message });
    }

    let refreshedCount = 0;
    const incrementalPoolMatches = [
      ...(Array.isArray(refreshResult?.matches) ? refreshResult.matches : []),
      ...trendSampleMatches
    ];
    for (const match of incrementalPoolMatches) {
      const messageId = Number(match?.messageId ?? match?.message_id ?? 0);
      const channelKey = String(match?.channel || '').trim();
      if (!channelKey || !Number.isFinite(messageId) || messageId <= 0) continue;
      const key = `${channelKey}:${messageId}`;
      if (inputs.has(key)) continue;
      const mediaMetadata = match?.mediaMetadata && typeof match.mediaMetadata === 'object'
        ? match.mediaMetadata as { [key: string]: unknown }
        : undefined;
      const relatedLinks = Array.isArray(match?.relatedLinks)
        ? match.relatedLinks.map((link: unknown) => String(link ?? '')).filter(Boolean)
        : [];
      inputs.set(key, {
        searchRef: params.searchRef,
        searchId: params.searchId > 0 ? params.searchId : undefined,
        keyword: params.keyword,
        channelKey,
        channelType: match?.channelType === 'group' ? 'group' : 'channel',
        channelLink: match?.channelLink || undefined,
        messageId,
        messageLink: match?.messageLink || undefined,
        messageText: String(match?.messageText ?? match?.text ?? ''),
        messageDate: Number(match?.messageDate || 0),
        matchReason: relatedLinks.length
          ? 'keyword_hyperlink'
          : mediaMetadata
            ? 'keyword_metadata'
            : 'keyword_video',
        iterationNo: 0,
        discoveredViaLink: 'channel_pool',
        discoveredFromChannel: match?.title || channelKey,
        relatedLinks,
        mediaMetadata,
        metadataQuery: params.plan.displayTitle,
        workId: work.id,
        catalogScore: Number(match?.matchScore ?? 0),
        catalogTier: String(match?.matchTier || 'none'),
        scannedAt: now
      });
      refreshedCount += 1;
    }

    const storeInputs = Array.from(inputs.values());
    let stored = 0;
    const clientLinkSet = new Set<string>();
    const relatedLinkSet = new Set<string>();
    for (const input of storeInputs) {
      if (input.messageLink) clientLinkSet.add(input.messageLink);
      for (const link of input.relatedLinks || []) relatedLinkSet.add(link);
      try {
        await this.redisStore.upsertMatch(input);
        stored += 1;
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Incremental match store failed', {
          searchRef: params.searchRef,
          channel: input.channelKey,
          messageId: input.messageId,
          error: message
        });
      }
    }

    const clientLinks = Array.from(clientLinkSet);
    const links = Array.from(relatedLinkSet);
    try {
      await this.redisStore.completeSearchRun(params.searchRef, {
        keyword: params.keyword,
        iterations: 0,
        chatsProcessed: 0,
        messagesStored: stored,
        links: links.length,
        invites: 0,
        clientLinks: clientLinks.length,
        incrementalCacheUsed: true,
        cachedMatches: cachedCount,
        refreshedMatches: refreshedCount
      });
    } catch (err) {
      this.rethrowDurableFailure(err);
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Redis store completeSearchRun failed', { searchRef: params.searchRef, error: message });
    }

    await this.logStep(params.searchId, 'iterative_incremental_cache_done', {
      workId: work.id,
      usedCache: true,
      cachedMatches: cachedCount,
      refreshedMatches: refreshedCount,
      totalMatches: stored,
      poolChannelsScanned,
      requests: Number(refreshResult?.requests || 0),
      guard_rejected: guardRejected,
      marker_rejected: markerRejected
    });
    this.logger.log('Resolved catalog search served incrementally', {
      keyword: params.keyword,
      workId: work.id,
      cachedMatches: cachedCount,
      refreshedMatches: refreshedCount,
      totalMatches: stored,
      poolChannelsScanned,
      requests: Number(refreshResult?.requests || 0),
      guardRejected,
      markerRejected
    });

    return {
      seedPublics: [],
      links,
      clientLinks,
      invites: [],
      chatsProcessed: 0,
      messagesStored: stored,
      iterations: 0,
      ...this.resolutionDto(params.plan),
      poolChannelsScanned,
      poolRequests,
      poolTotalRequests,
      poolRawCandidates,
      poolDiagnostics,
      verifiedMatches: stored,
      guardRejected,
      markerRejected,
      incrementalCacheUsed: true,
      cachedMatches: cachedCount,
      refreshedMatches: refreshedCount,
      promotedAliases
    };
  }

  async crawlKeywordIterative(
    keyword: string,
    searchId: number,
    maxIterationsArg?: number,
    searchRefArg?: string,
    options?: CrawlRunOptions
  ): Promise<KeywordCrawlResultDto> {
    const abortSignal = options?.abortSignal;
    this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
    await this.initUserClient();
    this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
    const searchRef = searchRefArg || (searchId > 0 ? String(searchId) : `tmp_${Date.now()}`);

    const fallbackTermSets = this.buildKeywordTermSets(keyword);
    const plan = await this.buildCatalogPlanForKeyword(keyword, fallbackTermSets);
    if (searchId > 0 && this.searchPlans) {
      this.searchPlans.set(String(searchId), plan);
    }
    const keywordTermSets = plan.resolvedWork ? [] : (plan.keywordTermSets || fallbackTermSets);
    if (!plan.resolvedWork && !keywordTermSets.length && !plan.matchTerms.length) {
      return {
        seedPublics: [],
        links: [],
        clientLinks: [],
        invites: [],
        chatsProcessed: 0,
        messagesStored: 0,
        iterations: 0,
        ...this.resolutionDto(plan),
        poolChannelsScanned: 0,
        verifiedMatches: 0,
        guardRejected: 0,
        markerRejected: 0,
        incrementalCacheUsed: false,
        cachedMatches: 0,
        refreshedMatches: 0
      };
    }
    if (plan.status === 'ambiguous') {
      return {
        seedPublics: [],
        links: [],
        clientLinks: [],
        invites: [],
        chatsProcessed: 0,
        messagesStored: 0,
        iterations: 0,
        ...this.resolutionDto(plan),
        poolChannelsScanned: 0,
        verifiedMatches: 0,
        guardRejected: 0,
        markerRejected: 0,
        incrementalCacheUsed: false,
        cachedMatches: 0,
        refreshedMatches: 0
      };
    }

    try {
      await this.redisStore.upsertSearchRun(searchRef, keyword);
    } catch (err) {
      this.rethrowDurableFailure(err);
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Redis store upsertSearchRun failed', { searchRef, error: message });
    }

    const seedLimit = Number(this.config.get<number>('tgDynamicChatLimit') || 200);
    const pageSize = Math.max(1, Number(this.config.get<number>('crawlSearchPageSize') || 20));
    const maxPagesPerChat = Math.max(
      1,
      Number(this.config.get<number>('crawlSearchPagesPerChat') || 10)
    );
    const maxChatsPerIteration = Math.max(
      5,
      Number(this.config.get<number>('crawlMaxChatsPerIteration') || 15)
    );
    const maxLinksPerIteration = Math.max(
      10,
      Number(this.config.get<number>('crawlMaxLinksPerIteration') || 80)
    );
    const maxStored = Math.max(1, Number(this.config.get<number>('crawlMsgLimit') || 1000));
    const maxRuntimeMs = Math.max(60000, Number(this.config.get<number>('crawlMaxRuntimeMs') || 300000));
    const startedAt = Date.now();
    const deadlineAt = startedAt + maxRuntimeMs;
    const autoJoinInvites = this.config.get<boolean>('crawlAutoJoin') !== false;
    const joinPublicChannels = this.config.get<boolean>('crawlJoinPublic') === true;
    const startBots = this.config.get<boolean>('crawlStartBots') === true;
    const leaveJoinedPrivate = this.config.get<boolean>('crawlLeaveJoinedPrivate') !== false;
    const allowVideoCaptionWithoutLink = this.config.get<boolean>('crawlAllowVideoCaptionWithoutLink') !== false;
    const metadataExpansion = this.config.get<boolean>('crawlMetadataExpansion') !== false;
    const maxMetadataQueries = Math.max(0, Number(this.config.get<number>('crawlMetadataMaxQueries') || 25));
    const seedQueries = plan.resolvedWork
      ? (plan.seedQueries.length ? plan.seedQueries : [keyword.trim()].filter(Boolean))
      : this.buildKeywordSearchQueries(keyword);
    const effectiveSeedQueries = options?.quick ? seedQueries.slice(0, 2) : seedQueries;
    const botBioLinksCache = new Map<string, Promise<string[]>>();
    const resolvedTargetCache = new Map<string, Promise<Api.TypeChat | null>>();
    const getCachedBotBioLinks = (username: string): Promise<string[]> => {
      const key = username.toLowerCase();
      const existing = botBioLinksCache.get(key);
      if (existing) return existing;
      const promise = this.extractBotBioLinks(username, searchId, abortSignal);
      botBioLinksCache.set(key, promise);
      return promise;
    };
    const resolveCachedTarget = (parsed: ParsedTargetLink): Promise<Api.TypeChat | null> => {
      const key = parsed.canonical;
      const existing = resolvedTargetCache.get(key);
      if (existing) return existing;
      const promise = this.resolveParsedLinkForFrontier({
        parsed,
        autoJoinInvites,
        keywordTermSets,
        searchId,
        joinedPrivateChats,
        abortSignal
      });
      resolvedTargetCache.set(key, promise);
      return promise;
    };
    const maxIterations = Math.max(
      1,
      Number(
        maxIterationsArg
        ?? this.config.get<number>('crawlIterations')
        ?? this.config.get<number>('crawlDepth')
        ?? 5
      )
    );

    const incrementalResult = await this.tryIncrementalResolvedCrawl({
      plan,
      keyword,
      searchRef,
      searchId,
      abortSignal,
      deadlineAt
    });
    if (incrementalResult) return incrementalResult;

    const seedChats = new Map<string, Api.TypeChat>();
    const seedChatsById = new Map<string, Api.TypeChat>();
    const seedGlobalMessages = new Map<string, any>();
    const rememberSeedChat = (chat: Api.TypeChat): string | undefined => {
      const chatId = (chat as any)?.id;
      if (chatId !== undefined && chatId !== null) seedChatsById.set(String(chatId), chat);
      return this.getChatKey(chat);
    };
    await this.logStep(searchId, 'iterative_seed_start', { keyword, maxIterations, seedQueries: effectiveSeedQueries });

    for (const seedQuery of effectiveSeedQueries) {
          if (!options?.quick) {
            try {
              const byName = await this.invokeWithTimeout(
                this.client.invoke(
                  new Api.contacts.Search({ q: seedQuery, limit: seedLimit })
                ),
                20000,
                'iterative_seed_contacts_search',
                abortSignal
              );
              for (const chat of byName.chats || []) {
                const key = rememberSeedChat(chat);
                if (key) seedChats.set(key, chat);
              }
              for (const user of (byName as any).users || []) {
                const key = rememberSeedChat(user as Api.TypeChat);
                if (key) seedChats.set(key, user as Api.TypeChat);
              }
              await this.logStep(searchId, 'iterative_seed_contacts', { query: seedQuery, count: seedChats.size });
            } catch (err) {
              this.rethrowDurableFailure(err);
              this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
              const message = err instanceof Error ? err.message : String(err);
              await this.logStep(searchId, 'iterative_seed_contacts_error', { query: seedQuery, error: message });
            }
          }

      try {
        const globalPages = plan.resolvedWork ? 3 : 1;
        let offsetDate = 0;
        let offsetId = 0;
        let globalMessagesSeen = 0;
        for (let globalPage = 0; globalPage < globalPages; globalPage++) {
          const global = await this.invokeWithTimeout(
            this.client.invoke(
              new Api.messages.SearchGlobal({
                q: seedQuery,
                offsetDate: offsetDate as any,
                offsetPeer: new Api.InputPeerEmpty(),
                offsetId: offsetId as any,
                limit: Math.min(100, seedLimit),
                filter: new Api.InputMessagesFilterEmpty()
              } as any)
            ),
            20000,
            'iterative_seed_global_search',
            abortSignal
          );
          const globalAny = global as any;
          for (const chat of globalAny.chats || []) {
            const key = rememberSeedChat(chat);
            if (key) seedChats.set(key, chat);
          }
          for (const user of globalAny.users || []) {
            const key = rememberSeedChat(user as Api.TypeChat);
            if (key) seedChats.set(key, user as Api.TypeChat);
          }
          const pageMessages = Array.isArray(globalAny.messages) ? globalAny.messages : [];
          for (const message of pageMessages) {
            if (message && message.id !== undefined && message.id !== null) {
              const peerAny = (message as any).peerId || {};
              const peerId = peerAny.channelId ?? peerAny.chatId ?? peerAny.userId ?? '';
              seedGlobalMessages.set(`${peerId}:${Number(message.id)}`, message);
            }
          }
          globalMessagesSeen += pageMessages.length;
          if (!pageMessages.length || pageMessages.length < Math.min(100, seedLimit)) break;
          const lastMessage = pageMessages[pageMessages.length - 1];
          const nextOffsetDate = Number(lastMessage?.date || 0);
          const nextOffsetId = Number(lastMessage?.id || 0);
          if (nextOffsetDate === offsetDate && nextOffsetId === offsetId) break;
          offsetDate = nextOffsetDate;
          offsetId = nextOffsetId;
        }
        await this.logStep(searchId, 'iterative_seed_global', { query: seedQuery, count: seedChats.size, messages: globalMessagesSeen });
      } catch (err) {
      this.rethrowDurableFailure(err);
        this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
        const message = err instanceof Error ? err.message : String(err);
        await this.logStep(searchId, 'iterative_seed_global_error', { query: seedQuery, error: message });
      }
    }

    const seedPublics: string[] = [];
    const discoveredLinks = new Set<string>();
    const clientLinks = new Set<string>();
    const discoveredInvites = new Set<string>();
    const metadataQueries = new Set<string>();
    const processedMetadataQueries = new Set<string>();
    for (const chat of seedChats.values()) {
      const username = 'username' in chat ? chat.username : undefined;
      if (!username) continue;
      const link = this.normalizeLink(`https://t.me/${username}`);
      seedPublics.push(link);
      discoveredLinks.add(link);
    }
    await this.logStep(searchId, 'iterative_seed_publics_ready', { count: seedPublics.length });

    let chatsProcessed = 0;
    let messagesStored = 0;
    let iterations = 0;
    let poolChannelsScanned = 0;
    let poolRequests = 0;
    let poolTotalRequests = 0;
    let poolRawCandidates = 0;
    let poolDiagnostics: KeywordCrawlResultDto['poolDiagnostics'] = [];
    let verifiedMatches = 0;
    let guardRejected = 0;
    let markerRejected = 0;
    const recordedHitChats = new Set<string>();
    const storedMessageKeys = new Set<string>();
    let globalSeedStored = 0;

    for (const seedMessage of seedGlobalMessages.values()) {
      if (messagesStored >= maxStored) break;
      const msgAny: any = seedMessage;
      const peerAny = msgAny.peerId || {};
      const peerId = peerAny.channelId ?? peerAny.chatId ?? peerAny.userId;
      const chat = peerId !== undefined && peerId !== null ? seedChatsById.get(String(peerId)) : undefined;
      if (!chat) continue;
      const chatType = this.classifyChatType(chat);
      if (chatType !== 'channel' && chatType !== 'group') continue;
      const chatKey = this.getChatKey(chat) || String(peerId);
      const messageKey = `${chatKey}:${Number(msgAny.id)}`;
      if (storedMessageKeys.has(messageKey)) continue;
      const text = String(msgAny.message || '');
      const mediaMetadata = this.extractMediaMetadata(msgAny);
      const metadataText = this.mediaMetadataToText(mediaMetadata);
      let textCatalogMatch: ReturnType<typeof catalogMatchScore> | null = null;
      let metadataCatalogMatch: ReturnType<typeof catalogMatchScore> | null = null;
      const mediaMatchFields = catalogMatchFieldsFromMediaMetadata(mediaMetadata);
      const textKeywordMatch = plan.resolvedWork
        ? Boolean(textCatalogMatch = catalogMatchScore(text, plan)) && textCatalogMatch!.score > 0
        : this.messageContainsAnyKeyword(text, keywordTermSets);
      const metadataKeywordMatch = metadataExpansion && (
        plan.resolvedWork
          ? (mediaMatchFields.length > 0 && Boolean(metadataCatalogMatch = catalogMatchScoreForFields(mediaMatchFields, plan)) && metadataCatalogMatch!.score > 0)
          : this.messageContainsAnyKeyword(metadataText, keywordTermSets)
      );
      const messageKeywordMatch = textKeywordMatch || metadataKeywordMatch;
      if (!messageKeywordMatch) continue;
      if (plan.resolvedWork) {
        const specificity = evaluateTitleSpecificity(plan.resolvedWork, text);
        if (!specificity.passes) {
          if (specificity.rejectionReason === 'marker') markerRejected += 1;
          else guardRejected += 1;
          continue;
        }
      }
      const activeCatalogMatch = plan.resolvedWork
        ? ((textCatalogMatch && textCatalogMatch.score > 0 ? textCatalogMatch : metadataCatalogMatch))
        : null;
      const chatUsername = this.getChatUsername(chat);
      const chatTitle = this.getChatTitle(chat);
      const chatChannelLink = this.buildChannelLink(chat);
      const selfPublicLink = chatUsername
        ? this.canonicalizeTelegramLink(`https://t.me/${chatUsername}`)
        : null;
      const messageLink = this.buildMessageLink(chat, msgAny.id);
      const links = this.collectTelegramLinks(text, msgAny.entities || [], msgAny.replyMarkup);
      const filteredLinks = links.filter((normalized) => !selfPublicLink || normalized !== selfPublicLink);
      const videoCaptionMatch = allowVideoCaptionWithoutLink && this.isVideoOrClipMessage(msgAny);
      const metadataMediaMatch = metadataKeywordMatch && Boolean(mediaMetadata);
      if (!filteredLinks.length && !videoCaptionMatch && !metadataMediaMatch) continue;
      for (const normalized of filteredLinks) {
        discoveredLinks.add(normalized);
        if (this.isInviteLink(normalized)) discoveredInvites.add(normalized);
      }
      const matchReason: 'keyword_hyperlink' | 'keyword_video' | 'keyword_metadata' = filteredLinks.length
        ? 'keyword_hyperlink'
        : metadataMediaMatch
          ? 'keyword_metadata'
          : 'keyword_video';
      try {
        await this.redisStore.upsertMatch({
          searchRef,
          searchId: searchId > 0 ? searchId : undefined,
          keyword,
          channelKey: chatKey,
          channelType: chatType,
          channelLink: chatChannelLink,
          messageId: msgAny.id,
          messageLink,
          messageText: text,
          messageDate: Number(msgAny.date || 0) * 1000,
          matchReason,
          iterationNo: 1,
          discoveredViaLink: 'global_search',
          discoveredFromMessageLink: messageLink,
          discoveredFromChannel: chatTitle || chatChannelLink || chatKey,
          relatedLinks: filteredLinks,
          mediaMetadata,
          metadataQuery: metadataKeywordMatch ? keyword : undefined,
          workId: plan.resolvedWork?.id ?? null,
          catalogScore: activeCatalogMatch?.score ?? null,
          catalogTier: activeCatalogMatch?.tier ?? null,
          scannedAt: Date.now()
        });
      } catch (err) {
        this.rethrowDurableFailure(err);
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Redis store upsertMatch failed for global seed', { searchRef, chat: chatKey, error: message });
      }
      storedMessageKeys.add(messageKey);
      if (messageLink) clientLinks.add(messageLink);
      messagesStored += 1;
      globalSeedStored += 1;
      if (messageKeywordMatch) verifiedMatches += 1;
    }
    if (globalSeedStored > 0) {
      await this.logStep(searchId, 'iterative_global_seed_matches', { stored: globalSeedStored });
    }

    if (options?.quick) {
      await this.logStep(searchId, 'iterative_quick_done', { links: discoveredLinks.size, chats: seedChats.size });
      const allLinks = Array.from(discoveredLinks);
      return {
        seedPublics: Array.from(seedPublics),
        links: allLinks,
        clientLinks: allLinks,
        invites: [],
        chatsProcessed: seedChats.size,
        messagesStored: 0,
        iterations: 1,
        ...this.resolutionDto(plan),
        poolChannelsScanned: 0,
        verifiedMatches: 0,
        guardRejected: 0,
        markerRejected: 0,
        incrementalCacheUsed: false,
        cachedMatches: 0,
        refreshedMatches: 0
      };
    }

    if (this.channelPoolService && typeof this.channelPoolService.discoverForPlan === 'function' && plan.matchTerms.length) {
      try {
        const excludePeerIds = new Set<string>();
        for (const chat of seedChats.values()) {
          const chatId = (chat as any)?.id;
          if (chatId !== undefined && chatId !== null) excludePeerIds.add(String(chatId));
        }
        const poolMaxChannels = Math.max(
          1,
          Number(this.config.get<number>('channelPoolMaxChannels') || DEFAULT_CHANNEL_POOL_MAX_CHANNELS)
        );
        const poolMaxRequests = Math.max(
          1,
          Number(
            this.config.get<number>('channelPoolMaxRequests')
            || Math.max(DEFAULT_CHANNEL_POOL_REQUEST_LIMIT, poolMaxChannels * 2)
          )
        );
        const poolResult = await this.channelPoolService.discoverForPlan(plan, {
          searchId,
          searchRef,
          abortSignal,
          deadlineAt,
          excludePeerIds,
          invoke: (request, label) => this.invokePoolTelegramRequest(request, label, abortSignal),
          verifyText: plan.resolvedWork
            ? undefined
            : (text: string) => this.messageContainsAnyKeyword(text, keywordTermSets),
          extractLinks: (text, entities, markup) => this.collectTelegramLinks(text, entities, markup),
          maxChannels: poolMaxChannels,
          maxRequests: poolMaxRequests,
          maxVerified: Number(this.config.get<number>('channelPoolMaxVerified') || 30)
        });
        poolChannelsScanned = poolResult.scannedChannels;
        poolRequests = Number(poolResult.requests || 0);
        poolTotalRequests = Number(poolResult.totalRequests || 0);
        poolRawCandidates = Number(poolResult.rawCandidates || 0);
        poolDiagnostics = Array.isArray(poolResult.diagnostics) ? poolResult.diagnostics : [];
        guardRejected += Number(poolResult.guardRejected || 0);
        markerRejected += Number(poolResult.markerRejected || 0);
        let trendSampleMatches: PoolScanMessage[] = [];
        try {
          const trendRefetch = await this.refetchLatestTrendSampleMatchesWithStats(plan, searchId, abortSignal);
          trendSampleMatches = trendRefetch.matches;
          guardRejected += trendRefetch.guardRejected;
          markerRejected += trendRefetch.markerRejected;
        } catch (err) {
          this.rethrowDurableFailure(err);
          this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
          const message = err instanceof Error ? err.message : String(err);
          this.logger.warn('Trend sample refetch failed', { error: message });
        }
        const poolMatches = [
          ...(Array.isArray(poolResult.matches) ? poolResult.matches : []),
          ...trendSampleMatches
        ];
        for (const match of poolMatches) {
          if (messagesStored >= maxStored) break;
          for (const link of match.relatedLinks || []) {
            discoveredLinks.add(link);
            if (this.isInviteLink(link)) discoveredInvites.add(link);
          }
          if (match.messageLink) clientLinks.add(match.messageLink);
          try {
            await this.redisStore.upsertMatch({
              searchRef,
              searchId: searchId > 0 ? searchId : undefined,
              keyword,
              channelKey: match.channel,
              channelType: match.channelType,
              channelLink: match.channelLink,
              messageId: match.messageId,
              messageLink: match.messageLink,
              messageText: match.messageText,
              messageDate: match.messageDate,
              matchReason: match.relatedLinks.length
                ? 'keyword_hyperlink'
                : match.mediaMetadata
                  ? 'keyword_metadata'
                  : 'keyword_video',
              iterationNo: 1,
              discoveredViaLink: 'channel_pool',
              discoveredFromChannel: match.title || match.channel,
              relatedLinks: match.relatedLinks || [],
              mediaMetadata: match.mediaMetadata,
              metadataQuery: plan.displayTitle,
              workId: plan.resolvedWork?.id ?? null,
              catalogScore: match.matchScore,
              catalogTier: match.matchTier,
              scannedAt: Date.now()
            });
            messagesStored += 1;
            verifiedMatches += 1;
          } catch (err) {
            this.rethrowDurableFailure(err);
            const message = err instanceof Error ? err.message : String(err);
            this.logger.warn('Channel pool match store failed', {
              searchRef,
              channel: match.channel,
              messageId: match.messageId,
              error: message
            });
          }
        }
        await this.logStep(searchId, 'iterative_channel_pool_done', {
          channels: poolResult.scannedChannels,
          requests: poolResult.requests,
          totalRequests: poolResult.totalRequests,
          rawCandidates: poolResult.rawCandidates,
          seeds: poolResult.seeds,
          matches: Number(poolResult.verifiedMatches || 0) + trendSampleMatches.length,
          trendSampleMatches: trendSampleMatches.length,
          guard_rejected: guardRejected,
          marker_rejected: markerRejected,
          learnedAliases: poolResult.learnedAliases,
          promotedAliases: poolResult.promotedAliases,
          candidates: poolResult.candidates,
          diagnostics: poolResult.diagnostics
        });
      } catch (err) {
        this.rethrowDurableFailure(err);
        this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
        const message = err instanceof Error ? err.message : String(err);
        await this.logStep(searchId, 'iterative_channel_pool_error', { error: message });
      }
    }

    if (!seedChats.size) {
      await this.logStep(searchId, 'iterative_seed_empty');
      const emptyIterations = messagesStored > 0 ? 1 : 0;
      try {
        await this.redisStore.completeSearchRun(searchRef, {
          keyword,
          iterations: emptyIterations,
          chatsProcessed: 0,
          messagesStored,
          links: discoveredLinks.size,
          invites: discoveredInvites.size,
          clientLinks: clientLinks.size
        });
      } catch (err) {
      this.rethrowDurableFailure(err);
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Redis store completeSearchRun failed', { searchRef, error: message });
      }
      return {
        seedPublics: [],
        links: Array.from(discoveredLinks),
        clientLinks: Array.from(clientLinks),
        invites: Array.from(discoveredInvites),
        chatsProcessed: 0,
        messagesStored,
        iterations: emptyIterations,
        ...this.resolutionDto(plan),
        poolChannelsScanned,
        poolRequests,
        poolTotalRequests,
        poolRawCandidates,
        poolDiagnostics,
        verifiedMatches,
        guardRejected,
        markerRejected,
        incrementalCacheUsed: false,
        cachedMatches: 0,
        refreshedMatches: 0
      };
    }

    const visitedChats = new Set<string>();
    const processedLinks = new Set<string>();
    const joinedPrivateChats = new Map<string, Api.TypeChat>();
    const startedBots = new Set<string>();
    let frontier: FrontierChatState[] = Array.from(seedChats.values())
      .map((chat) => ({ chat }))
      .sort((a, b) => this.getChatKey(a.chat).localeCompare(this.getChatKey(b.chat)));

    while (frontier.length && iterations < maxIterations && messagesStored < maxStored) {
      this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
      if (Date.now() > deadlineAt) {
        await this.logStep(searchId, 'iterative_runtime_timeout', {
          maxRuntimeMs,
          elapsedMs: Date.now() - startedAt,
          iterations,
          chatsProcessed,
          messagesStored
        });
        break;
      }
      iterations += 1;
      await this.logStep(searchId, 'iterative_round_start', {
        iteration: iterations,
        frontier: frontier.length,
        stored: messagesStored,
        links: discoveredLinks.size
      });

      const linksFromIteration = new Map<string, {
        discoveredFromMessageLink?: string;
        discoveredFromChannel?: string;
      }>();

      let chatsThisIteration = 0;
      for (const frontierItem of frontier) {
        this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
        if (chatsThisIteration >= maxChatsPerIteration) {
          await this.logStep(searchId, 'iterative_chats_cap_reached', {
            iteration: iterations,
            chatsThisIteration,
            maxChatsPerIteration,
            remainingInFrontier: frontier.length - chatsThisIteration
          });
          break;
        }
        const chat = frontierItem.chat;
        if (Date.now() > deadlineAt) {
          await this.logStep(searchId, 'iterative_runtime_timeout_in_round', {
            maxRuntimeMs,
            elapsedMs: Date.now() - startedAt,
            iteration: iterations,
            chatsProcessed,
            messagesStored
          });
          break;
        }
        if (messagesStored >= maxStored) break;

        const chatKey = this.getChatKey(chat);
        const chatUsername = this.getChatUsername(chat);
        const chatTitle = this.getChatTitle(chat);
        const chatChannelLink = this.buildChannelLink(chat);
        const selfPublicLink = chatUsername
          ? this.canonicalizeTelegramLink(`https://t.me/${chatUsername}`)
          : null;
        const canJoinChannel = String((chat as any)?._ || '').toLowerCase().includes('channel');
        if (!chatKey || visitedChats.has(chatKey)) continue;
        visitedChats.add(chatKey);
        chatsProcessed += 1;
        chatsThisIteration += 1;

        await this.logStep(searchId, 'iterative_chat_start', {
          iteration: iterations,
          chat: chatKey
        });

        let joinRetriedAfterAccessError = false;
        if (canJoinChannel && joinPublicChannels) {
          await this.tryJoinChat(chat, searchId, 'iterative_chat_prejoin', abortSignal);
        }

        if (startBots && chatUsername && this.classifyChatType(chat) === 'bot') {
          const botKey = chatUsername.toLowerCase();
          if (!startedBots.has(botKey)) {
            startedBots.add(botKey);
            await this.startBotIfNeeded(chatUsername, undefined, searchId, abortSignal);
          }
        }

        let inputPeer: Api.TypeInputPeer;
        try {
          inputPeer = await this.getInputPeerForChat(chat, chatKey, 'iterative_chat_input_peer', abortSignal);
        } catch (err) {
      this.rethrowDurableFailure(err);
          this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
          const message = err instanceof Error ? err.message : String(err);
          await this.logStep(searchId, 'iterative_chat_input_peer_error', {
            chat: chatKey,
            error: message
          });
          continue;
        }

        let offsetId = 0;
        let pages = 0;
        let previousSig = '';

        while (pages < maxPagesPerChat && messagesStored < maxStored) {
          this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
          if (Date.now() > deadlineAt) {
            await this.logStep(searchId, 'iterative_runtime_timeout_in_chat', {
              maxRuntimeMs,
              elapsedMs: Date.now() - startedAt,
              iteration: iterations,
              chat: chatKey,
              pages,
              messagesStored
            });
            break;
          }
          await this.logStep(searchId, 'iterative_chat_page_request', {
            iteration: iterations,
            chat: chatKey,
            offsetId,
            pages
          });
          let msgs: Api.Message[] = [];
          try {
            msgs = await this.fetchHistoryPage(
              inputPeer,
              offsetId,
              pageSize,
              15000,
              abortSignal,
              chatKey + ':' + offsetId + ':' + pageSize
            );
          } catch (err) {
      this.rethrowDurableFailure(err);
            this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
            const message = err instanceof Error ? err.message : String(err);
            if (
              this.isAccessDeniedError(message)
              && canJoinChannel
              && joinPublicChannels
              && !joinRetriedAfterAccessError
            ) {
              joinRetriedAfterAccessError = true;
              const joined = await this.tryJoinChat(chat, searchId, 'iterative_chat_access', abortSignal);
              if (joined) {
                await this.logStep(searchId, 'iterative_chat_retry_after_join', {
                  chat: chatKey,
                  iteration: iterations,
                  offsetId,
                  pages
                });
                try {
                  this.inputPeerCache.delete(chatKey);
                  inputPeer = await this.getInputPeerForChat(chat, chatKey, 'iterative_chat_input_peer_retry', abortSignal);
                } catch (retryErr) {
                  this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
                  const retryMessage = retryErr instanceof Error ? retryErr.message : String(retryErr);
                  await this.logStep(searchId, 'iterative_chat_input_peer_retry_error', {
                    chat: chatKey,
                    error: retryMessage
                  });
                  break;
                }
                continue;
              }
            }
            await this.logStep(searchId, 'iterative_chat_page_error', {
              chat: chatKey,
              offsetId,
              error: message
            });
            break;
          }

          if (!msgs.length) break;

          const firstId = msgs[0].id;
          const lastId = msgs[msgs.length - 1].id;
          const sig = `${firstId}:${lastId}:${msgs.length}`;
          if (sig === previousSig || lastId === offsetId) {
            await this.logStep(searchId, 'iterative_chat_page_stalled', { chat: chatKey, sig });
            break;
          }
          previousSig = sig;

          for (const msg of msgs) {
            const msgAny = msg as any;
            const historyMessageKey = `${chatKey}:${Number(msgAny.id)}`;
            if (storedMessageKeys.has(historyMessageKey)) continue;
            const text = String(msgAny.message || '');
            const mediaMetadata = this.extractMediaMetadata(msgAny);
            const metadataText = this.mediaMetadataToText(mediaMetadata);
            let textCatalogMatch: ReturnType<typeof catalogMatchScore> | null = null;
            let metadataCatalogMatch: ReturnType<typeof catalogMatchScore> | null = null;
            const mediaMatchFields = catalogMatchFieldsFromMediaMetadata(mediaMetadata);
            const textKeywordMatch = plan.resolvedWork
              ? Boolean(textCatalogMatch = catalogMatchScore(text, plan)) && textCatalogMatch!.score > 0
              : this.messageContainsAnyKeyword(text, keywordTermSets);
            const metadataKeywordMatch = metadataExpansion && (
              plan.resolvedWork
                ? (mediaMatchFields.length > 0 && Boolean(metadataCatalogMatch = catalogMatchScoreForFields(mediaMatchFields, plan)) && metadataCatalogMatch!.score > 0)
                : this.messageContainsAnyKeyword(metadataText, keywordTermSets)
            );
            const messageKeywordMatch = textKeywordMatch || metadataKeywordMatch;
            if (!messageKeywordMatch) continue;
            if (plan.resolvedWork) {
              const specificity = evaluateTitleSpecificity(plan.resolvedWork, text);
              if (!specificity.passes) {
                if (specificity.rejectionReason === 'marker') {
                  markerRejected += 1;
                } else {
                  guardRejected += 1;
                }
                continue;
              }
            }
            const activeCatalogMatch = plan.resolvedWork
              ? ((textCatalogMatch && textCatalogMatch.score > 0 ? textCatalogMatch : metadataCatalogMatch))
              : null;

            const chatType = this.classifyChatType(chat);
            const messageLink = this.buildMessageLink(chat, msgAny.id);
            const links = this.collectTelegramLinks(
              text,
              msgAny.entities || [],
              msgAny.replyMarkup
            );

            const filteredLinks = links.filter((normalized) =>
              !selfPublicLink || normalized !== selfPublicLink
            );
            const videoCaptionMatch = allowVideoCaptionWithoutLink && this.isVideoOrClipMessage(msgAny);
            const metadataMediaMatch = metadataKeywordMatch && Boolean(mediaMetadata);
            if (!filteredLinks.length && !videoCaptionMatch && !metadataMediaMatch) continue;

            if (filteredLinks.length) {
              for (const normalized of filteredLinks) {
                discoveredLinks.add(normalized);
                if (!linksFromIteration.has(normalized)) {
                  linksFromIteration.set(normalized, {
                    discoveredFromMessageLink: messageLink,
                    discoveredFromChannel: chatChannelLink || chatKey
                  });
                }
                if (this.isInviteLink(normalized)) discoveredInvites.add(normalized);
              }
            }

            if (metadataExpansion && mediaMetadata && metadataQueries.size < maxMetadataQueries) {
              for (const query of this.buildMetadataQueries(mediaMetadata)) {
                if (metadataQueries.size >= maxMetadataQueries) break;
                const queryMatches = plan.resolvedWork
                  ? catalogMatchScore(query, plan).score > 0
                  : this.messageContainsAnyKeyword(query, keywordTermSets);
                if (!queryMatches) metadataQueries.add(query);
              }
            }

            const matchReason: 'keyword_hyperlink' | 'keyword_video' | 'keyword_metadata' = filteredLinks.length
              ? 'keyword_hyperlink'
              : metadataMediaMatch
                ? 'keyword_metadata'
                : 'keyword_video';

            if (
              messageKeywordMatch
              && (chatType === 'channel' || chatType === 'group')
              && this.channelPoolService
              && typeof this.channelPoolService.recordVerifiedChannelHit === 'function'
            ) {
              const peerId = String((chat as any)?.id ?? '').trim();
              if (/^-?\d+$/.test(peerId) && !recordedHitChats.has(peerId)) {
                recordedHitChats.add(peerId);
                try {
                  await this.channelPoolService.recordVerifiedChannelHit({
                    peerId,
                    title: chatTitle,
                    username: chatUsername || null,
                    kind: chatType,
                    isPrivate: !chatUsername,
                    searchId: searchId > 0 ? searchId : null
                  });
                } catch (err) {
                  const message = err instanceof Error ? err.message : String(err);
                  this.logger.warn('Verified channel hit hook failed', { chat: chatKey, error: message });
                }
              }
            }

            if (
              plan.resolvedWork
              && activeCatalogMatch
              && this.channelPoolService
              && typeof this.channelPoolService.learnFromMatch === 'function'
            ) {
              try {
                await this.channelPoolService.learnFromMatch(plan, activeCatalogMatch, {
                  peerId: String((chat as any)?.id ?? chatKey),
                  messageId: Number(msgAny.id),
                  sourceChat: chatUsername || chatTitle || chatKey
                });
              } catch (err) {
                const message = err instanceof Error ? err.message : String(err);
                this.logger.warn('Learned alias hook failed', { chat: chatKey, error: message });
              }
            }

            try {
              await this.redisStore.upsertMatch({
                searchRef,
                searchId: searchId > 0 ? searchId : undefined,
                keyword,
                channelKey: chatKey,
                channelType: chatType,
                channelLink: chatChannelLink,
                messageId: msgAny.id,
                messageLink,
                messageText: text,
                messageDate: Number(msgAny.date || 0) * 1000,
                matchReason,
                iterationNo: iterations,
                discoveredViaLink: frontierItem.discoveredViaLink,
                discoveredFromMessageLink: frontierItem.discoveredFromMessageLink,
                discoveredFromChannel: chatTitle || frontierItem.discoveredFromChannel,
                relatedLinks: filteredLinks,
                mediaMetadata,
                metadataQuery: metadataKeywordMatch ? keyword : undefined,
                workId: plan.resolvedWork?.id ?? null,
                catalogScore: activeCatalogMatch?.score ?? null,
                catalogTier: activeCatalogMatch?.tier ?? null,
                scannedAt: Date.now()
              });
            } catch (err) {
      this.rethrowDurableFailure(err);
              const message = err instanceof Error ? err.message : String(err);
              this.logger.warn('Redis store upsertMatch failed', {
                searchRef,
                chat: chatKey,
                messageId: msgAny.id,
                error: message
              });
            }

            if (chatType === 'bot') {
              if (chatChannelLink) clientLinks.add(chatChannelLink);
            } else if (messageLink) {
              clientLinks.add(messageLink);
            }

            storedMessageKeys.add(historyMessageKey);
            messagesStored += 1;
            if (messageKeywordMatch) verifiedMatches += 1;
            if (messagesStored >= maxStored) break;
          }

          pages += 1;
          offsetId = lastId;
        }

        let bioLinksPromise = this.chatBioLinksCache.get(chatKey);
        if (!bioLinksPromise) {
          bioLinksPromise = this.extractChatBioLinks(chat, searchId, abortSignal);
          this.chatBioLinksCache.set(chatKey, bioLinksPromise);
        }
        const bioLinks = await bioLinksPromise;
        for (const bioLink of bioLinks) {
          if (selfPublicLink && bioLink === selfPublicLink) continue;
          discoveredLinks.add(bioLink);
          if (!linksFromIteration.has(bioLink)) {
            linksFromIteration.set(bioLink, {
              discoveredFromMessageLink: frontierItem.discoveredFromMessageLink,
              discoveredFromChannel: chatChannelLink || chatKey
            });
          }
          if (this.isInviteLink(bioLink)) discoveredInvites.add(bioLink);
        }

        await this.logStep(searchId, 'iterative_chat_done', {
          iteration: iterations,
          chat: chatKey,
          pages,
          stored: messagesStored
        });
      }

      const nextFrontierMap = new Map<string, FrontierChatState>();
      let linksProcessedThisIteration = 0;
      for (const [link, origin] of linksFromIteration.entries()) {
        this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
        if (Date.now() > deadlineAt) {
          await this.logStep(searchId, 'iterative_runtime_timeout_in_links', {
            maxRuntimeMs,
            elapsedMs: Date.now() - startedAt,
            iteration: iterations,
            linksProcessedThisIteration,
            linksPending: linksFromIteration.size - linksProcessedThisIteration
          });
          break;
        }
        if (linksProcessedThisIteration >= maxLinksPerIteration) {
          await this.logStep(searchId, 'iterative_links_cap_reached', {
            iteration: iterations,
            linksProcessedThisIteration,
            maxLinksPerIteration,
            linksPending: linksFromIteration.size - linksProcessedThisIteration
          });
          break;
        }
        linksProcessedThisIteration += 1;
        if (processedLinks.has(link)) continue;
        processedLinks.add(link);
        const parsed = this.parseTargetLink(link);
        if (!parsed) continue;

        if (parsed.kind === 'bot') {
          const botClientLink = this.toClientLinkFromParsedTarget(parsed);
          if (botClientLink) clientLinks.add(botClientLink);
          if (startBots && parsed.username) {
            const botKey = parsed.username.toLowerCase();
            if (!startedBots.has(botKey)) {
              startedBots.add(botKey);
              await this.startBotIfNeeded(parsed.username, parsed.botStartParam, searchId, abortSignal);
            }
          }
          if (parsed.username) {
            const botBioLinks = await getCachedBotBioLinks(parsed.username);
            for (const botBioLink of botBioLinks) {
              this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
              if (Date.now() > deadlineAt) break;
              if (processedLinks.has(botBioLink)) continue;
              processedLinks.add(botBioLink);
              discoveredLinks.add(botBioLink);
              clientLinks.add(botBioLink);
              if (this.isInviteLink(botBioLink)) discoveredInvites.add(botBioLink);

              const parsedBio = this.parseTargetLink(botBioLink);
              if (!parsedBio) continue;
              if (parsedBio.kind === 'bot') {
                const botClientLink = this.toClientLinkFromParsedTarget(parsedBio);
                if (botClientLink) clientLinks.add(botClientLink);
                continue;
              }
              const resolvedBio = await resolveCachedTarget(parsedBio);
              if (!resolvedBio) continue;

              const bioKey = this.getChatKey(resolvedBio);
              if (!bioKey || visitedChats.has(bioKey) || nextFrontierMap.has(bioKey)) continue;
              nextFrontierMap.set(bioKey, {
                chat: resolvedBio,
                discoveredViaLink: parsedBio.canonical,
                discoveredFromMessageLink: origin.discoveredFromMessageLink,
                discoveredFromChannel: origin.discoveredFromChannel
              });
            }
          }
          continue;
        }

        const resolved = await resolveCachedTarget(parsed);
        if (!resolved) continue;

        const key = this.getChatKey(resolved);
        if (!key || visitedChats.has(key) || nextFrontierMap.has(key)) continue;
        nextFrontierMap.set(key, {
          chat: resolved,
          discoveredViaLink: parsed.canonical,
          discoveredFromMessageLink: origin.discoveredFromMessageLink,
          discoveredFromChannel: origin.discoveredFromChannel
        });
      }

      if (metadataExpansion && metadataQueries.size) {
        for (const metadataQuery of metadataQueries) {
          this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
          if (Date.now() > deadlineAt) break;
          if (processedMetadataQueries.has(metadataQuery)) continue;
          processedMetadataQueries.add(metadataQuery);

          const addMetadataSeed = (chat: Api.TypeChat) => {
            const key = this.getChatKey(chat);
            if (!key || visitedChats.has(key) || nextFrontierMap.has(key)) return;
            nextFrontierMap.set(key, {
              chat,
              discoveredViaLink: 'metadata:' + metadataQuery,
              discoveredFromChannel: 'metadata'
            });
          };

          try {
            const byName = await this.invokeWithTimeout(
              this.client.invoke(new Api.contacts.Search({ q: metadataQuery, limit: seedLimit })),
              20000,
              'metadata_seed_contacts_search',
              abortSignal
            );
            for (const chat of byName.chats || []) addMetadataSeed(chat);
            for (const user of (byName as any).users || []) addMetadataSeed(user as Api.TypeChat);
          } catch (err) {
      this.rethrowDurableFailure(err);
            this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
            const message = err instanceof Error ? err.message : String(err);
            await this.logStep(searchId, 'metadata_seed_contacts_error', { query: metadataQuery, error: message });
          }

          try {
            const global = await this.invokeWithTimeout(
              this.client.invoke(
                new Api.messages.SearchGlobal({
                  q: metadataQuery,
                  offsetDate: 0 as any,
                  offsetPeer: new Api.InputPeerEmpty(),
                  offsetId: 0 as any,
                  limit: seedLimit,
                  filter: new Api.InputMessagesFilterEmpty()
                } as any)
              ),
              20000,
              'metadata_seed_global_search',
              abortSignal
            );
            const globalAny = global as any;
            for (const chat of globalAny.chats || []) addMetadataSeed(chat);
            for (const user of globalAny.users || []) addMetadataSeed(user as Api.TypeChat);
          } catch (err) {
      this.rethrowDurableFailure(err);
            this.throwIfAborted(abortSignal, 'crawlKeywordIterative');
            const message = err instanceof Error ? err.message : String(err);
            await this.logStep(searchId, 'metadata_seed_global_error', { query: metadataQuery, error: message });
          }

          await this.logStep(searchId, 'metadata_seed_done', {
            query: metadataQuery,
            nextFrontier: nextFrontierMap.size
          });
        }
      }

      frontier = Array.from(nextFrontierMap.values()).sort((a, b) =>
        this.getChatKey(a.chat).localeCompare(this.getChatKey(b.chat))
      );

      await this.logStep(searchId, 'iterative_round_done', {
        iteration: iterations,
        chatsProcessed,
        messagesStored,
        links: discoveredLinks.size,
        invites: discoveredInvites.size,
        nextFrontier: frontier.length,
        guard_rejected: guardRejected,
        marker_rejected: markerRejected
      });
    }

    if (this.channelPoolService && typeof this.channelPoolService.promoteLearnedAliases === 'function') {
      try {
        const promoted = await this.channelPoolService.promoteLearnedAliases();
        if (promoted > 0) await this.logStep(searchId, 'learned_alias_promotion', { promoted });
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Learned alias promotion hook failed', { error: message });
      }
    }
    if (this.channelPoolService && typeof this.channelPoolService.promoteSearchHitChannels === 'function') {
      try {
        const promoted = await this.channelPoolService.promoteSearchHitChannels();
        if (promoted > 0) await this.logStep(searchId, 'search_hit_channel_promotion', { promoted });
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        this.logger.warn('Search-hit channel promotion hook failed', { error: message });
      }
    }

    await this.logStep(searchId, 'iterative_guard_rejected', {
      guard_rejected: guardRejected,
      marker_rejected: markerRejected
    });
    await this.logStep(searchId, 'iterative_done', {
      chatsProcessed,
      messagesStored,
      iterations,
      links: discoveredLinks.size,
      invites: discoveredInvites.size,
      guard_rejected: guardRejected,
      marker_rejected: markerRejected
    });

    let clientLinksOut = Array.from(clientLinks);
    try {
      const fromStore = await this.redisStore.getClientLinks(searchRef);
      if (fromStore.length) clientLinksOut = fromStore;
      await this.redisStore.completeSearchRun(searchRef, {
        keyword,
        iterations,
        chatsProcessed,
        messagesStored,
        links: discoveredLinks.size,
        invites: discoveredInvites.size,
        clientLinks: clientLinksOut.length
      });
    } catch (err) {
      this.rethrowDurableFailure(err);
      const message = err instanceof Error ? err.message : String(err);
      this.logger.warn('Redis store finalization failed', { searchRef, error: message });
    }

    if (leaveJoinedPrivate && joinedPrivateChats.size) {
      await this.leaveJoinedPrivateChats(Array.from(joinedPrivateChats.values()), searchId);
    }

    return {
      seedPublics: Array.from(new Set(seedPublics)),
      links: Array.from(discoveredLinks),
      clientLinks: clientLinksOut,
      invites: Array.from(discoveredInvites),
      chatsProcessed,
      messagesStored,
      iterations,
      ...this.resolutionDto(plan),
      poolChannelsScanned,
      poolRequests,
      poolTotalRequests,
      poolRawCandidates,
      poolDiagnostics,
      verifiedMatches,
      guardRejected,
      markerRejected,
      incrementalCacheUsed: false,
      cachedMatches: 0,
      refreshedMatches: 0
    };
  }

}
