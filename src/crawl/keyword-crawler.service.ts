import { Api, TelegramClient } from 'telegram';
import { StringSession } from 'telegram/sessions';
import { LoggerService } from '../common/logger.service';
import { mkdirSync } from 'fs';
import { join } from 'path';

const DatabaseSync = require('node:sqlite').DatabaseSync;

export interface CrawlOptions {
  depth?: number;
  maxChatsPerLevel?: number;
  maxRuntimeMs?: number;
  maxJoins?: number;
  maxMessagesPerChat?: number;
}

export interface CrawlHit {
  url: string;
  title: string;
  text: string;
  date: number;
}

export interface CrawlSummary {
  keyword: string;
  seeded: number;
  chatsVisited: number;
  messagesFound: number;
  privateJoined: number;
  invitesSeen: number;
  levels: number[];
  durationMs: number;
  hits: CrawlHit[];
  errors: string[];
}

const TELEGRAM_LINK_RE = /(?:https?:\/\/)?(?:t|telegram)\.me\/(?:\+[A-Za-z0-9_-]+|joinchat\/[A-Za-z0-9_-]+|[A-Za-z0-9_]{3,})(?:\/\d+)?/gi;

function normalize(text: string): string {
  return (text || '')
    .toLowerCase()
    .replace(/[يى]/g, 'ی')
    .replace(/ك/g, 'ک')
    .replace(/[\u200c\u200f\u200e]/g, ' ')
    .replace(/[^\p{L}\p{N}\s]/gu, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

export class KeywordCrawlerService {
  private client?: TelegramClient;
  private db: any;
  private lastCallAt = 0;

  constructor(
    private readonly logger: LoggerService,
    private readonly configGet: (key: string) => any
  ) {}

  async close(): Promise<void> {
    await this.client?.disconnect().catch(() => undefined);
    this.client = undefined;
    try {
      this.db?.close();
    } catch {
      // ignore
    }
    this.db = undefined;
  }

  getDbPath(): string {
    return join(process.cwd(), 'data', 'crawl.db');
  }

  private ensureDb(): any {
    if (this.db) return this.db;
    const dir = join(process.cwd(), 'data');
    mkdirSync(dir, {recursive: true});
    const db = new DatabaseSync(join(dir, 'crawl.db'));
    db.exec(`
      PRAGMA journal_mode = WAL;
      CREATE TABLE IF NOT EXISTS chats (
        chat_id TEXT PRIMARY KEY,
        username TEXT,
        title TEXT,
        kind TEXT,
        depth INTEGER,
        joined INTEGER DEFAULT 0,
        discovered_from TEXT,
        created_at INTEGER,
        last_seen_at INTEGER
      );
      CREATE TABLE IF NOT EXISTS messages (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        chat_id TEXT NOT NULL,
        msg_id INTEGER NOT NULL,
        date INTEGER,
        text TEXT,
        url TEXT,
        keyword TEXT,
        created_at INTEGER,
        UNIQUE(chat_id, msg_id)
      );
      CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(text, chat_id UNINDEXED, msg_id UNINDEXED);
      CREATE TABLE IF NOT EXISTS joins (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        chat_id TEXT,
        joined_at INTEGER
      );
      CREATE TABLE IF NOT EXISTS runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        keyword TEXT,
        depth INTEGER,
        started_at INTEGER,
        finished_at INTEGER,
        summary TEXT
      );
    `);
    this.db = db;
    return db;
  }

  private async ensureClient(): Promise<TelegramClient> {
    if (this.client) return this.client;
    const session = process.env.SESSION_STRING || '';
    const apiId = Number(process.env.API_ID || 0);
    const apiHash = process.env.API_HASH || '';
    if (!session || !apiId || !apiHash) {
      throw new Error('اعتبارنامه کاربری تلگرام روی سرور تنظیم نشده است.');
    }
    const client = new TelegramClient(new StringSession(session), apiId, apiHash, {
      connectionRetries: 3,
      requestRetries: 3,
      floodSleepThreshold: 60
    });
    await client.connect();
    this.client = client;
    return client;
  }

  private async throttle(): Promise<void> {
    const minInterval = Number(this.configGet('crawlRateLimitMs') || 700);
    const wait = this.lastCallAt + minInterval - Date.now();
    if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait));
    this.lastCallAt = Date.now();
  }

  private async invoke<T>(request: any): Promise<T> {
    const client = await this.ensureClient();
    for (let attempt = 0; attempt < 2; attempt += 1) {
      await this.throttle();
      try {
        return (await client.invoke(request)) as T;
      } catch (err: any) {
        const message = String(err?.errorMessage || err?.message || err);
        const flood = message.match(/FLOOD_WAIT_(\d+)/);
        if (flood && attempt === 0) {
          const seconds = Math.min(120, Number(flood[1]) + 2);
          this.logger.warn('Telegram flood wait', {seconds, request: request?.className});
          await new Promise((resolve) => setTimeout(resolve, seconds * 1000));
          continue;
        }
        throw err;
      }
    }
    throw new Error('درخواست تلگرام ناموفق ماند.');
  }

  async crawl(keyword: string, options: CrawlOptions = {}): Promise<CrawlSummary> {
    const db = this.ensureDb();
    const depth = Math.max(1, Math.min(6, options.depth ?? Number(this.configGet('crawlDepth') || 3)));
    const maxChatsPerLevel = Math.max(1, options.maxChatsPerLevel ?? 12);
    const maxRuntimeMs = Math.max(30000, options.maxRuntimeMs ?? 300000);
    const maxJoins = Math.max(0, options.maxJoins ?? 20);
    const maxMessagesPerChat = Math.max(20, options.maxMessagesPerChat ?? 100);
    const startedAt = Date.now();
    const deadline = startedAt + maxRuntimeMs;
    const summary: CrawlSummary = {
      keyword,
      seeded: 0,
      chatsVisited: 0,
      messagesFound: 0,
      privateJoined: 0,
      invitesSeen: 0,
      levels: [],
      durationMs: 0,
      hits: [],
      errors: []
    };
    const seenChats = new Set<string>();
    const seenMsgs = new Set<string>();
    const seenLinks = new Set<string>();
    const queue: Array<{kind: 'username' | 'invite'; value: string; depth: number; from?: string}> = [];

    const addHit = (hit: CrawlHit & {chatId: string; msgId: number; chatTitle: string}) => {
      const key = `${hit.chatId}:${hit.msgId}`;
      if (seenMsgs.has(key)) return;
      seenMsgs.add(key);
      summary.messagesFound += 1;
      if (summary.hits.length < 300) {
        summary.hits.push({url: hit.url, title: hit.chatTitle, text: hit.text, date: hit.date});
      }
      try {
        db.prepare(
          'INSERT OR IGNORE INTO messages (chat_id, msg_id, date, text, url, keyword, created_at) VALUES (?,?,?,?,?,?,?)'
        ).run(hit.chatId, hit.msgId, hit.date, hit.text, hit.url, keyword, Date.now());
        db.prepare('INSERT INTO messages_fts (text, chat_id, msg_id) VALUES (?,?,?)').run(
          hit.text || '',
          hit.chatId,
          hit.msgId
        );
      } catch {
        // ignore duplicates
      }
    };

    const extractLinks = (text: string) => {
      const out: string[] = [];
      const matches = text.match(TELEGRAM_LINK_RE) || [];
      for (const raw of matches) {
        const link = raw.replace(/^https?:\/\//, '');
        if (!seenLinks.has(link)) {
          seenLinks.add(link);
          out.push(link);
        }
      }
      return out;
    };

    const enqueueFromLinks = (text: string, level: number, from?: string) => {
      for (const link of extractLinks(text)) {
        const lower = link.toLowerCase();
        if (lower.includes('/+') || lower.includes('/joinchat/')) {
          const hash = lower.split(/\/(?:\+|joinchat\/)/)[1]?.split(/[?/#]/)[0];
          if (hash) {
            summary.invitesSeen += 1;
            queue.push({kind: 'invite', value: hash, depth: level, from});
          }
          continue;
        }
        const username = lower.replace(/^t\.me\//, '').replace(/^telegram\.me\//, '').split('/')[0];
        if (!username || seenChats.has(username)) continue;
        if (['s', 'c', 'share', 'proxy', 'socks', 'addstickers', 'joinchat'].includes(username)) continue;
        if (!/^[a-z0-9_]{3,}$/.test(username)) continue;
        queue.push({kind: 'username', value: username, depth: level, from});
      }
    };

    const chatMeta = (chat: any, fallbackId: string) => {
      const id = String(chat?.id ?? fallbackId);
      const username = chat?.username || null;
      const title = chat?.title || [chat?.firstName, chat?.lastName].filter(Boolean).join(' ') || username || id;
      const kind = String(chat?.className || chat?._ || '').includes('Channel')
        ? chat?.megagroup
          ? 'group'
          : 'channel'
        : 'chat';
      return {id, username, title, kind};
    };

    const messageUrl = (chat: any, chatId: string, msgId: number) => {
      if (chat?.username) return `https://t.me/${chat.username}/${msgId}`;
      const internal = String(chatId).replace(/^-100/, '').replace(/^-/, '');
      return `https://t.me/c/${internal}/${msgId}`;
    };

    const storeChat = (chat: any, level: number, joined: boolean, from?: string) => {
      const meta = chatMeta(chat, String(chat?.id || ''));
      const exists = db.prepare('SELECT chat_id FROM chats WHERE chat_id = ?').get(meta.id);
      if (exists) {
        db.prepare('UPDATE chats SET last_seen_at = ?, joined = MAX(joined, ?) WHERE chat_id = ?').run(
          Date.now(),
          joined ? 1 : 0,
          meta.id
        );
      } else {
        db.prepare(
          'INSERT INTO chats (chat_id, username, title, kind, depth, joined, discovered_from, created_at, last_seen_at) VALUES (?,?,?,?,?,?,?,?,?)'
        ).run(meta.id, meta.username, meta.title, meta.kind, level, joined ? 1 : 0, from || null, Date.now(), Date.now());
      }
      return meta;
    };

    const searchChat = async (entity: any, level: number) => {
      if (Date.now() > deadline) return;
      const meta = storeChat(entity, level, false);
      if (seenChats.has(meta.id)) return;
      seenChats.add(meta.id);
      summary.chatsVisited += 1;
      summary.levels[level] = (summary.levels[level] || 0) + 1;
      let offsetId = 0;
      for (let page = 0; page < 2; page += 1) {
        if (Date.now() > deadline) break;
        let res: any;
        try {
          res = await this.invoke<any>(
            new Api.messages.Search({
              peer: entity,
              q: keyword,
              filter: new Api.InputMessagesFilterEmpty(),
              minDate: 0,
              maxDate: 0,
              offsetId,
              addOffset: 0,
              limit: maxMessagesPerChat,
              maxId: 0,
              minId: 0,
              hash: BigInt(0) as any
            })
          );
        } catch (err: any) {
          summary.errors.push(`${meta.title}: ${String(err?.errorMessage || err?.message || err).slice(0, 120)}`);
          break;
        }
        const messages: any[] = res?.messages || [];
        if (!messages.length) break;
        for (const msg of messages) {
          if (!msg?.id) continue;
          if (msg.className === 'MessageEmpty') continue;
          const text = msg.message || msg.text || '';
          addHit({
            url: messageUrl(entity, meta.id, msg.id),
            title: meta.title,
            text,
            date: Number(msg.date || 0) * 1000,
            chatId: meta.id,
            msgId: msg.id,
            chatTitle: meta.title
          });
          if (text) enqueueFromLinks(text, level + 1, meta.title);
        }
        offsetId = Number(messages[messages.length - 1]?.id || 0);
        if (messages.length < maxMessagesPerChat) break;
      }
    };

    const processInvite = async (hash: string, level: number, from?: string) => {
      if (Date.now() > deadline) return;
      let chat: any = null;
      try {
        const checked: any = await this.invoke<any>(new Api.messages.CheckChatInvite({hash}));
        if (checked?.chat) {
          chat = checked.chat;
          storeChat(chat, level, true, from);
        } else {
          const todayStart = new Date();
          todayStart.setHours(0, 0, 0, 0);
          const joinsToday = db
            .prepare('SELECT COUNT(*) AS c FROM joins WHERE joined_at >= ?')
            .get(todayStart.getTime());
          if (summary.privateJoined >= maxJoins || Number(joinsToday?.c || 0) >= maxJoins) {
            summary.errors.push(`سقف عضویت روزانه پر شد؛ دعوت ${hash} کنار گذاشته شد.`);
            return;
          }
          const imported: any = await this.invoke<any>(new Api.messages.ImportChatInvite({hash}));
          chat = imported?.chats?.[0];
          if (chat) {
            summary.privateJoined += 1;
            db.prepare('INSERT INTO joins (chat_id, joined_at) VALUES (?,?)').run(String(chat.id), Date.now());
            storeChat(chat, level, true, from);
          }
        }
      } catch (err: any) {
        summary.errors.push(`دعوت ${hash}: ${String(err?.errorMessage || err?.message || err).slice(0, 120)}`);
        return;
      }
      if (!chat) return;
      const chatId = String(chat.id);
      if (seenChats.has(chatId)) return;
      seenChats.add(chatId);
      summary.chatsVisited += 1;
      summary.levels[level] = (summary.levels[level] || 0) + 1;
      let offsetId = 0;
      for (let page = 0; page < 2; page += 1) {
        if (Date.now() > deadline) break;
        let res: any;
        try {
          res = await this.invoke<any>(
            new Api.messages.Search({
              peer: chat,
              q: keyword,
              filter: new Api.InputMessagesFilterEmpty(),
              minDate: 0,
              maxDate: 0,
              offsetId,
              addOffset: 0,
              limit: maxMessagesPerChat,
              maxId: 0,
              minId: 0,
              hash: BigInt(0) as any
            })
          );
        } catch (err: any) {
          summary.errors.push(`جست وجو در ${chat.title || chatId}: ${String(err?.errorMessage || err?.message || err).slice(0, 100)}`);
          break;
        }
        const messages: any[] = res?.messages || [];
        if (!messages.length) break;
        for (const msg of messages) {
          if (!msg?.id || msg.className === 'MessageEmpty') continue;
          const text = msg.message || msg.text || '';
          addHit({
            url: messageUrl(chat, chatId, msg.id),
            title: chat.title || chatId,
            text,
            date: Number(msg.date || 0) * 1000,
            chatId,
            msgId: msg.id,
            chatTitle: chat.title || chatId
          });
          if (text) enqueueFromLinks(text, level + 1, chat.title || chatId);
        }
        offsetId = Number(messages[messages.length - 1]?.id || 0);
        if (messages.length < maxMessagesPerChat) break;
      }
    };

    const runRow = db
      .prepare('INSERT INTO runs (keyword, depth, started_at) VALUES (?,?,?)')
      .run(keyword, depth, startedAt);
    const runId = Number(runRow.lastInsertRowid);

    try {
      // Level 0: global public search.
      let global: any;
      try {
        global = await this.invoke<any>(
          new Api.messages.SearchGlobal({
            q: keyword,
            filter: new Api.InputMessagesFilterEmpty(),
            minDate: 0,
            maxDate: 0,
            offsetRate: 0,
            offsetPeer: new Api.InputPeerEmpty(),
            offsetId: 0,
            limit: 100
          })
        );
      } catch (err: any) {
        summary.errors.push(`جست وجوی سراسری: ${String(err?.errorMessage || err?.message || err).slice(0, 140)}`);
      }
      const globalChats: any[] = global?.chats || [];
      const chatById = new Map<string, any>();
      for (const chat of globalChats) chatById.set(String(chat.id), chat);
      for (const msg of global?.messages || []) {
        if (!msg?.id || msg.className === 'MessageEmpty') continue;
        const peerId = String(msg.peerId?.channelId || msg.peerId?.chatId || msg.peerId?.userId || '');
        const chat = chatById.get(peerId) || chatById.get(`-100${peerId}`) || null;
        if (!chat) continue;
        const meta = storeChat(chat, 1, false, 'search_global');
        if (!meta.username) continue;
        addHit({
          url: messageUrl(chat, meta.id, msg.id),
          title: meta.title,
          text: msg.message || '',
          date: Number(msg.date || 0) * 1000,
          chatId: meta.id,
          msgId: msg.id,
          chatTitle: meta.title
        });
        if (msg.message) enqueueFromLinks(msg.message, 2, meta.title);
        if (!seenChats.has(meta.id)) queue.push({kind: 'username', value: meta.username, depth: 1, from: 'search_global'});
      }
      summary.seeded = (global?.messages || []).length;

      // Level-by-level BFS.
      for (let level = 1; level <= depth; level += 1) {
        const batch = queue.filter((item) => item.depth === level).slice(0, maxChatsPerLevel);
        for (const item of batch) {
          if (Date.now() > deadline) break;
          const key = `${item.kind}:${item.value}`;
          if (seenChats.has(key)) continue;
          seenChats.add(key);
          try {
            if (item.kind === 'invite') {
              await processInvite(item.value, level, item.from);
            } else {
              const entity = await this.ensureClient().then((client) => client.getEntity(item.value));
              await searchChat(entity, level);
            }
          } catch (err: any) {
            summary.errors.push(`${item.value}: ${String(err?.errorMessage || err?.message || err).slice(0, 120)}`);
          }
        }
        if (Date.now() > deadline) break;
      }
    } finally {
      summary.durationMs = Date.now() - startedAt;
      try {
        db.prepare('UPDATE runs SET finished_at = ?, summary = ? WHERE id = ?').run(
          Date.now(),
          JSON.stringify({
            chatsVisited: summary.chatsVisited,
            messagesFound: summary.messagesFound,
            privateJoined: summary.privateJoined,
            invitesSeen: summary.invitesSeen,
            errors: summary.errors.slice(0, 20)
          }),
          runId
        );
      } catch {
        // ignore
      }
    }

    return summary;
  }

  async localSearch(keyword: string, limit = 20): Promise<CrawlHit[]> {
    const db = this.ensureDb();
    const normalized = normalize(keyword);
    if (!normalized) return [];
    const terms = normalized.split(' ').filter((term) => term.length > 2).slice(0, 4);
    if (!terms.length) return [];
    const query = terms.map((term) => `"${term}"*`).join(' AND ');
    try {
      const rows = db
        .prepare(
          `SELECT m.url, m.text, m.date, c.title FROM messages_fts f
           JOIN messages m ON m.chat_id = f.chat_id AND m.msg_id = f.msg_id
           LEFT JOIN chats c ON c.chat_id = m.chat_id
           WHERE messages_fts MATCH ?
           ORDER BY m.date DESC LIMIT ?`
        )
        .all(query, limit);
      return (rows as any[]).map((row) => ({
        url: row.url,
        title: row.title || '',
        text: row.text || '',
        date: Number(row.date || 0)
      }));
    } catch (err: any) {
      this.logger.warn('Local crawl search failed', {error: String(err?.message || err)});
      return [];
    }
  }
}
