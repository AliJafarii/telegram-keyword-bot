import { mkdirSync } from 'fs';
import { dirname } from 'path';
import { randomUUID } from 'crypto';
// Node 22's embedded SQLite is deliberately isolated from the application's PostgreSQL.
const { DatabaseSync } = require('node:sqlite');

export function retryDelay(error: unknown): number | null {
  const value: any = error;
  const text = String(value?.error || value?.message || value || '');
  const seconds = Number(value?.seconds || value?.response?.parameters?.retry_after ||
    text.match(/(?:(?:FLOOD(?:_PREMIUM)?|SLOWMODE)[_ ]WAIT[_ :(]*|wait of |retry after )(\d+)/i)?.[1]);
  if (seconds > 0) return seconds * 1000 + 1000;
  if (/FLOOD|SLOWMODE_WAIT|TOO_MANY_REQUESTS/i.test(text)) return 60000;
  if (/value too long|ORA-|unique constraint|violates foreign key|does not exist|cannot be null|division by zero|invalid input/i.test(text)) return -1;
  if (/timeout|timed out|ECONN|ENET|EAI_AGAIN|disconnect|RPC_CALL_FAIL|INTERNAL|server error/i.test(text)) return 60000;
  return null;
}

export interface QueueItem { id: number; job: string; key: string; payload: any; attempts: number; kind: string; options: any; chat: number; }

export interface KeywordCache {
  lookupCache(keyword: string): any | null;
  setCache(keyword: string, links: any[], jobId: string): void;
}

export class ImportQueue {
  readonly db: any;
  private active = 0;
  constructor(filename: string, private readonly clock: () => number = Date.now, public readonly maxConcurrency = 1) {
    mkdirSync(dirname(filename), { recursive: true, mode: 0o700 });
    this.db = new DatabaseSync(filename);
    this.db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA busy_timeout=5000;
      PRAGMA cache_size=-8192;
      CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, kind TEXT NOT NULL, chat INTEGER NOT NULL,
        options TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'ingesting', total INTEGER NOT NULL DEFAULT 0,
        completed INTEGER NOT NULL DEFAULT 0, created INTEGER NOT NULL, notified INTEGER NOT NULL DEFAULT 0,
        delivery INTEGER NOT NULL DEFAULT 0, delivery_due INTEGER NOT NULL DEFAULT 0, error TEXT);
      CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, job TEXT NOT NULL, key TEXT NOT NULL,
        payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', due INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0, result TEXT, UNIQUE(job,key));
      CREATE INDEX IF NOT EXISTS items_pending ON items(state,due,id);
      CREATE INDEX IF NOT EXISTS items_job ON items(job,id);
      CREATE TABLE IF NOT EXISTS control (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
      INSERT OR IGNORE INTO control VALUES ('pause_until',0);
      CREATE TABLE IF NOT EXISTS keyword_cache (keyword TEXT PRIMARY KEY, links TEXT NOT NULL,
        updated INTEGER NOT NULL, job_id TEXT);`);
  }
  createJob(kind: string, chat: number, options: any, state = 'ingesting'): string {
    const id = randomUUID();
    this.db.prepare('INSERT INTO jobs(id,kind,chat,options,state,created) VALUES(?,?,?,?,?,?)').run(id, kind, chat, JSON.stringify(options), state, Date.now());
    return id;
  }
  activateIngestion(id: string): void { this.db.prepare("UPDATE jobs SET state='ingesting' WHERE id=? AND state='staging'").run(id); }
  addItem(job: string, key: string, payload: any): void {
    const result = this.db.prepare('INSERT OR IGNORE INTO items(job,key,payload) VALUES(?,?,?)').run(job, key, JSON.stringify(payload));
    if (result.changes) this.db.prepare('UPDATE jobs SET total=total+1 WHERE id=?').run(job);
  }
  lookupCache(keyword: string): any | null {
    const row = this.db.prepare('SELECT links,updated,job_id FROM keyword_cache WHERE keyword=?').get(keyword);
    if (!row) return null;
    return { links: JSON.parse(row.links), updated: row.updated, jobId: row.job_id };
  }
  setCache(keyword: string, links: any[], jobId: string): void {
    this.db.prepare('INSERT OR REPLACE INTO keyword_cache VALUES(?,?,?,?)').run(keyword, JSON.stringify(links), Date.now(), jobId);
  }
  checkpointPayload(id: number, payload: any): void {
    this.db.prepare("UPDATE items SET payload=? WHERE id=? AND state='pending'").run(JSON.stringify(payload), id);
  }
  transaction(fn: () => void): void {
    this.db.exec('BEGIN IMMEDIATE');
    try { fn(); this.db.exec('COMMIT'); } catch (err) { this.db.exec('ROLLBACK'); throw err; }
  }
  ready(id: string): void {
    this.db.prepare("UPDATE jobs SET state=CASE WHEN total=0 THEN 'done' ELSE 'queued' END WHERE id=?").run(id);
  }
  job(id: string): any { return this.db.prepare('SELECT * FROM jobs WHERE id=?').get(id); }
  async step(process: (item: QueueItem) => Promise<any>, now = this.clock()): Promise<boolean> {
    if (this.active >= this.maxConcurrency) return false;
    this.active++;
    const release = () => { this.active--; };
    let claimed = false;
    try {
      const row = this.db.prepare(`SELECT i.*,j.kind,j.options,j.chat FROM items i JOIN jobs j ON j.id=i.job
        WHERE i.state='pending' AND i.due<=? AND j.state='queued' ORDER BY i.due,i.id LIMIT 1`).get(now);
      if (!row) return false;
      claimed = true;
      const startedClock = this.clock();
      const failureTime = () => now + Math.max(0, this.clock() - startedClock);
      const item = { ...row, payload: JSON.parse(row.payload), options: JSON.parse(row.options) };
      let result: any;
      try { result = await process(item); }
      catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        const delay = retryDelay(err);
        if (delay === -1) {
          this.transaction(() => {
            this.db.prepare("UPDATE items SET state='done',result=?,attempts=attempts+1 WHERE id=?").run(JSON.stringify({status: 'error', error: message}), row.id);
            this.db.prepare('UPDATE jobs SET completed=completed+1,error=? WHERE id=?').run(message.slice(0, 200), row.job);
            this.db.prepare("UPDATE jobs SET state='done' WHERE id=? AND completed=total").run(row.job);
          });
          return true;
        }
        const isFlood = /FLOOD|SLOWMODE_WAIT|TOO_MANY_REQUESTS/i.test(message);
        this.defer(row.id, failureTime() + (delay || 60000), message, isFlood);
        return true;
      }
      const resultError = String(result?.error || result?.status || '');
      const delay = retryDelay(result?.error || (result?.status === 'flood_wait' ? 'FLOOD_WAIT' : ''));
      if (delay !== null) {
        const isFlood = result?.status === 'flood_wait' || /FLOOD|SLOWMODE_WAIT|TOO_MANY_REQUESTS/i.test(resultError);
        this.defer(row.id, failureTime() + delay, resultError, isFlood);
        return true;
      }
      this.transaction(() => {
        for (const child of result?.children || []) this.addItem(row.job, child.key, child.payload);
        this.db.prepare("UPDATE items SET state='done',result=?,attempts=attempts+1 WHERE id=?").run(JSON.stringify(result ?? {}), row.id);
        this.db.prepare('UPDATE jobs SET completed=completed+1,error=NULL WHERE id=?').run(row.job);
        this.db.prepare("UPDATE jobs SET state='done' WHERE id=? AND completed=total").run(row.job);
      });
      return true;
    } finally {
      release();
    }
  }
  private defer(id: number, due: number, message: string, deferJobPending = false): void {
    this.transaction(() => {
      if (deferJobPending) {
        this.db.prepare(`UPDATE items SET due=CASE WHEN due<? THEN ? ELSE due END
          WHERE state='pending' AND id<>? AND job=(SELECT job FROM items WHERE id=?)`).run(due, due, id, id);
      }
      this.db.prepare('UPDATE items SET due=?,attempts=attempts+1 WHERE id=?').run(due, id);
      this.db.prepare('UPDATE jobs SET error=? WHERE id=(SELECT job FROM items WHERE id=?)').run(message.slice(0, 2000), id);
    });
  }
  close(): void { this.db.close(); }
}
