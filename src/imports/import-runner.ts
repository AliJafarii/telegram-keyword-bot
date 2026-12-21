import { ImportQueue, QueueItem, retryDelay } from './import-queue';
import { ingestSpreadsheet, ingestText } from './spreadsheet';
import { exportJob } from './export';
import { mkdir, rename, stat } from 'fs/promises';
import { createWriteStream } from 'fs';
import { join } from 'path';
import { Readable, Transform } from 'stream';
import { pipeline } from 'stream/promises';

export interface ImportHooks {
  process(item: QueueItem): Promise<any>;
  fileLink(id: string): Promise<string>;
  convert(source: string, destination: string): Promise<void>;
  message(chat: number, text: string): Promise<unknown>;
  document(chat: number, filename: string): Promise<unknown>;
  log(text: string): void;
}
/** Service-owned workers. Items/results and Telegram cooldown survive SIGKILL. */
export class ImportRunner {
  private workers: Array<{timer?: NodeJS.Timeout; active: boolean}> = [];
  private stopped = false;
  constructor(readonly queue: ImportQueue, readonly root: string, private readonly hooks: ImportHooks, readonly workerCount = 1) {
    for (let i = 0; i < workerCount; i++) this.workers.push({active: false});
  }
  start(): void {
    this.hooks.log(`Durable import worker started (${this.workers.length} concurrent)`);
    for (let i = 0; i < this.workers.length; i++) this.schedule(i);
  }
  stop(): void {
    this.stopped = true;
    for (const w of this.workers) if (w.timer) clearTimeout(w.timer);
  }
  private schedule(wi: number): void {
    if (this.stopped) return;
    const w = this.workers[wi];
    w.timer = setTimeout(() => void this.tick(wi).finally(() => this.schedule(wi)), 500);
  }
  async tick(wi: number): Promise<void> {
    const w = this.workers[wi];
    if (w.active || this.stopped) return;
    w.active = true;
    try {
      const ingest = this.queue.db.prepare("SELECT * FROM jobs WHERE state='ingesting' AND delivery_due<=? ORDER BY created LIMIT 1").get(Date.now());
      if (ingest && wi === 0) await this.ingest(ingest);
      if (!this.stopped) await this.queue.step(item => this.hooks.process(item));
      if (!this.stopped && wi === 0) await this.deliver();
    } catch (err) {
      this.hooks.log(`Import worker retry: ${err instanceof Error ? err.name : 'Error'}`);
    } finally { w.active = false; }
  }
  private async ingest(job: any): Promise<void> {
    const options = JSON.parse(job.options);
    const directory = join(this.root, job.id);
    await mkdir(directory, {recursive: true, mode: 0o700});
    const source = join(directory, options.legacy ? 'input.xls' : options.text ? 'input.txt' : 'input.xlsx');
    try {
      if (!(await stat(source).catch(() => null))) {
        if (!options.fileId) throw new Error('Missing durable input file');
        const url = await this.hooks.fileLink(options.fileId);
        const response = await fetch(url, {signal: AbortSignal.timeout(120000)});
        if (!response.ok || !response.body) throw new Error(`Download HTTP ${response.status}`);
        let bytes = 0;
        const bound = new Transform({transform(chunk, _encoding, callback) {
          bytes += chunk.length;
          callback(bytes > 20 * 1024 * 1024 ? new Error('Input exceeds standard Telegram Bot API 20 MB download limit') : null, chunk);
        }});
        await pipeline(Readable.fromWeb(response.body as any), bound, createWriteStream(source + '.part', {mode: 0o600}));
        await rename(source + '.part', source);
      }
      let input = source;
      if (options.legacy) {
        input = join(directory, 'input.xlsx');
        if (!(await stat(input).catch(() => null))) await this.hooks.convert(source, input);
      }
      if (options.text) await ingestText(this.queue, job.id, input);
      else await ingestSpreadsheet(this.queue, job.id, input, job.kind);
      this.queue.ready(job.id);
      this.hooks.log(`Import ${job.id} queued: ${this.queue.job(job.id).total} entries`);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      // Telegram/network failures retry; malformed workbooks remain retained and visible as failed.
      const retry = retryDelay(err) || (/HTTP (?:429|5\d\d)|fetch failed/i.test(message) ? 60000 : 0);
      this.queue.db.prepare('UPDATE jobs SET state=?,error=?,delivery_due=? WHERE id=?')
        .run(retry ? 'ingesting' : 'failed', message.slice(0, 1000), retry ? Date.now() + retry : 0, job.id);
    }
  }
  private async deliver(): Promise<void> {
    const job = this.queue.db.prepare("SELECT * FROM jobs WHERE state IN ('done','failed') AND notified=0 AND delivery_due<=? ORDER BY created LIMIT 1").get(Date.now());
    if (job) {
      try {
        if (job.state === 'done') {
          for await (const part of exportJob(this.queue, job.id, join(this.root, job.id))) {
            if (part.part <= job.delivery) continue;
            if (job.chat) await this.hooks.document(job.chat, part.filename);
            this.queue.db.prepare('UPDATE jobs SET delivery=? WHERE id=?').run(part.part, job.id);
          }
        }
        if (job.chat) await this.hooks.message(job.chat, job.state === 'done'
          ? `پردازش صف تمام شد ✅\nشناسه: ${job.id}\nپردازش‌شده: ${job.completed} از ${job.total}\nگزارش شامل ورودی‌های ناموفق و بدون نتیجه هم هست.`
          : `خواندن ورودی صف ناموفق بود. فایل محفوظ است.\nشناسه: ${job.id}\nبا دستور /imports وضعیت را بررسی کنید.`);
        this.queue.db.prepare('UPDATE jobs SET notified=1 WHERE id=?').run(job.id);
        this.hooks.log(`Import ${job.id} ${job.state}: ${job.completed}/${job.total}, report delivered`);
      } catch (err) {
        this.queue.db.prepare('UPDATE jobs SET delivery_due=? WHERE id=?').run(Date.now() + (retryDelay(err) || 60000), job.id);
      }
      return;
    }
    // At most one progress message per job every five minutes, not one per entry.
    const pending = this.queue.db.prepare("SELECT * FROM jobs WHERE state='queued' AND chat!=0 AND delivery_due<=? ORDER BY created LIMIT 1").get(Date.now());
    if (pending) {
      this.queue.db.prepare('UPDATE jobs SET delivery_due=? WHERE id=?').run(Date.now() + 300000, pending.id);
      try {
        const pause = this.queue.db.prepare("SELECT value FROM control WHERE key='pause_until'").get().value;
        await this.hooks.message(pending.chat, `پیشرفت صف: ${pending.completed} از ${pending.total}\nشناسه: ${pending.id}${pause > Date.now() ? '\nمحدودیت موقت تلگرام؛ ادامهٔ خودکار پس از زمان مجاز.' : ''}`);
      } catch (err) {
        this.queue.db.prepare('UPDATE jobs SET delivery_due=? WHERE id=?').run(Date.now() + Math.max(300000, retryDelay(err) || 0), pending.id);
      }
    }
  }
}
