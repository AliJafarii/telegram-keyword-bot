/**
 * Import the logged-in account's joined channel/supergroup dialogs into channel_pool.
 *
 * Operator runbook (the Telegram session is single-use while the bot polls):
 *   1. systemctl stop telegram-keyword-bot.service
 *   2. npx ts-node scripts/channel-pool-import.ts --dry-run
 *   3. npx ts-node scripts/channel-pool-import.ts
 *   4. systemctl start telegram-keyword-bot.service
 *
 * Do not run this script while telegram-keyword-bot.service is polling.
 * Use --dry-run to inspect counts without touching Postgres.
 */
import 'reflect-metadata';
import { config as loadEnv } from 'dotenv';
import { TelegramClient, Api } from 'telegram';
import bigInt from 'big-integer';
import { StringSession } from 'telegram/sessions';
import {
  CHANNEL_TAGS,
  ChannelTag,
  classifyChannelTags,
  computeChannelPriority
} from '../src/catalog/channel-tags';
import { createCatalogDataSource } from '../src/database/catalog-data-source';
import { extractInviteLinksFromText, inviteHashFromLink } from '../src/catalog/channel-candidates';

interface PoolImportRow {
  peer_id: string;
  access_hash: string | null;
  kind: 'channel' | 'supergroup';
  title: string | null;
  username: string | null;
  is_private: boolean;
  participants: number | null;
  tags: ChannelTag[];
  priority: number;
  discovered_from: string;
}

function clean(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  const text = String(value).trim();
  return text ? text : null;
}

function parseArgs(argv: string[]): { dryRun: boolean; help: boolean; bioLimit: number } {
  const options = {
    dryRun: false,
    help: false,
    bioLimit: Math.max(0, Number(process.env.POOL_BIO_LOOKUP_LIMIT || 200) || 200)
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--dry-run') options.dryRun = true;
    else if (arg === '--help' || arg === '-h') options.help = true;
    else if (arg === '--bio-limit') {
      const raw = Number(argv[++i]);
      if (!Number.isFinite(raw) || raw < 0) throw new Error('--bio-limit must be a non-negative number');
      options.bioLimit = Math.floor(raw);
    } else throw new Error(`Unknown option: ${arg}`);
  }
  return options;
}

function tagCounts(rows: PoolImportRow[]): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const tag of CHANNEL_TAGS) counts[tag] = 0;
  counts.untagged = 0;
  for (const row of rows) {
    if (!row.tags.length) counts.untagged += 1;
    for (const tag of row.tags) counts[tag] = (counts[tag] || 0) + 1;
  }
  return counts;
}

function rowFromDialog(dialog: any): PoolImportRow | null {
  const entity: any = dialog?.entity;
  if (!entity) return null;
  const className = String(entity.className || entity._ || entity.constructor?.name || '');
  if (className === 'ChannelForbidden') return null;
  const isChannel = entity instanceof Api.Channel || className === 'Channel';
  if (!isChannel) return null;

  const peerId = clean(entity.id);
  if (!peerId) return null;
  const title = clean(entity.title) || clean(dialog.title) || clean(dialog.name);
  const username = clean(entity.username);
  const kind: 'channel' | 'supergroup' = entity.megagroup ? 'supergroup' : 'channel';
  const rawParticipants = entity.participantsCount ?? dialog?.dialog?.participantsCount;
  const participantsNumber = Number(rawParticipants);
  const participants = rawParticipants !== undefined && rawParticipants !== null && Number.isFinite(participantsNumber)
    ? participantsNumber
    : null;
  const tags = classifyChannelTags(title, username) as ChannelTag[];
  const accessHash = entity.accessHash !== undefined && entity.accessHash !== null
    ? String(entity.accessHash)
    : null;

  return {
    peer_id: peerId,
    access_hash: accessHash,
    kind,
    title,
    username,
    is_private: !username,
    participants,
    tags,
    priority: computeChannelPriority(tags, participants),
    discovered_from: 'dialogs'
  };
}

interface BioCandidateRow {
  invite_link: string;
  invite_hash: string;
  title: string | null;
  username: string | null;
  source_chat: string | null;
  source_link: string | null;
  note: string;
}

function dialogSourceTitle(dialog: any): string | null {
  const entity: any = dialog?.entity;
  if (!entity) return clean(dialog?.title) || clean(dialog?.name);
  const fullName = [clean(entity.firstName), clean(entity.lastName)].filter(Boolean).join(' ').trim();
  return clean(entity.title)
    || clean(fullName)
    || clean(dialog?.title)
    || clean(dialog?.name)
    || clean(entity.username)
    || (entity.id !== undefined && entity.id !== null ? String(entity.id) : null);
}

function dialogSourceLink(dialog: any): string | null {
  const entity: any = dialog?.entity;
  if (!entity) return null;
  const username = clean(entity.username);
  if (username) return `https://t.me/${username}`;
  const rawId = entity.id !== undefined && entity.id !== null ? String(entity.id) : '';
  if (!rawId) return null;
  const internal = rawId.replace(/^-100/, '').replace(/^-/, '');
  return internal ? `https://t.me/c/${internal}` : null;
}

function addBioCandidate(
  out: BioCandidateRow[],
  seenHashes: Set<string>,
  about: string,
  dialog: any,
  note: string
): void {
  for (const inviteLink of extractInviteLinksFromText(about)) {
    const hash = inviteHashFromLink(inviteLink);
    if (!hash || seenHashes.has(hash)) continue;
    seenHashes.add(hash);
    const entity: any = dialog?.entity;
    out.push({
      invite_link: inviteLink,
      invite_hash: hash,
      title: dialogSourceTitle(dialog),
      username: clean(entity?.username),
      source_chat: clean(entity?.username) || dialogSourceTitle(dialog),
      source_link: dialogSourceLink(dialog),
      note
    });
  }
}

async function harvestBioCandidates(
  client: TelegramClient,
  dialogs: any[],
  bioLimit: number
): Promise<BioCandidateRow[]> {
  const out: BioCandidateRow[] = [];
  const seenHashes = new Set<string>();
  const needsLookup: any[] = [];

  for (const dialog of dialogs) {
    const entity: any = dialog?.entity;
    if (!entity) continue;
    const previewAbout = clean(entity.about) || clean(dialog?.about) || '';
    if (previewAbout) addBioCandidate(out, seenHashes, previewAbout, dialog, 'pool_import_bio_preview');
    const className = String(entity.className || entity._ || entity.constructor?.name || '');
    if (className === 'Channel' || className === 'User') {
      if (entity.accessHash !== undefined && entity.accessHash !== null) needsLookup.push(dialog);
    }
  }

  let fetched = 0;
  for (const dialog of needsLookup) {
    if (fetched >= bioLimit) break;
    const entity: any = dialog.entity;
    const className = String(entity.className || entity._ || entity.constructor?.name || '');
    fetched += 1;
    try {
      let about = '';
      if (className === 'Channel') {
        const channel = new Api.InputChannel({
          channelId: bigInt(String(entity.id)),
          accessHash: bigInt(String(entity.accessHash))
        });
        const full = await client.invoke(new Api.channels.GetFullChannel({ channel } as any));
        about = String((full as any)?.fullChat?.about || '');
      } else if (className === 'User') {
        const user = new Api.InputUser({
          userId: bigInt(String(entity.id)),
          accessHash: bigInt(String(entity.accessHash))
        });
        const full = await client.invoke(new Api.users.GetFullUser({ id: user } as any));
        about = String((full as any)?.fullUser?.about || '');
      }
      if (about.trim()) addBioCandidate(out, seenHashes, about, dialog, 'pool_import_bio');
    } catch (error) {
      console.error(`Bio lookup failed for ${dialogSourceTitle(dialog) || 'unknown'}:`, error instanceof Error ? error.message : String(error));
    }
  }
  return out;
}

const BIO_CANDIDATE_SQL = `
  INSERT INTO channel_candidate (
    peer_id, username, title, invite_link, invite_hash,
    source_chat, source_link, source_message_id, status, note
  )
  VALUES (NULL, $1, $2, $3, $4, $5, $6, NULL, 'new', $7)
  ON CONFLICT DO NOTHING
`;

const UPSERT_SQL = `
  INSERT INTO channel_pool (
    peer_id, access_hash, kind, title, username, is_private,
    participants, tags, priority, discovered_from, created_at, updated_at
  )
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8::text[], $9, $10, now(), now())
  ON CONFLICT (peer_id) DO UPDATE SET
    access_hash = EXCLUDED.access_hash,
    kind = EXCLUDED.kind,
    title = EXCLUDED.title,
    username = EXCLUDED.username,
    is_private = EXCLUDED.is_private,
    participants = EXCLUDED.participants,
    tags = EXCLUDED.tags,
    priority = EXCLUDED.priority,
    discovered_from = EXCLUDED.discovered_from,
    updated_at = now()
`;

async function main(): Promise<void> {
  const options = parseArgs(process.argv.slice(2));
  if (options.help) {
    console.log('Usage: npx ts-node scripts/channel-pool-import.ts [--dry-run] [--bio-limit 200]');
    console.log('Stop telegram-keyword-bot.service before running; restart it after import.');
    return;
  }

  loadEnv({ path: process.env.ENV_FILE || '.env.production' });
  const apiId = Number(process.env.API_ID || 0);
  const apiHash = process.env.API_HASH || '';
  const session = process.env.SESSION_STRING || '';
  if (!apiId || !apiHash || !session) {
    throw new Error('Missing API_ID / API_HASH / SESSION_STRING in .env.production');
  }

  console.log(options.dryRun
    ? 'Dry run: reading dialogs only; Postgres will not be touched.'
    : 'Importing dialogs into channel_pool. This uses the same Telegram session as the bot; stop telegram-keyword-bot.service while this runs.');

  const client = new TelegramClient(new StringSession(session), apiId, apiHash, {
    connectionRetries: 5,
    floodSleepThreshold: 60
  });
  await client.connect();
  let rows: PoolImportRow[] = [];
  let bioCandidates: BioCandidateRow[] = [];
  try {
    const dialogs = await client.getDialogs({ limit: 3000 });
    rows = dialogs
      .map((dialog) => rowFromDialog(dialog))
      .filter((row): row is PoolImportRow => row !== null);
    bioCandidates = await harvestBioCandidates(client, dialogs, options.dryRun ? 0 : options.bioLimit);
  } finally {
    await client.disconnect().catch(() => undefined);
  }

  const duplicateIds = rows.length - new Set(rows.map((row) => row.peer_id)).size;
  const byKind = rows.reduce<Record<string, number>>((acc, row) => {
    acc[row.kind] = (acc[row.kind] || 0) + 1;
    return acc;
  }, {});
  const counts = tagCounts(rows);
  console.log(`Dialogs selected: ${rows.length} (${duplicateIds} duplicate peer ids collapsed by upsert)`);
  console.log('By kind:', JSON.stringify(byKind));
  console.log('Tag counts:', JSON.stringify(counts));
  console.log(`Bio invite candidates: ${bioCandidates.length}`);

  if (options.dryRun) {
    console.log('Dry run complete; no database writes performed.');
    return;
  }

  const dataSource = createCatalogDataSource();
  await dataSource.initialize();
  let written = 0;
  let bioWritten = 0;
  try {
    await dataSource.transaction(async (manager) => {
      await manager.query("SET LOCAL lock_timeout = '5s'");
      await manager.query("SET LOCAL statement_timeout = '120s'");
      for (const row of rows) {
        await manager.query(UPSERT_SQL, [
          row.peer_id,
          row.access_hash,
          row.kind,
          row.title,
          row.username,
          row.is_private,
          row.participants,
          row.tags,
          row.priority,
          row.discovered_from
        ]);
        written += 1;
      }
      for (const candidate of bioCandidates) {
        const result = await manager.query(BIO_CANDIDATE_SQL, [
          candidate.username,
          candidate.title,
          candidate.invite_link,
          candidate.invite_hash,
          candidate.source_chat,
          candidate.source_link,
          candidate.note
        ]);
        bioWritten += 1;
      }
    });
  } finally {
    await dataSource.destroy();
  }
  console.log(`Upserted ${written} channel_pool rows and processed ${bioWritten} bio invite candidates. Restart telegram-keyword-bot.service now.`);
}

main().catch((error) => {
  console.error('Channel pool import failed:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
