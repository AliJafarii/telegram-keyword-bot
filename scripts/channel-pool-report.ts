import 'reflect-metadata';
import { createCatalogDataSource } from '../src/database/catalog-data-source';

async function main(): Promise<void> {
  const dataSource = createCatalogDataSource();
  await dataSource.initialize();
  try {
    const tagRows = await dataSource.query(
      `SELECT tag, COUNT(*)::int AS count
         FROM channel_pool, unnest(tags) AS tag
        GROUP BY tag
        ORDER BY count DESC, tag ASC`
    );
    const statusRows = await dataSource.query(
      `SELECT active, COUNT(*)::int AS count
         FROM channel_pool
        GROUP BY active
        ORDER BY active DESC`
    );
    const topRows = await dataSource.query(
      `SELECT peer_id, title, username, active, tags, participants, hit_count,
              discovered_from, last_scanned_at
         FROM channel_pool
        ORDER BY hit_count DESC, participants DESC NULLS LAST, peer_id ASC
        LIMIT 20`
    );
    const candidateRows = await dataSource.query(
      `SELECT invite_link, username, title, source_chat, source_message_id,
              found_at, status, note
         FROM channel_candidate
        WHERE status = 'new'
        ORDER BY found_at DESC
        LIMIT 100`
    );

    console.log('channel_pool tag counts:');
    for (const row of tagRows) {
      console.log(`  ${row.tag}: ${row.count}`);
    }
    console.log('channel_pool active/inactive:');
    for (const row of statusRows) {
      console.log(`  ${row.active ? 'active' : 'inactive'}: ${row.count}`);
    }
    console.log('top channels by verified hits:');
    for (const row of topRows) {
      const tags = Array.isArray(row.tags) ? row.tags.join(',') : String(row.tags || '');
      console.log(JSON.stringify({
        peer_id: String(row.peer_id),
        title: row.title,
        username: row.username,
        active: Boolean(row.active),
        tags,
        participants: row.participants,
        hit_count: Number(row.hit_count || 0),
        discovered_from: row.discovered_from,
        last_scanned_at: row.last_scanned_at
      }));
    }
    console.log(`pending channel_candidate rows: ${candidateRows.length}`);
    for (const row of candidateRows) {
      console.log(JSON.stringify({
        invite_link: row.invite_link,
        username: row.username,
        title: row.title,
        source_chat: row.source_chat,
        source_message_id: row.source_message_id === null || row.source_message_id === undefined
          ? null
          : String(row.source_message_id),
        found_at: row.found_at,
        status: row.status,
        note: row.note
      }));
    }
  } finally {
    if (dataSource.isInitialized) await dataSource.destroy();
  }
}

main().catch((error) => {
  console.error('Channel pool report failed:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
