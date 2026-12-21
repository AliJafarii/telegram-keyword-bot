import 'reflect-metadata';
import { readFileSync } from 'fs';
import { join } from 'path';
import { createCatalogDataSource } from './catalog-data-source';

async function migrateCatalog(): Promise<void> {
  const dataSource = createCatalogDataSource();
  const sql = readFileSync(join(__dirname, 'catalog-migration.sql'), 'utf8');

  await dataSource.initialize();
  try {
    await dataSource.transaction(async (manager) => {
      await manager.query("SET LOCAL lock_timeout = '5s'");
      await manager.query("SET LOCAL statement_timeout = '60s'");
      await manager.query(sql);
    });
    console.log('Catalog migration succeeded.');
  } finally {
    await dataSource.destroy();
  }
}

migrateCatalog().catch((error) => {
  console.error('Catalog migration failed:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
