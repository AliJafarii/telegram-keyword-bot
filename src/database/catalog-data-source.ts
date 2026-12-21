import 'reflect-metadata';
import { config as loadEnv } from 'dotenv';
import { DataSource } from 'typeorm';
import { MediaAliasEntity } from '../entities/media-alias.entity';
import { MediaExternalIdEntity } from '../entities/media-external-id.entity';
import { MediaWorkEntity } from '../entities/media-work.entity';

let envLoaded = false;

function ensureEnvLoaded(): void {
  if (envLoaded) return;
  loadEnv({ path: process.env.ENV_FILE || '.env.production' });
  envLoaded = true;
}

export function createCatalogDataSource(): DataSource {
  ensureEnvLoaded();

  const url = process.env.CATALOG_DATABASE_URL || process.env.DATABASE_URL;
  if (url) {
    return new DataSource({
      type: 'postgres',
      url,
      entities: [MediaWorkEntity, MediaAliasEntity, MediaExternalIdEntity],
      synchronize: false,
      logging: false
    });
  }

  return new DataSource({
    type: 'postgres',
    host: process.env.POSTGRES_HOST || '127.0.0.1',
    port: Number(process.env.POSTGRES_PORT || 5432),
    database: process.env.POSTGRES_DATABASE || 'telegram_keyword_bot',
    username: process.env.POSTGRES_USER || 'telegram_keyword_bot',
    password: process.env.POSTGRES_PASSWORD || '',
    ssl: process.env.POSTGRES_SSL === 'true' ? { rejectUnauthorized: false } : false,
    entities: [MediaWorkEntity, MediaAliasEntity, MediaExternalIdEntity],
    synchronize: false,
    logging: false
  });
}
