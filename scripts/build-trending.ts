import 'reflect-metadata';
import { config as loadEnv } from 'dotenv';
import { TelegramClient } from 'telegram';
import { StringSession } from 'telegram/sessions';
import { createCatalogDataSource } from '../src/database/catalog-data-source';
import {
  TRENDING_BUDGET_MS,
  TRENDING_HISTORY_LIMIT,
  TRENDING_MAX_CHANNELS
} from '../src/search/trending';
import { buildTrendingSnapshot, runBeforeDeadline } from '../src/search/trending-builder';

interface CliOptions {
  mode: 'animation' | 'general';
  budgetMs: number;
  maxChannels: number;
  historyLimit: number;
}

interface SocksProxyConfig {
  ip: string;
  port: number;
  socksType: 4 | 5;
}

function parseSocksProxy(proxyUrl: string | undefined): SocksProxyConfig | undefined {
  const raw = String(proxyUrl ?? '').trim();
  if (!raw) return undefined;
  const parsed = new URL(raw);
  const protocol = parsed.protocol.toLowerCase();
  if (protocol !== 'socks5:' && protocol !== 'socks4:') {
    throw new Error(`Unsupported SOCKS_PROXY protocol: ${parsed.protocol}`);
  }
  const port = Number(parsed.port || 1080);
  if (!Number.isFinite(port) || port <= 0) {
    throw new Error('Invalid SOCKS_PROXY port');
  }
  return {
    ip: parsed.hostname,
    port,
    socksType: protocol === 'socks4:' ? 4 : 5
  };
}

function parseArgs(argv: string[]): CliOptions {
  const options: CliOptions = {
    mode: 'general',
    budgetMs: TRENDING_BUDGET_MS,
    maxChannels: TRENDING_MAX_CHANNELS,
    historyLimit: TRENDING_HISTORY_LIMIT
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--animation') {
      options.mode = 'animation';
    } else if (arg === '--general') {
      options.mode = 'general';
    } else if (arg === '--budget-ms') {
      options.budgetMs = Number(argv[++i]);
    } else if (arg === '--max-channels') {
      options.maxChannels = Number(argv[++i]);
    } else if (arg === '--history-limit') {
      options.historyLimit = Number(argv[++i]);
    } else if (arg === '--help' || arg === '-h') {
      console.error('Usage: npx ts-node scripts/build-trending.ts [--animation] [--budget-ms 75000] [--max-channels 20] [--history-limit 100]');
      process.exit(0);
    } else {
      throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

async function main(): Promise<void> {
  const options = parseArgs(process.argv.slice(2));
  loadEnv({ path: process.env.ENV_FILE || '.env.production' });
  const requestedBudget = Number(options.budgetMs ?? TRENDING_BUDGET_MS);
  const budgetMs = Number.isFinite(requestedBudget)
    ? Math.max(1, Math.min(TRENDING_BUDGET_MS, Math.floor(requestedBudget)))
    : TRENDING_BUDGET_MS;
  const deadlineAt = Date.now() + budgetMs;
  const apiId = Number(process.env.API_ID || 0);
  const apiHash = process.env.API_HASH || '';
  const session = process.env.SESSION_STRING || '';
  if (!apiId || !apiHash || !session) {
    throw new Error('Missing API_ID / API_HASH / SESSION_STRING in environment');
  }
  const proxy = parseSocksProxy(process.env.SOCKS_PROXY);

  const dataSource = createCatalogDataSource();
  await runBeforeDeadline('trending_db_init', deadlineAt, () => dataSource.initialize());
  const client = new TelegramClient(new StringSession(session), apiId, apiHash, {
    connectionRetries: 3,
    // GramJS counts total attempts, so 1 means no retries.
    requestRetries: 1,
    floodSleepThreshold: 0,
    ...(proxy ? { proxy } : {})
  });
  try {
    await runBeforeDeadline('trending_connect', deadlineAt, () => client.connect());
    const authorized = await runBeforeDeadline(
      'trending_check_authorization',
      deadlineAt,
      () => client.checkAuthorization()
    );
    if (!authorized) throw new Error('SESSION_STRING is not authorized');
    const remainingBudget = Math.max(1, Math.min(TRENDING_BUDGET_MS, deadlineAt - Date.now()));
    if (Date.now() >= deadlineAt) {
      throw new Error('Trending build budget exhausted before scan');
    }
    const result = await buildTrendingSnapshot({
      query: (sql, params = []) => dataSource.query(sql, params),
      invoke: (request) => client.invoke(request),
      mode: options.mode,
      budgetMs: remainingBudget,
      maxChannels: options.maxChannels,
      historyLimit: options.historyLimit,
      logger: {
        warn: (message, meta) => console.error(JSON.stringify({ level: 'warn', message, meta }))
      }
    });
    console.log(JSON.stringify(result));
  } finally {
    await runBeforeDeadline('trending_disconnect', Date.now() + 1000, () => client.disconnect())
      .catch(() => undefined);
    if (dataSource.isInitialized) {
      await runBeforeDeadline('trending_db_close', Date.now() + 1000, () => dataSource.destroy())
        .catch(() => undefined);
    }
  }
}

main().catch((error) => {
  console.error('Trending build failed:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
