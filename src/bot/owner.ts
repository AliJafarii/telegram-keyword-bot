export const DEFAULT_OWNER_TELEGRAM_ID = '5148047965';

const OWNER_ENV_KEYS = ['OWNER_TELEGRAM_ID', 'BOT_OWNER_TELEGRAM_ID', 'OWNER_ID'];

export function resolveOwnerTelegramId(env: Record<string, string | undefined> = process.env): string {
  for (const key of OWNER_ENV_KEYS) {
    const raw = env[key];
    const value = String(raw ?? '').trim();
    if (/^-?\d+$/.test(value)) return value;
  }
  return DEFAULT_OWNER_TELEGRAM_ID;
}

export function isOwnerPrivateCommandContext(ctx: any, ownerId: string): boolean {
  const chat = ctx?.chat;
  const from = ctx?.from;
  if (!chat || !from) return false;
  if (String(chat.type || '').toLowerCase() !== 'private') return false;
  const senderId = String(from.id ?? '').trim();
  return Boolean(senderId) && senderId === String(ownerId);
}

export function isOwnerPrivateCallbackContext(ctx: any, ownerId: string): boolean {
  const query = ctx?.callbackQuery;
  if (!query) return false;
  const fromId = String(query.from?.id ?? '').trim();
  if (!fromId || fromId !== String(ownerId)) return false;
  const chat = query.message?.chat || ctx?.chat;
  return String(chat?.type || '').toLowerCase() === 'private';
}
