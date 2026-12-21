const INVITE_PATTERNS: RegExp[] = [
  /(?<![A-Za-z0-9._-])(?:https?:\/\/)?(?:www\.)?(?:t|telegram)\.me\/(?:\+|joinchat\/)([A-Za-z0-9_-]+)/gi,
  /(?<![A-Za-z0-9._-])tg:\/\/join\?invite=([A-Za-z0-9_-]+)/gi
];

export function canonicalInviteLink(hash: string): string {
  return `https://t.me/+${hash}`;
}

export function inviteHashFromLink(link: unknown): string | null {
  const raw = String(link ?? '').trim();
  if (!raw) return null;
  for (const pattern of INVITE_PATTERNS) {
    pattern.lastIndex = 0;
    const match = pattern.exec(raw);
    if (match?.[1]) {
      const hash = match[1].replace(/[.,;!?،؛:]+$/g, '');
      if (hash) return hash;
    }
  }
  return null;
}

export function extractInviteHashesFromText(text: unknown): string[] {
  return extractInviteLinksFromText(text)
    .map((link) => inviteHashFromLink(link))
    .filter((hash): hash is string => Boolean(hash));
}

export function extractInviteLinksFromText(text: unknown): string[] {
  const source = String(text ?? '');
  if (!source.trim()) return [];
  const out: string[] = [];
  const seen = new Set<string>();
  for (const pattern of INVITE_PATTERNS) {
    pattern.lastIndex = 0;
    let match: RegExpExecArray | null;
    while ((match = pattern.exec(source)) !== null) {
      const hash = (match[1] || '').replace(/[.,;!?،؛:]+$/g, '');
      if (!hash) continue;
      const link = canonicalInviteLink(hash);
      if (seen.has(link)) continue;
      seen.add(link);
      out.push(link);
    }
  }
  return out;
}

export function extractInviteLinksFromEntities(text: unknown, entities: unknown): string[] {
  const source = String(text ?? '');
  const list = Array.isArray(entities) ? entities : [];
  const out: string[] = [];
  const seen = new Set<string>();
  const add = (value: unknown): void => {
    for (const link of extractInviteLinksFromText(value)) {
      if (seen.has(link)) continue;
      seen.add(link);
      out.push(link);
    }
  };
  for (const entity of list) {
    if (!entity || typeof entity !== 'object') continue;
    const anyEntity = entity as Record<string, unknown>;
    if (typeof anyEntity.url === 'string' && anyEntity.url.trim()) add(anyEntity.url);
    const type = String(anyEntity._ || anyEntity.className || anyEntity.constructor?.name || '').toLowerCase();
    if (type.includes('messageentityurl')) {
      const offset = Number(anyEntity.offset);
      const length = Number(anyEntity.length);
      if (Number.isFinite(offset) && Number.isFinite(length) && offset >= 0 && length > 0) {
        add(source.slice(offset, offset + length));
      }
    }
  }
  return out;
}
