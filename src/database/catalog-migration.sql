CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS media_work (
  id bigserial PRIMARY KEY,
  qid text UNIQUE,
  title_fa text,
  title_en text,
  original_title text,
  kind text,
  is_animation boolean,
  country text,
  release_year smallint,
  fa_wiki_title text,
  en_wiki_title text,
  imdb_id text,
  tmdb_id text,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS media_external_id (
  source text NOT NULL,
  external_id text NOT NULL,
  work_id bigint NOT NULL REFERENCES media_work(id) ON DELETE CASCADE,
  PRIMARY KEY (source, external_id)
);

CREATE INDEX IF NOT EXISTS idx_media_external_id_work_id
  ON media_external_id (work_id);

CREATE TABLE IF NOT EXISTS media_alias (
  id bigserial PRIMARY KEY,
  work_id bigint NOT NULL REFERENCES media_work(id) ON DELETE CASCADE,
  text text,
  lang text,
  norm text,
  compact text,
  skeleton text,
  latin_compact text,
  latin_skeleton text,
  source text,
  source_ref text,
  trust smallint,
  active boolean NOT NULL DEFAULT true,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_media_alias_work_source_ref_text_md5
  ON media_alias (work_id, source, source_ref, md5(text));

CREATE INDEX IF NOT EXISTS idx_media_alias_work_id
  ON media_alias (work_id);

CREATE INDEX IF NOT EXISTS idx_media_alias_active_norm
  ON media_alias (norm) WHERE active;

CREATE INDEX IF NOT EXISTS idx_media_alias_active_compact
  ON media_alias (compact) WHERE active;

CREATE INDEX IF NOT EXISTS idx_media_alias_active_skeleton
  ON media_alias (skeleton) WHERE active;

CREATE INDEX IF NOT EXISTS idx_media_alias_active_latin_compact
  ON media_alias (latin_compact) WHERE active;

CREATE INDEX IF NOT EXISTS idx_media_alias_active_latin_skeleton
  ON media_alias (latin_skeleton) WHERE active;

CREATE INDEX IF NOT EXISTS idx_media_alias_compact_trgm
  ON media_alias USING gin (compact gin_trgm_ops) WHERE active;

CREATE INDEX IF NOT EXISTS idx_media_alias_latin_compact_trgm
  ON media_alias USING gin (latin_compact gin_trgm_ops) WHERE active;

CREATE TABLE IF NOT EXISTS channel_pool (
  peer_id bigint PRIMARY KEY,
  access_hash text,
  kind text,
  title text,
  username text,
  is_private boolean NOT NULL DEFAULT false,
  participants integer,
  tags text[] NOT NULL DEFAULT '{}',
  priority integer NOT NULL DEFAULT 0,
  active boolean NOT NULL DEFAULT true,
  last_scanned_at timestamptz,
  last_message_id bigint,
  discovered_from text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_channel_pool_active_priority
  ON channel_pool (active, priority DESC, participants DESC);

CREATE INDEX IF NOT EXISTS idx_channel_pool_tags_gin
  ON channel_pool USING gin (tags);

CREATE INDEX IF NOT EXISTS idx_channel_pool_username
  ON channel_pool (username);

CREATE TABLE IF NOT EXISTS channel_candidate (
  id bigserial PRIMARY KEY,
  peer_id text,
  username text,
  title text,
  invite_link text,
  source_chat text,
  source_message_id bigint,
  found_at timestamptz NOT NULL DEFAULT now(),
  status text NOT NULL DEFAULT 'new',
  note text
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_channel_candidate_invite_link
  ON channel_candidate (invite_link) WHERE invite_link IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_channel_candidate_peer_id
  ON channel_candidate (peer_id);

CREATE INDEX IF NOT EXISTS idx_channel_candidate_status
  ON channel_candidate (status);

CREATE TABLE IF NOT EXISTS learned_alias (
  id bigserial PRIMARY KEY,
  work_id bigint NOT NULL REFERENCES media_work(id) ON DELETE CASCADE,
  text text NOT NULL,
  lang text,
  source text NOT NULL DEFAULT 'learned',
  trust smallint,
  evidence_count integer NOT NULL DEFAULT 1,
  active boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_learned_alias_work_text
  ON learned_alias (work_id, text);

CREATE INDEX IF NOT EXISTS idx_learned_alias_work_id
  ON learned_alias (work_id);

CREATE TABLE IF NOT EXISTS learned_alias_evidence (
  id bigserial PRIMARY KEY,
  alias_id bigint NOT NULL REFERENCES learned_alias(id) ON DELETE CASCADE,
  peer_id bigint,
  message_id bigint,
  source_chat text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_learned_alias_evidence_alias_message
  ON learned_alias_evidence (alias_id, peer_id, message_id)
  WHERE peer_id IS NOT NULL AND message_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_learned_alias_evidence_alias_id
  ON learned_alias_evidence (alias_id);

CREATE TABLE IF NOT EXISTS search_resolution_cache (
  query_key text PRIMARY KEY,
  work_id bigint,
  status text,
  plan jsonb,
  hints jsonb,
  policy_version integer NOT NULL DEFAULT 1,
  hit_count integer NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_search_resolution_cache_expires_at
  ON search_resolution_cache (expires_at);


CREATE TABLE IF NOT EXISTS channel_pool_work_cursor (
  work_id bigint NOT NULL,
  peer_id bigint NOT NULL,
  last_message_id bigint,
  last_scanned_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (work_id, peer_id)
);

CREATE INDEX IF NOT EXISTS idx_channel_pool_work_cursor_peer_id
  ON channel_pool_work_cursor (peer_id);

ALTER TABLE IF EXISTS media_work
  ADD COLUMN IF NOT EXISTS source text;

ALTER TABLE IF EXISTS channel_pool
  ADD COLUMN IF NOT EXISTS hit_count integer NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS last_hit_search_id bigint;

CREATE TABLE IF NOT EXISTS channel_pool_search_hit (
  peer_id bigint NOT NULL,
  search_id bigint NOT NULL,
  first_seen_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (peer_id, search_id),
  CONSTRAINT channel_pool_search_hit_positive_search_id CHECK (search_id > 0)
);

CREATE INDEX IF NOT EXISTS idx_channel_pool_search_hit_search_id
  ON channel_pool_search_hit (search_id);

INSERT INTO channel_pool_search_hit (peer_id, search_id)
SELECT peer_id, last_hit_search_id
FROM channel_pool
WHERE last_hit_search_id IS NOT NULL AND last_hit_search_id > 0
ON CONFLICT (peer_id, search_id) DO NOTHING;

ALTER TABLE IF EXISTS channel_matches
  ADD COLUMN IF NOT EXISTS work_id bigint,
  ADD COLUMN IF NOT EXISTS catalog_score integer,
  ADD COLUMN IF NOT EXISTS catalog_tier text,
  ADD COLUMN IF NOT EXISTS scanned_at timestamptz;

DO $$
BEGIN
  IF to_regclass('channel_matches') IS NOT NULL THEN
    CREATE INDEX IF NOT EXISTS idx_channel_matches_work_scanned
      ON channel_matches (work_id, scanned_at DESC)
      WHERE work_id IS NOT NULL;
  END IF;
END $$;

CREATE TABLE IF NOT EXISTS trending_work (
  work_id bigint NOT NULL REFERENCES media_work(id) ON DELETE CASCADE,
  window_start timestamptz NOT NULL,
  score integer NOT NULL DEFAULT 0,
  mention_count integer NOT NULL DEFAULT 0,
  channel_count integer NOT NULL DEFAULT 0,
  sample_links jsonb NOT NULL DEFAULT '[]'::jsonb,
  computed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (work_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_trending_work_window_score
  ON trending_work (window_start, score DESC, channel_count DESC, mention_count DESC, work_id ASC);

ALTER TABLE IF EXISTS trending_work
  ADD COLUMN IF NOT EXISTS ambiguous_title boolean NOT NULL DEFAULT false;

CREATE TABLE IF NOT EXISTS trending_meta (
  id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  last_run_at timestamptz NOT NULL DEFAULT now(),
  window_start timestamptz NOT NULL,
  channels_scanned integer NOT NULL DEFAULT 0,
  messages_scanned integer NOT NULL DEFAULT 0,
  titles_found integer NOT NULL DEFAULT 0,
  budget_ms integer NOT NULL DEFAULT 75000,
  updated_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE IF EXISTS channel_candidate
  ADD COLUMN IF NOT EXISTS invite_hash text,
  ADD COLUMN IF NOT EXISTS source_link text;

UPDATE channel_candidate
   SET invite_hash = NULL
 WHERE invite_hash IS NOT NULL
   AND btrim(invite_hash) = '';

WITH parsed AS (
  SELECT id,
         status,
         invite_hash,
         COALESCE(
           NULLIF(btrim(invite_hash), ''),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])t\.me/\+([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])t\.me/joinchat/([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])telegram\.me/\+([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])telegram\.me/joinchat/([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])tg://join\?invite=([A-Za-z0-9_-]+)')
         ) AS desired_hash
    FROM channel_candidate
),
ranked AS (
  SELECT id,
         desired_hash,
         row_number() OVER (
           PARTITION BY desired_hash
           ORDER BY
             CASE
               WHEN status = 'approved' THEN 0
               WHEN status = 'rejected' THEN 1
               ELSE 2
             END,
             CASE WHEN invite_hash IS NOT NULL AND btrim(invite_hash) <> '' THEN 0 ELSE 1 END,
             id ASC
         ) AS rn
    FROM parsed
   WHERE desired_hash IS NOT NULL
)
UPDATE channel_candidate cc
   SET invite_hash = NULL
  FROM ranked r
 WHERE cc.id = r.id
   AND r.rn > 1
   AND cc.invite_hash IS NOT NULL;

WITH parsed AS (
  SELECT id,
         status,
         invite_hash,
         COALESCE(
           NULLIF(btrim(invite_hash), ''),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])t\.me/\+([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])t\.me/joinchat/([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])telegram\.me/\+([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])telegram\.me/joinchat/([A-Za-z0-9_-]+)'),
           substring(invite_link FROM '(?<![A-Za-z0-9._-])tg://join\?invite=([A-Za-z0-9_-]+)')
         ) AS desired_hash
    FROM channel_candidate
),
ranked AS (
  SELECT id,
         desired_hash,
         row_number() OVER (
           PARTITION BY desired_hash
           ORDER BY
             CASE
               WHEN status = 'approved' THEN 0
               WHEN status = 'rejected' THEN 1
               ELSE 2
             END,
             CASE WHEN invite_hash IS NOT NULL AND btrim(invite_hash) <> '' THEN 0 ELSE 1 END,
             id ASC
         ) AS rn
    FROM parsed
   WHERE desired_hash IS NOT NULL
)
UPDATE channel_candidate cc
   SET invite_hash = r.desired_hash
  FROM ranked r
 WHERE cc.id = r.id
   AND r.rn = 1
   AND (cc.invite_hash IS NULL OR cc.invite_hash <> r.desired_hash);

CREATE UNIQUE INDEX IF NOT EXISTS uq_channel_candidate_invite_hash
  ON channel_candidate (invite_hash)
  WHERE invite_hash IS NOT NULL;
