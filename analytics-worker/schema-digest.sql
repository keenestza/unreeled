-- Email digest subscribers (replaces the Supabase accounts/subscriptions tables).
-- Run once:  npx wrangler d1 execute unreeled-analytics --remote --file=schema-digest.sql
--
-- status:  pending      signed up, confirmation link not clicked yet
--          active       confirmed, gets the daily digest + Friday recap
--          unsubscribed clicked unsubscribe (kept so a resubscribe re-confirms)
-- picks:          JSON {"media_types":[...],"genres":[...]} in use for the digest
-- pending_picks:  JSON picks waiting for the confirmation click (new signup or a change)
-- token:          permanent per-subscriber secret for the unsubscribe link
-- confirm_token:  one-time secret in the confirmation link (cleared once used)
-- confirm_mailed: 0 = the confirmation email still has to be sent by the GitHub Action

CREATE TABLE IF NOT EXISTS digest_subscribers (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  email TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL DEFAULT 'pending',
  picks TEXT NOT NULL DEFAULT '{}',
  pending_picks TEXT,
  token TEXT NOT NULL,
  confirm_token TEXT,
  confirm_requested_at TEXT,
  confirm_mailed INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  confirmed_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_digest_token ON digest_subscribers(token);
CREATE UNIQUE INDEX IF NOT EXISTS idx_digest_confirm_token ON digest_subscribers(confirm_token);
CREATE INDEX IF NOT EXISTS idx_digest_status ON digest_subscribers(status);
CREATE INDEX IF NOT EXISTS idx_digest_confirm_mailed ON digest_subscribers(confirm_mailed);

-- Feedback form on the site (bug reports, ideas, privacy requests). Read it with:
--   npx wrangler d1 execute unreeled-analytics --remote --command "SELECT * FROM site_feedback ORDER BY id DESC LIMIT 20"
CREATE TABLE IF NOT EXISTS site_feedback (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  feedback_type TEXT NOT NULL,
  subject TEXT NOT NULL,
  body TEXT NOT NULL,
  email TEXT,
  status TEXT NOT NULL DEFAULT 'open',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
