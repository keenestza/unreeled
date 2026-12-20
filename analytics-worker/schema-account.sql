-- Email-link sign-in for digest subscribers (no passwords).
-- digest_logins: one-time sign-in links, emailed by the "Digest confirmations" GitHub Action.
-- digest_sessions: signed-in browsers; only a SHA-256 hash of the session token is stored.

CREATE TABLE IF NOT EXISTS digest_logins (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  email TEXT NOT NULL,
  token TEXT NOT NULL UNIQUE,
  requested_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  mailed INTEGER NOT NULL DEFAULT 0,
  used_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_digest_logins_email ON digest_logins(email, requested_at);
CREATE INDEX IF NOT EXISTS idx_digest_logins_queue ON digest_logins(mailed, requested_at);

CREATE TABLE IF NOT EXISTS digest_sessions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  token_hash TEXT NOT NULL UNIQUE,
  email TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  expires_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_digest_sessions_email ON digest_sessions(email);
