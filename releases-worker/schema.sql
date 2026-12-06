CREATE TABLE IF NOT EXISTS releases (
  slug TEXT PRIMARY KEY,
  release_date TEXT NOT NULL,
  media_type TEXT NOT NULL,
  title TEXT NOT NULL,
  title_lower TEXT NOT NULL,
  synopsis TEXT NOT NULL DEFAULT '',
  poster_url TEXT NOT NULL DEFAULT '',
  genres TEXT NOT NULL DEFAULT '[]',
  metadata TEXT NOT NULL DEFAULT '{}',
  external_ids TEXT NOT NULL DEFAULT '{}',
  source TEXT NOT NULL DEFAULT '',
  popularity REAL NOT NULL DEFAULT 0,
  is_upcoming INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_releases_date_pop
  ON releases(release_date DESC, popularity DESC);

CREATE INDEX IF NOT EXISTS idx_releases_type_date
  ON releases(media_type, release_date DESC);

CREATE INDEX IF NOT EXISTS idx_releases_title_lower
  ON releases(title_lower);

CREATE INDEX IF NOT EXISTS idx_releases_upcoming
  ON releases(is_upcoming, release_date ASC, popularity DESC);
