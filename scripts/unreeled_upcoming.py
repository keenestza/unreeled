"""
UNREELED — Upcoming Releases & Regional Streaming (ZA + Global) Enrichment

1. Fetches upcoming Movies & TV premieres for the next N days from TMDB (default: 14 days)
   and writes `upcoming.json`.
2. Enriches a daily `releases_YYYY-MM-DD.json` (and `upcoming.json`) with region-aware
   TMDB Watch Providers:
     - `metadata.streaming_za` (South Africa: Showmax, Netflix ZA, Disney+, Prime Video, etc.)
     - `metadata.streaming`    (Global/US/GB fallback)

Usage:
    python scripts/unreeled_upcoming.py --days 14 --out-dir docs/data
    python scripts/unreeled_upcoming.py --enrich docs/data/latest.json
"""

import os
import json
import time
import logging
import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("unreeled.upcoming")

TMDB_API_KEY = os.getenv("TMDB_API_KEY", "")
TMDB_BASE = "https://api.themoviedb.org/3"
TMDB_IMG = "https://image.tmdb.org/t/p/w500"


def tmdb_get(endpoint: str, params: dict | None = None):
    if not TMDB_API_KEY:
        return None
    p = dict(params or {})
    p["api_key"] = TMDB_API_KEY
    try:
        resp = requests.get(f"{TMDB_BASE}{endpoint}", params=p, timeout=15)
        resp.raise_for_status()
        time.sleep(0.22)
        return resp.json()
    except requests.RequestException as e:
        logger.warning(f"TMDB {endpoint} failed: {e}")
        return None


def parse_provider_block(block: dict) -> dict:
    streaming = {}
    link = block.get("link", "")
    for key, stype in (("flatrate", "sub"), ("free", "free"), ("ads", "free"), ("rent", "rent"), ("buy", "buy")):
        for p in block.get(key, []) or []:
            name = p.get("provider_name")
            if name and name not in streaming:
                streaming[name] = {
                    "type": stype,
                    "url": link,
                    "logo": f"https://image.tmdb.org/t/p/w92{p['logo_path']}" if p.get("logo_path") else "",
                }
    return streaming


def fetch_regional_providers(tmdb_id: int, media_type: str) -> tuple[dict, dict]:
    """Return (streaming_za, streaming_global) from TMDB /watch/providers."""
    mt = "tv" if media_type == "tv" else "movie"
    data = tmdb_get(f"/{mt}/{tmdb_id}/watch/providers")
    results = (data or {}).get("results") or {}

    za = parse_provider_block(results["ZA"]) if "ZA" in results else {}
    glob = {}
    for region in ("US", "GB", "CA", "AU"):
        if region in results:
            glob = parse_provider_block(results[region])
            if glob:
                break
    return za, glob


def load_genre_maps():
    m_data = tmdb_get("/genre/movie/list") or {}
    t_data = tmdb_get("/genre/tv/list") or {}
    m_map = {g["id"]: g["name"] for g in m_data.get("genres", [])}
    t_map = {g["id"]: g["name"] for g in t_data.get("genres", [])}
    return m_map, t_map


def fetch_upcoming(days_ahead: int = 14) -> dict:
    now = datetime.now(timezone.utc)
    start = (now + timedelta(days=1)).strftime("%Y-%m-%d")
    end = (now + timedelta(days=days_ahead)).strftime("%Y-%m-%d")

    if not TMDB_API_KEY:
        logger.warning("TMDB_API_KEY not set — writing empty upcoming.json")
        return {
            "generated_at": now.isoformat(),
            "start_date": start,
            "end_date": end,
            "total_releases": 0,
            "releases": [],
        }

    m_genres, t_genres = load_genre_maps()
    releases = []

    # 1. Upcoming Movies (next N days)
    for page in range(1, 4):
        data = tmdb_get(
            "/discover/movie",
            {
                "primary_release_date.gte": start,
                "primary_release_date.lte": end,
                "sort_by": "popularity.desc",
                "page": page,
            },
        )
        if not data:
            break
        for m in data.get("results", []):
            if not m.get("poster_path") and not m.get("overview"):
                continue
            releases.append(
                {
                    "source": "tmdb_upcoming",
                    "media_type": "movie",
                    "title": m.get("title") or "Unknown",
                    "release_date": m.get("release_date") or start,
                    "synopsis": (m.get("overview") or "")[:500],
                    "genres": [m_genres[g] for g in m.get("genre_ids", []) if g in m_genres],
                    "metadata": {
                        "original_language": m.get("original_language", ""),
                        "popularity": m.get("popularity", 0),
                        "vote_average": m.get("vote_average", 0),
                        "upcoming": True,
                    },
                    "poster_url": f"{TMDB_IMG}{m['poster_path']}" if m.get("poster_path") else "",
                    "external_ids": {"tmdb_id": m["id"]},
                }
            )
        if page >= data.get("total_pages", 1):
            break

    # 2. Upcoming TV Premieres (next N days)
    for page in range(1, 3):
        data = tmdb_get(
            "/discover/tv",
            {
                "first_air_date.gte": start,
                "first_air_date.lte": end,
                "sort_by": "popularity.desc",
                "page": page,
            },
        )
        if not data:
            break
        for show in data.get("results", []):
            if not show.get("poster_path") and not show.get("overview"):
                continue
            releases.append(
                {
                    "source": "tmdb_upcoming",
                    "media_type": "tv",
                    "title": show.get("name") or "Unknown",
                    "release_date": show.get("first_air_date") or start,
                    "synopsis": (show.get("overview") or "")[:500],
                    "genres": [t_genres[g] for g in show.get("genre_ids", []) if g in t_genres],
                    "metadata": {
                        "original_language": show.get("original_language", ""),
                        "popularity": show.get("popularity", 0),
                        "vote_average": show.get("vote_average", 0),
                        "tv_release_kind": "series_premiere",
                        "upcoming": True,
                    },
                    "poster_url": f"{TMDB_IMG}{show['poster_path']}" if show.get("poster_path") else "",
                    "external_ids": {"tmdb_id": show["id"]},
                }
            )
        if page >= data.get("total_pages", 1):
            break

    # Enrich top 25 upcoming titles with ZA + Global watch providers
    releases.sort(key=lambda r: (r["release_date"], -(r["metadata"].get("popularity") or 0)))
    top_by_pop = sorted(releases, key=lambda r: r["metadata"].get("popularity") or 0, reverse=True)[:25]
    enriched = 0
    for r in top_by_pop:
        tid = (r.get("external_ids") or {}).get("tmdb_id")
        if not tid:
            continue
        za, glob = fetch_regional_providers(tid, r["media_type"])
        if za:
            r["metadata"]["streaming_za"] = za
        if glob:
            r["metadata"]["streaming"] = glob
        if za or glob:
            enriched += 1

    logger.info(f"Upcoming ({start}..{end}): {len(releases)} releases ({enriched} with streaming providers)")
    return {
        "generated_at": now.isoformat(),
        "start_date": start,
        "end_date": end,
        "total_releases": len(releases),
        "releases": releases,
    }


def enrich_release_file(filepath: Path, max_lookups: int = 35):
    """Add ZA + Global TMDB watch providers to an existing daily releases JSON file."""
    if not TMDB_API_KEY:
        logger.warning("TMDB_API_KEY not set — skipping regional streaming enrichment")
        return
    with open(filepath, "r", encoding="utf-8") as f:
        data = json.load(f)

    releases = data.get("releases", [])
    candidates = [
        r for r in releases
        if r.get("media_type") in ("movie", "tv", "disc")
        and (r.get("external_ids") or {}).get("tmdb_id")
        and not (r.get("metadata") or {}).get("streaming_za")
    ]
    candidates.sort(key=lambda r: (r.get("metadata") or {}).get("popularity") or 0, reverse=True)

    updated = 0
    for r in candidates[:max_lookups]:
        tid = r["external_ids"]["tmdb_id"]
        za, glob = fetch_regional_providers(tid, r["media_type"])
        meta = r.setdefault("metadata", {})
        if za:
            meta["streaming_za"] = za
        if glob and not meta.get("streaming"):
            meta["streaming"] = glob
        if za or glob:
            updated += 1

    if updated:
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
    logger.info(f"Enriched {updated} releases in {filepath.name} with ZA/Global streaming providers")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fetch upcoming releases & enrich regional streaming")
    parser.add_argument("--days", type=int, default=14, help="Days ahead for upcoming releases")
    parser.add_argument("--out-dir", type=str, default="docs/data", help="Output directory for upcoming.json")
    parser.add_argument("--enrich", type=str, default=None, help="Optional daily JSON file to enrich with ZA/Global streaming")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    upcoming = fetch_upcoming(days_ahead=args.days)
    out_file = out_dir / "upcoming.json"
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(upcoming, f, indent=2, ensure_ascii=False)
    logger.info(f"Wrote {out_file}")

    if args.enrich:
        enrich_release_file(Path(args.enrich))
