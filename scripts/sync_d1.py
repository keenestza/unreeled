"""
Sync Unreeled JSON release files (daily or upcoming) into the Cloudflare D1 Releases Worker.

Usage:
    # Sync today's latest file + upcoming.json
    python scripts/sync_d1.py --latest --upcoming

    # Backfill all historical docs/data/releases_*.json files
    python scripts/sync_d1.py --all --upcoming

Environment variables (or CLI flags):
    RELEASES_API_URL      e.g. https://unreeled-releases.keenest.workers.dev
    RELEASES_INGEST_TOKEN Bearer token set via `wrangler secret put INGEST_TOKEN`
"""

import os
import glob
import json
import argparse
from pathlib import Path

import requests


def post_batch(api_url: str, token: str, payload: dict):
    url = api_url.rstrip("/") + "/api/ingest"
    resp = requests.post(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        json=payload,
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()


def sync_file(filepath: Path, api_url: str, token: str, is_upcoming: bool = False):
    with open(filepath, "r", encoding="utf-8") as f:
        data = json.load(f)

    releases = data.get("releases", [])
    date_str = data.get("date", "")
    total_upserted = 0

    # Send in chunks of 150 releases to stay well under Worker payload limits
    for i in range(0, len(releases), 150):
        chunk = releases[i : i + 150]
        res = post_batch(
            api_url,
            token,
            {
                "date": date_str,
                "is_upcoming": is_upcoming,
                "releases": chunk,
            },
        )
        total_upserted += res.get("upserted", 0)

    print(f"Synced {filepath.name}: {total_upserted} releases")


def main():
    parser = argparse.ArgumentParser(description="Sync Unreeled release JSON files to Cloudflare D1")
    parser.add_argument("--url", default=os.getenv("RELEASES_API_URL", ""), help="Releases Worker base URL")
    parser.add_argument("--token", default=os.getenv("RELEASES_INGEST_TOKEN", ""), help="Ingest Bearer token")
    parser.add_argument("--data-dir", default="docs/data", help="Directory containing release JSON files")
    parser.add_argument("--latest", action="store_true", help="Sync docs/data/latest.json")
    parser.add_argument("--all", action="store_true", help="Sync all docs/data/releases_*.json files")
    parser.add_argument("--upcoming", action="store_true", help="Sync docs/data/upcoming.json if present")
    args = parser.parse_args()

    if not args.url or not args.token:
        print("Skipping D1 sync: RELEASES_API_URL or RELEASES_INGEST_TOKEN not set.")
        return

    data_dir = Path(args.data_dir)
    if args.all:
        for fp in sorted(glob.glob(str(data_dir / "releases_*.json"))):
            sync_file(Path(fp), args.url, args.token, is_upcoming=False)
    elif args.latest:
        latest = data_dir / "latest.json"
        if latest.exists():
            sync_file(latest, args.url, args.token, is_upcoming=False)

    if args.upcoming:
        up = data_dir / "upcoming.json"
        if up.exists():
            sync_file(up, args.url, args.token, is_upcoming=True)


if __name__ == "__main__":
    main()
