"""
Build script for Unreeled static site.

Pipeline:
1. unreeled_ingest.py writes JSON files into scripts/output/
2. GitHub Actions copies those files into docs/data/
3. This script reads docs/data/ and builds docs/index.html
4. Cloudflare Releases Worker dynamically serves /r/:slug SEO pages and /sitemap.xml
   (optional --generate-seo flag still available for static fallback).

Usage:
    python scripts/build_site.py
"""

import json
import glob
import html as html_lib
import argparse
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter


def utcnow_iso():
    return datetime.now(timezone.utc).isoformat()


def make_slug(title, date_str, media_type):
    """Generate a deterministic URL-safe slug matching the Cloudflare Worker."""
    slug = (title or "").lower().strip()
    slug = "".join(c if c.isalnum() or c == " " else "" for c in slug)
    slug = "-".join(slug.split())[:80]
    if not slug:
        return ""
    return f"{date_str}-{media_type or 'movie'}-{slug}"


def load_release_file(filepath):
    """Load and return a release JSON file."""
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, IOError) as e:
        print(f"  Warning: Could not load {filepath}: {e}")
        return None


def deduplicate_releases(releases):
    """Merge duplicate releases (e.g., TMDB TV + TVMaze, or movie + digital/disc) by normalized title & media group."""
    merged = {}
    order = []

    for r in releases:
        title = (r.get("title") or "").strip()
        if not title:
            continue
        mt = r.get("media_type", "other")
        group = "movie" if mt in ("movie", "disc") else mt
        key = (title.lower(), group)

        if key not in merged:
            item = dict(r)
            item["metadata"] = dict(r.get("metadata") or {})
            item["genres"] = list(r.get("genres") or [])
            merged[key] = item
            order.append(key)
        else:
            existing = merged[key]
            # Prefer movie over disc as primary type, keep physical formats
            if existing.get("media_type") == "disc" and mt == "movie":
                existing["media_type"] = "movie"
            if not existing.get("poster_url") and r.get("poster_url"):
                existing["poster_url"] = r["poster_url"]
            if len(r.get("synopsis") or "") > len(existing.get("synopsis") or ""):
                existing["synopsis"] = r["synopsis"]
            # Merge genres
            seen_g = {g.lower() for g in existing["genres"]}
            for g in (r.get("genres") or []):
                if g.lower() not in seen_g:
                    existing["genres"].append(g)
                    seen_g.add(g.lower())
            # Merge metadata
            em = existing["metadata"]
            rm = r.get("metadata") or {}
            if (rm.get("popularity") or 0) > (em.get("popularity") or 0):
                em["popularity"] = rm.get("popularity")
            if rm.get("streaming"):
                em.setdefault("streaming", {}).update(rm["streaming"])
            if rm.get("streaming_za"):
                em.setdefault("streaming_za", {}).update(rm["streaming_za"])
            if rm.get("streaming_global"):
                em.setdefault("streaming_global", {}).update(rm["streaming_global"])
            if rm.get("physical_formats"):
                fmts = set(em.get("physical_formats") or [])
                fmts.update(rm["physical_formats"])
                em["physical_formats"] = sorted(fmts)
            for field in (
                "trailer_key",
                "tv_release_kind",
                "season_number",
                "episode_number",
                "episode_name",
                "vote_average",
            ):
                if not em.get(field) and rm.get(field):
                    em[field] = rm[field]

    return [merged[k] for k in order]


def process_releases(releases, max_per_type=30, max_total=200):
    """
    Deduplicate and select top releases ensuring all media types are represented.
    Truncate long synopses.
    """
    releases = deduplicate_releases(releases)
    for r in releases:
        syn = r.get("synopsis") or ""
        if len(syn) > 500:
            r["synopsis"] = syn[:497] + "..."

    by_type = {}
    for r in releases:
        by_type.setdefault(r.get("media_type", "other"), []).append(r)

    def sort_key(r):
        score = r.get("metadata", {}).get("popularity", 0) or 0
        if r.get("synopsis"):
            score += 50
        if r.get("poster_url"):
            score += 30
        return score

    for items in by_type.values():
        items.sort(key=sort_key, reverse=True)

    guaranteed_per_type = min(max_per_type, 15)
    selected = []
    remaining = []

    for media_type, items in by_type.items():
        guaranteed = items[:guaranteed_per_type]
        overflow = items[guaranteed_per_type:]
        selected.extend(guaranteed)
        remaining.extend(overflow)

    remaining.sort(key=sort_key, reverse=True)
    slots_left = max_total - len(selected)
    if slots_left > 0:
        selected.extend(remaining[:slots_left])

    selected.sort(key=sort_key, reverse=True)
    return selected


def compute_trending(all_data, window_days=14):
    """
    Compute trending titles over a rolling recent window (default 14 days)
    so fresh momentum surfaces instead of all-time historical accumulation.
    """
    recent_dates = sorted(all_data.keys(), reverse=True)[:window_days]
    title_appearances = Counter()
    title_info = {}

    for date_str in recent_dates:
        data = all_data[date_str]
        for r in data.get("releases", []):
            mt = r.get("media_type", "")
            if mt == "news":
                continue
            key = (r.get("title", "").lower().strip(), mt)
            if not key[0]:
                continue
            title_appearances[key] += 1

            # Keep the most recent version of the info
            if key not in title_info or date_str > title_info[key]["first_seen"]:
                title_info[key] = {
                    "title": r.get("title", ""),
                    "media_type": mt,
                    "genres": r.get("genres", [])[:3],
                    "synopsis": (r.get("synopsis", "") or "")[:200],
                    "poster_url": r.get("poster_url", ""),
                    "comment_count": r.get("comment_count", 0),
                    "spoiler_counts": r.get("spoiler_counts", {}),
                    "metadata": {
                        k: v for k, v in (r.get("metadata", {}) or {}).items()
                        if k in (
                            "artists",
                            "authors",
                            "studios",
                            "networks",
                            "runtime_minutes",
                            "score",
                            "popularity",
                            "platforms",
                            "publisher",
                            "formats",
                            "labels",
                        )
                    },
                    "first_seen": date_str,
                    "days_seen": title_appearances[key],
                }
            else:
                title_info[key]["days_seen"] = title_appearances[key]

    trending = sorted(
        title_info.values(),
        key=lambda t: (
            t["days_seen"],
            (t.get("metadata") or {}).get("popularity", 0) or 0,
            t.get("comment_count", 0),
        ),
        reverse=True,
    )

    return trending[:20]


def compute_archive_stats(all_data):
    """
    Build archive metadata: per-date stats for the date picker,
    weekly and monthly summaries.
    """
    dates = []
    weekly = {}
    monthly = {}

    for date_str in sorted(all_data.keys()):
        data = all_data[date_str]
        releases = data.get("releases", [])

        type_counts = {}
        for r in releases:
            mt = r.get("media_type", "other")
            type_counts[mt] = type_counts.get(mt, 0) + 1

        dates.append({
            "date": date_str,
            "total": len(releases),
            "types": type_counts,
        })

        try:
            dt = datetime.strptime(date_str, "%Y-%m-%d")
            week_key = dt.strftime("%Y-W%W")
            month_key = dt.strftime("%Y-%m")

            if week_key not in weekly:
                weekly[week_key] = {"week": week_key, "days": 0, "total": 0, "types": {}}
            weekly[week_key]["days"] += 1
            weekly[week_key]["total"] += len(releases)
            for mt, count in type_counts.items():
                weekly[week_key]["types"][mt] = weekly[week_key]["types"].get(mt, 0) + count

            if month_key not in monthly:
                monthly[month_key] = {"month": month_key, "days": 0, "total": 0, "types": {}}
            monthly[month_key]["days"] += 1
            monthly[month_key]["total"] += len(releases)
            for mt, count in type_counts.items():
                monthly[month_key]["types"][mt] = monthly[month_key]["types"].get(mt, 0) + count
        except ValueError:
            pass

    return {
        "dates": dates,
        "weekly": list(weekly.values()),
        "monthly": list(monthly.values()),
    }


def write_static_sitemap(all_data, docs_dir, max_urls=1000):
    """Write a newest-first fallback sitemap.xml and robots.txt without creating thousands of static HTML files."""
    sitemap_entries = []
    for date_str in sorted(all_data.keys(), reverse=True):
        for r in all_data[date_str].get("releases", []):
            page_slug = make_slug(r.get("title", ""), date_str, r.get("media_type", "movie"))
            if page_slug:
                sitemap_entries.append((f"https://unreeled.co.za/r/{page_slug}", date_str))
            if len(sitemap_entries) >= max_urls:
                break
        if len(sitemap_entries) >= max_urls:
            break

    sitemap_xml = '<?xml version="1.0" encoding="UTF-8"?>\n'
    sitemap_xml += '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
    sitemap_xml += '  <url><loc>https://unreeled.co.za/</loc><changefreq>daily</changefreq><priority>1.0</priority></url>\n'
    for url, dt in sitemap_entries:
        sitemap_xml += f'  <url><loc>{html_lib.escape(url)}</loc><lastmod>{dt}</lastmod><changefreq>weekly</changefreq></url>\n'
    sitemap_xml += '</urlset>\n'

    with open(docs_dir / "sitemap.xml", "w", encoding="utf-8") as f:
        f.write(sitemap_xml)

    robots = "User-agent: *\nAllow: /\nSitemap: https://unreeled.co.za/sitemap.xml\n"
    with open(docs_dir / "robots.txt", "w", encoding="utf-8") as f:
        f.write(robots)
    print(f"Wrote newest-first sitemap.xml ({len(sitemap_entries)} URLs) + robots.txt")


def build(generate_seo=False):
    project_root = Path(__file__).parent.parent
    docs_dir = project_root / "docs"

    # Build only from docs/, which is the published GitHub Pages output tree.
    data_dir = docs_dir / "data"
    template_file = docs_dir / "template.html"
    output_file = docs_dir / "index.html"

    all_data = {}
    json_files = sorted(glob.glob(str(data_dir / "releases_*.json")))

    for filepath in json_files:
        data = load_release_file(filepath)
        if data and data.get("date"):
            all_data[data["date"]] = data

    print(f"Found {len(all_data)} days of release data")

    if not all_data:
        print("No data files found — building with empty data")
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        all_data[today] = {
            "date": today,
            "total_releases": 0,
            "source_stats": {},
            "releases": [],
        }

    latest_date = max(all_data.keys())
    latest_data = all_data[latest_date]
    print(f"Latest date: {latest_date} ({latest_data.get('total_releases', 0)} releases)")

    latest_releases = process_releases(latest_data.get("releases", []))
    sorted_dates_desc = sorted(all_data.keys(), reverse=True)

    trending = compute_trending(all_data, window_days=14)
    print(f"Trending titles (14d rolling): {len(trending)}")

    archive = compute_archive_stats(all_data)
    print(
        f"Archive: {len(archive['dates'])} days, {len(archive['weekly'])} weeks, {len(archive['monthly'])} months"
    )

    # Load optional upcoming releases (generated by unreeled_ingest.py --upcoming)
    upcoming_file = data_dir / "upcoming.json"
    upcoming_data = load_release_file(upcoming_file) if upcoming_file.exists() else None
    upcoming_releases = (upcoming_data or {}).get("releases", [])[:120]

    inject_data = {
        "latest_date": latest_date,
        "built_at": utcnow_iso(),
        "dates_available": sorted_dates_desc,
        "latest": {
            "date": latest_date,
            "total_releases": latest_data.get("total_releases", len(latest_releases)),
            "source_stats": latest_data.get("source_stats", {}),
            "releases": latest_releases,
        },
        "historical": {},
        "trending": trending,
        "upcoming": upcoming_releases,
        "archive": archive,
    }

    json_str = json.dumps(inject_data, ensure_ascii=False, separators=(",", ":"))
    json_str = (
        json_str
        .replace("</", "<\\/")
        .replace("<!--", "<\\!--")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )

    if not template_file.exists():
        print(f"ERROR: Template not found at {template_file}")
        return False

    with open(template_file, "r", encoding="utf-8") as f:
        template = f.read()

    html = template.replace("__RELEASE_DATA_PLACEHOLDER__", json_str)

    with open(output_file, "w", encoding="utf-8") as f:
        f.write(html)

    file_size = output_file.stat().st_size / 1024
    print(f"Built {output_file} ({file_size:.0f} KB)")
    print(f"  Latest: {len(latest_releases)} releases from {latest_date}")
    print(f"  Upcoming: {len(upcoming_releases)} releases")
    print(f"  Trending: {len(trending)} titles")

    if generate_seo:
        generate_release_pages(all_data, docs_dir)
    else:
        write_static_sitemap(all_data, docs_dir)

    return True


def generate_release_pages(all_data, docs_dir):
    """Generate individual SEO-friendly HTML pages for each release (opt-in legacy mode)."""
    releases_dir = docs_dir / "r"
    releases_dir.mkdir(exist_ok=True)

    count = 0
    sitemap_entries = []

    for date_str in sorted(all_data.keys(), reverse=True):
        data = all_data[date_str]
        for r in data.get("releases", []):
            title = r.get("title", "")
            if not title:
                continue

            media_type = r.get("media_type", "movie")
            page_slug = make_slug(title, date_str, media_type)
            if not page_slug:
                continue

            synopsis = r.get("synopsis", "") or ""
            genres = ", ".join(r.get("genres", [])[:5])
            poster = r.get("poster_url", "") or ""

            mc_labels = {
                "movie": "Film",
                "tv": "TV",
                "book": "Book",
                "game": "Game",
                "anime": "Anime",
                "music": "Music",
                "podcast": "Podcast",
                "boardgame": "Board Game",
                "disc": "Physical",
                "news": "News",
            }
            type_label = mc_labels.get(media_type, media_type.title())

            desc = synopsis[:160] if synopsis else f"New {type_label.lower()} release: {title}"
            e_title = html_lib.escape(title, quote=True)
            e_desc = html_lib.escape(desc, quote=True)
            e_syn = html_lib.escape(synopsis[:300], quote=True)
            e_genres = html_lib.escape(genres, quote=True)
            e_poster = html_lib.escape(poster, quote=True)
            deep_url = f"https://unreeled.co.za/?date={date_str}&slug={page_slug}"

            html = f'''<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{e_title} — {type_label} | UNREELED</title>
<meta name="description" content="{e_desc}">
<meta property="og:title" content="{e_title} — {type_label} Release">
<meta property="og:description" content="{e_desc}">
<meta property="og:type" content="website">
<meta property="og:url" content="https://unreeled.co.za/r/{page_slug}">
<meta property="og:site_name" content="UNREELED">
{f'<meta property="og:image" content="{e_poster}">' if poster else ''}
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:title" content="{e_title} — {type_label} | UNREELED">
<meta name="twitter:description" content="{e_desc}">
{f'<meta name="twitter:image" content="{e_poster}">' if poster else ''}
<link rel="canonical" href="https://unreeled.co.za/r/{page_slug}">
<style>
*{{margin:0;padding:0;box-sizing:border-box}}
body{{background:#08090c;color:#e8e8ec;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh;padding:20px}}
.card{{max-width:500px;width:100%;background:#0f1014;border:1px solid #1e1f28;border-radius:16px;overflow:hidden}}
.poster{{width:100%;height:280px;object-fit:cover;display:block}}
.info{{padding:20px}}
.type{{display:inline-block;padding:3px 10px;border-radius:4px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.7px;background:rgba(255,107,53,0.15);color:#ff6b35;margin-bottom:10px}}
h1{{font-size:24px;font-weight:700;letter-spacing:-0.5px;margin-bottom:8px}}
.date{{font-size:13px;color:#5e5e6e;margin-bottom:12px}}
.desc{{font-size:14px;color:#a0a0ae;line-height:1.6;margin-bottom:16px}}
.genres{{font-size:12px;color:#5e5e6e;margin-bottom:16px}}
.cta{{display:inline-block;padding:12px 28px;background:#ff6b35;color:#fff;border-radius:8px;font-size:14px;font-weight:600;text-decoration:none}}
.cta:hover{{filter:brightness(1.1)}}
.footer{{text-align:center;padding:16px;font-size:12px;color:#5e5e6e}}
</style>
</head>
<body>
<div class="card">
{f'<img class="poster" src="{e_poster}" alt="{e_title}">' if poster else ''}
<div class="info">
<span class="type">{type_label}</span>
<h1>{e_title}</h1>
<div class="date">Released {date_str}</div>
{f'<p class="desc">{e_syn}</p>' if synopsis else ''}
{f'<div class="genres">{e_genres}</div>' if genres else ''}
<a class="cta" href="{deep_url}">View on UNREELED →</a>
</div>
<div class="footer">Track daily releases across movies, TV, books, games, anime &amp; more at <a href="https://unreeled.co.za" style="color:#ff6b35">unreeled.co.za</a></div>
</div>
</body>
</html>'''

            page_file = releases_dir / f"{page_slug}.html"
            with open(page_file, "w", encoding="utf-8") as f:
                f.write(html)

            sitemap_entries.append((f"https://unreeled.co.za/r/{page_slug}", date_str))
            count += 1

    sitemap_xml = '<?xml version="1.0" encoding="UTF-8"?>\n'
    sitemap_xml += '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
    sitemap_xml += '  <url><loc>https://unreeled.co.za/</loc><changefreq>daily</changefreq><priority>1.0</priority></url>\n'
    for url, dt in sitemap_entries[:5000]:
        sitemap_xml += f'  <url><loc>{html_lib.escape(url)}</loc><lastmod>{dt}</lastmod><changefreq>weekly</changefreq></url>\n'
    sitemap_xml += '</urlset>\n'

    with open(docs_dir / "sitemap.xml", "w", encoding="utf-8") as f:
        f.write(sitemap_xml)

    robots = "User-agent: *\nAllow: /\nSitemap: https://unreeled.co.za/sitemap.xml\n"
    with open(docs_dir / "robots.txt", "w", encoding="utf-8") as f:
        f.write(robots)

    print(f"Generated {count} release pages + sitemap.xml + robots.txt")
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build the Unreeled static site")
    parser.add_argument(
        "--homepage-only",
        action="store_true",
        help="Build index.html without regenerating individual SEO release pages (now default)",
    )
    parser.add_argument(
        "--generate-seo",
        action="store_true",
        help="Also generate static HTML pages in docs/r/ (optional; Cloudflare Worker handles /r/* dynamically)",
    )
    args = parser.parse_args()
    success = build(generate_seo=args.generate_seo and not args.homepage_only)
    exit(0 if success else 1)
