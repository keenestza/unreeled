"""
Unreeled - Daily Email Digest
Sends each confirmed subscriber the day's releases that match the categories
and genres they picked on the site, plus a Friday weekly recap.

Subscribers come from the `unreeled-analytics` Worker (Cloudflare D1), not Supabase.

Requires:
  RESEND_API_KEY, DIGEST_TOKEN (and optionally DIGEST_API_URL), see digest_api.py

Usage: python scripts/send_digest.py [--dry-run]
"""

import os
import sys
import json
import html as html_lib
import logging
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from digest_api import (  # noqa: E402
    manage_url,
    DIGEST_TOKEN, RESEND_API_KEY, SITE_URL, api, mask_email, send_email, unsubscribe_url,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("unreeled_digest")

DRY_RUN = "--dry-run" in sys.argv

MC = {
    "movie": {"icon": "\U0001f3ac", "label": "Film", "color": "#6366f1"},
    "tv": {"icon": "\U0001f4fa", "label": "TV", "color": "#a855f7"},
    "book": {"icon": "\U0001f4d6", "label": "Book", "color": "#14b8a6"},
    "game": {"icon": "\U0001f3ae", "label": "Game", "color": "#f43f5e"},
    "anime": {"icon": "\U0001f38c", "label": "Anime", "color": "#ec4899"},
    "music": {"icon": "\U0001f3b5", "label": "Music", "color": "#eab308"},
    "podcast": {"icon": "\U0001f399", "label": "Podcast", "color": "#8b5cf6"},
    "boardgame": {"icon": "\U0001f3b2", "label": "Board Game", "color": "#06b6d4"},
    "disc": {"icon": "\U0001f4bf", "label": "Physical", "color": "#0ea5e9"},
    "news": {"icon": "\U0001f4f0", "label": "News", "color": "#64748b"},
}


def make_release_url(r, date_str):
    title = (r.get("title") or "").lower().strip()
    slug = "".join(c if c.isalnum() or c == " " else "" for c in title)
    slug = "-".join(slug.split())[:80]
    if not slug:
        return SITE_URL
    mt = r.get("media_type", "movie")
    d = r.get("release_date") or date_str
    page_slug = f"{d}-{mt}-{slug}"
    return f"{SITE_URL}/?date={d}&slug={page_slug}"


def unreeled_header_html(heading, subtitle):
    """Email-safe Unreeled logo lockup (orange U mark + wordmark) linked to unreeled.co.za."""
    return f'''<div style="text-align:center;padding:24px 0 20px;border-bottom:1px solid #1e1f28">
<a href="{SITE_URL}" style="display:inline-block;text-decoration:none;margin-bottom:12px">
  <table role="presentation" cellpadding="0" cellspacing="0" border="0" style="margin:0 auto;border-collapse:collapse">
    <tr>
      <td style="background:#ff6b35;border-radius:8px;width:34px;height:34px;text-align:center;vertical-align:middle;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;font-size:19px;font-weight:800;color:#ffffff;line-height:34px">U</td>
      <td style="padding-left:10px;font-family:Georgia,'Times New Roman',serif;font-size:24px;font-weight:700;color:#ffffff;letter-spacing:-0.5px;vertical-align:middle">unreeled</td>
    </tr>
  </table>
</a>
<h1 style="color:#e8e8ec;font-size:22px;font-weight:700;margin:6px 0 4px;letter-spacing:-0.5px">{heading}</h1>
<p style="color:#8888a0;font-size:13px;margin:0 0 8px">{subtitle}</p>
<a href="{SITE_URL}" style="color:#ff6b35;font-size:12px;font-weight:600;text-decoration:none">unreeled.co.za &#8599;</a>
</div>'''


def footer_html(intro, unsub_token):
    return (
        '<div style="border-top:1px solid #1e1f28;padding:20px 0;text-align:center"><p style="color:#8888a0;font-size:11px;margin:0">'
        f'{intro}<br><a href="{manage_url(unsub_token)}" style="color:#ff6b35;text-decoration:none">Manage my picks</a>'
        ' (signs you in on unreeled.co.za)<br><br>'
        f'<a href="{unsubscribe_url(unsub_token)}" style="color:#8888a0;text-decoration:underline">Unsubscribe</a>'
        '</p></div>'
    )


def load_active_subscribers():
    data = api("GET", "/digest/subscribers")
    return data.get("subscribers", [])


def load_todays_releases():
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    path = os.path.join("docs", "data", f"releases_{today}.json")
    if not os.path.exists(path):
        # Fallback to latest.json in case the workflow crossed 00:00 UTC
        fallback = os.path.join("docs", "data", "latest.json")
        if os.path.exists(fallback):
            logger.warning(f"No release file for {today}; falling back to {fallback}")
            path = fallback
        else:
            logger.warning(f"No release file: {path}")
            return [], today
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    date_str = data.get("date") or today
    releases = data.get("releases", [])
    logger.info(f"Loaded {len(releases)} releases for {date_str}")
    return releases, date_str


def match_releases(releases, picks):
    """picks = {"media_types": [...], "genres": [...]} as chosen on the site.
    TV gets its own section, but only for people who picked TV (before Dec 2026
    every digest listed all TV releases, whatever the picks)."""
    matched = {"watchlist": [], "subscription": [], "tv": []}
    sub_types = set(picks.get("media_types") or [])
    sub_genres = {g.lower() for g in (picks.get("genres") or [])}

    for r in releases:
        if r.get("media_type") == "tv":
            if "tv" in sub_types:
                matched["tv"].append(r)
            continue
        if r.get("media_type") in sub_types:
            matched["subscription"].append(r)
            continue
        release_genres = {g.lower() for g in (r.get("genres") or [])}
        if release_genres & sub_genres:
            matched["subscription"].append(r)
    return matched


def tv_badge_html(r):
    meta = r.get("metadata") or {}
    if r.get("media_type") != "tv":
        return ""
    kind = meta.get("tv_release_kind", "")
    base = "display:inline-block;padding:2px 6px;border-radius:4px;font-size:10px;font-weight:700;margin-left:8px;color:#fff;vertical-align:middle"
    if kind == "series_premiere":
        return f'<span style="{base};background:#16a34a">Brand New Series</span>'
    if kind == "season_premiere":
        return f'<span style="{base};background:#2563eb">New Season</span>'
    if kind == "new_episode":
        return f'<span style="{base};background:#7c3aed">New Episode</span>'
    return ""


def build_email_html(username, matched, date, unsub_token):
    wl = matched["watchlist"]
    sub = matched["subscription"][:20]
    tv = matched["tv"]
    seen = set()
    unique_wl, unique_sub, unique_tv = [], [], []
    for r in wl:
        k = (r.get("title", ""), r.get("media_type", ""))
        if k not in seen:
            seen.add(k)
            unique_wl.append(r)
    for r in sub:
        k = (r.get("title", ""), r.get("media_type", ""))
        if k not in seen:
            seen.add(k)
            unique_sub.append(r)
    for r in tv:
        k = (r.get("title", ""), r.get("media_type", ""))
        if k not in seen:
            seen.add(k)
            unique_tv.append(r)
    if not unique_wl and not unique_sub and not unique_tv:
        return None

    fdate = datetime.strptime(date, "%Y-%m-%d").strftime("%B %d, %Y")
    e_user = html_lib.escape(username or "there")
    html = f'''<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head>
<body style="margin:0;padding:0;background:#08090c;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif">
<div style="max-width:600px;margin:0 auto;padding:20px">
{unreeled_header_html("Your Daily Digest", fdate)}
<p style="color:#a0a0ae;font-size:14px;padding:20px 0 0">Hey {e_user} \U0001f44b</p>'''

    if unique_wl:
        html += '<div style="padding:16px 0"><h2 style="color:#ff6b35;font-size:16px;font-weight:700;margin:0 0 12px">\u2b50 From Your Watchlist</h2>'
        for r in unique_wl:
            mc = MC.get(r.get("media_type", "movie"), MC["movie"])
            title = html_lib.escape(r.get("title", "Unknown"))
            url = make_release_url(r, date)
            raw_syn = r.get("synopsis") or ""
            syn = html_lib.escape(raw_syn[:120] + ("..." if len(raw_syn) > 120 else ""))
            genres = html_lib.escape(", ".join((r.get("genres") or [])[:3]))
            html += f'<div style="background:#0f1014;border:1px solid #1e1f28;border-left:3px solid {mc["color"]};border-radius:8px;padding:14px;margin-bottom:8px"><a href="{url}" style="font-size:15px;font-weight:600;color:#e8e8ec;text-decoration:none">{title}</a>{tv_badge_html(r)}<span style="background:rgba(255,255,255,0.08);padding:2px 6px;border-radius:3px;font-size:10px;color:{mc["color"]};margin-left:8px">{mc["label"]}</span>'
            if syn:
                html += f'<p style="color:#a0a0ae;font-size:12px;margin:6px 0 0;line-height:1.5">{syn}</p>'
            if genres:
                html += f'<p style="color:#8888a0;font-size:11px;margin:4px 0 0">{genres}</p>'
            html += '</div>'
        html += '</div>'

    if unique_sub:
        html += '<div style="padding:16px 0"><h2 style="color:#a0a0ae;font-size:16px;font-weight:700;margin:0 0 12px">\U0001f4e1 From Your Picks</h2>'
        for r in unique_sub:
            mc = MC.get(r.get("media_type", "movie"), MC["movie"])
            title = html_lib.escape(r.get("title", "Unknown"))
            url = make_release_url(r, date)
            genres = html_lib.escape(", ".join((r.get("genres") or [])[:3]))
            html += f'<div style="background:#0f1014;border:1px solid #1e1f28;border-left:3px solid {mc["color"]};border-radius:8px;padding:12px;margin-bottom:6px"><a href="{url}" style="font-size:14px;font-weight:600;color:#e8e8ec;text-decoration:none">{mc["icon"]} {title}</a>{tv_badge_html(r)}'
            if genres:
                html += f'<span style="color:#8888a0;font-size:11px;margin-left:8px">{genres}</span>'
            html += '</div>'
        html += '</div>'

    if unique_tv:
        html += '<div style="padding:16px 0"><h2 style="color:#a855f7;font-size:16px;font-weight:700;margin:0 0 12px">\U0001f4fa TV Releases</h2>'
        for r in unique_tv:
            title = html_lib.escape(r.get("title", "Unknown"))
            url = make_release_url(r, date)
            genres = html_lib.escape(", ".join((r.get("genres") or [])[:3]))
            html += f'<div style="background:#0f1014;border:1px solid #1e1f28;border-left:3px solid {MC["tv"]["color"]};border-radius:8px;padding:12px;margin-bottom:6px"><a href="{url}" style="font-size:14px;font-weight:600;color:#e8e8ec;text-decoration:none">{MC["tv"]["icon"]} {title}</a>{tv_badge_html(r)}'
            if genres:
                html += f'<span style="color:#8888a0;font-size:11px;margin-left:8px">{genres}</span>'
            html += '</div>'
        html += '</div>'

    total = len(unique_wl) + len(unique_sub) + len(unique_tv)
    plural = "s" if total != 1 else ""
    # Built outside the big f-string: GitHub runs Python 3.11, which allows no backslashes
    # or nested f-strings inside an f-string expression.
    footer = footer_html(
        "Today's digest contains " + str(total) + " release" + plural + ' from <a href="' + SITE_URL
        + '" style="color:#ff6b35;text-decoration:none">unreeled.co.za</a>.',
        unsub_token,
    )
    html += f'''<div style="text-align:center;padding:24px 0"><a href="{SITE_URL}" style="display:inline-block;background:#ff6b35;color:#fff;padding:12px 32px;border-radius:8px;font-size:14px;font-weight:600;text-decoration:none">Browse Today's Releases on unreeled.co.za \u2192</a></div>
{footer}
</div></body></html>'''
    return html


def send_weekly_recap(subscribers):
    """Send Friday weekly recap email with the week's top releases."""
    today = datetime.now(timezone.utc)
    if today.weekday() != 4:  # Only on Fridays
        logger.info("Not Friday — skipping weekly recap")
        return

    week_releases = []
    for i in range(7):
        d = (today - timedelta(days=i)).strftime("%Y-%m-%d")
        path = os.path.join("docs", "data", f"releases_{d}.json")
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            week_releases.extend(data.get("releases", []))

    if not week_releases:
        logger.info("No releases this week")
        return

    week_releases.sort(key=lambda r: (r.get("metadata") or {}).get("popularity", 0), reverse=True)
    top10 = week_releases[:10]

    type_counts = {}
    for r in week_releases:
        t = r.get("media_type", "other")
        type_counts[t] = type_counts.get(t, 0) + 1

    week_start = (today - timedelta(days=6)).strftime("%b %d")
    week_end = today.strftime("%b %d, %Y")
    today_str = today.strftime("%Y-%m-%d")

    recap_header = unreeled_header_html("\U0001f3ac Weekly Recap", f"{week_start} — {week_end}")
    html = f'''<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head>
<body style="margin:0;padding:0;background:#08090c;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif">
<div style="max-width:600px;margin:0 auto;padding:20px">
{recap_header}

<div style="padding:20px 0">
<p style="color:#a0a0ae;font-size:14px;margin-bottom:16px">This week on <a href="{SITE_URL}" style="color:#ff6b35;text-decoration:none">Unreeled</a>: <b style="color:#e8e8ec">{len(week_releases)} releases</b> across {len(type_counts)} media types.</p>

<div style="display:flex;flex-wrap:wrap;gap:8px;margin-bottom:20px">'''

    for t, count in sorted(type_counts.items(), key=lambda x: x[1], reverse=True):
        mc = MC.get(t, MC.get("movie"))
        html += f'<span style="padding:4px 10px;background:#16171d;border:1px solid #1e1f28;border-radius:6px;font-size:12px;color:#a0a0ae">{mc["icon"]} {mc["label"]}: {count}</span>'

    html += '''</div>
<h2 style="color:#ff6b35;font-size:16px;font-weight:700;margin:0 0 12px">\U0001f525 Top 10 This Week</h2>'''

    for i, r in enumerate(top10):
        mc = MC.get(r.get("media_type", "movie"), MC["movie"])
        title = html_lib.escape(r.get("title", "Unknown"))
        url = make_release_url(r, today_str)
        raw_syn = r.get("synopsis") or ""
        syn = html_lib.escape(raw_syn[:100] + ("..." if len(raw_syn) > 100 else ""))

        syn_html = f'<div style="font-size:12px;color:#8888a0;line-height:1.4">{syn}</div>' if syn else ""
        html += f'''<div style="display:flex;gap:12px;padding:12px;background:#0f1014;border:1px solid #1e1f28;border-left:3px solid {mc["color"]};border-radius:8px;margin-bottom:8px">
<div style="width:28px;height:28px;border-radius:6px;background:rgba(255,107,53,0.12);display:flex;align-items:center;justify-content:center;font-size:13px;font-weight:700;color:#ff6b35;flex-shrink:0">{i+1}</div>
<div style="flex:1;min-width:0"><div style="font-size:14px;font-weight:600;color:#e8e8ec;margin-bottom:2px"><a href="{url}" style="color:#e8e8ec;text-decoration:none">{title}</a> <span style="font-size:10px;color:{mc["color"]}">{mc["label"]}</span></div>
{syn_html}</div></div>'''

    html += f'''</div>
<div style="text-align:center;padding:24px 0"><a href="{SITE_URL}" style="display:inline-block;background:#ff6b35;color:#fff;padding:12px 32px;border-radius:8px;font-size:14px;font-weight:600;text-decoration:none">Explore All Releases on unreeled.co.za \u2192</a></div>
__FOOTER__
</div></body></html>'''

    sent = 0
    subject = f"\U0001f525 Unreeled Weekly Recap — {week_start} to {week_end}"
    recap_intro = f'Weekly recap from <a href="{SITE_URL}" style="color:#ff6b35;text-decoration:none">unreeled.co.za</a>.'
    for s in subscribers:
        personal = html.replace("__FOOTER__", footer_html(recap_intro, s["token"]))
        if DRY_RUN:
            logger.info("[dry run] would send recap to %s", mask_email(s["email"]))
            continue
        if send_email(s["email"], subject, personal, unsubscribe_token=s["token"]):
            sent += 1

    logger.info(f"Weekly recap: sent to {sent} subscribers")


def main():
    if not RESEND_API_KEY and not DRY_RUN:
        logger.error("RESEND_API_KEY not set")
        return
    if not DIGEST_TOKEN:
        logger.error("DIGEST_TOKEN not set — can't read the subscriber list")
        sys.exit(1)

    releases, today = load_todays_releases()
    if not releases:
        logger.info("No releases — skipping")
        return

    subscribers = load_active_subscribers()
    logger.info(f"{len(subscribers)} confirmed subscribers")

    sent = skipped = errors = 0
    fdate = datetime.strptime(today, "%Y-%m-%d").strftime("%b %d")

    for s in subscribers:
        matched = match_releases(releases, s.get("picks") or {})
        html = build_email_html("there", matched, today, s["token"])
        if not html:
            skipped += 1
            continue

        sc, tc = len(matched["subscription"]), len(matched["tv"])
        parts = []
        if sc:
            parts.append(f"{sc} new")
        if tc:
            parts.append(f"{tc} TV")
        subject = f"\U0001f3ac {' + '.join(parts)} release{'s' if (sc + tc) > 1 else ''} — {fdate}"

        if DRY_RUN:
            logger.info("[dry run] would send to %s: %s", mask_email(s["email"]), subject)
            sent += 1
            continue
        if send_email(s["email"], subject, html, unsubscribe_token=s["token"]):
            sent += 1
            logger.info(f"Sent to {mask_email(s['email'])} ({sc} picks, {tc} TV)")
        else:
            errors += 1

    logger.info(f"Done: {sent} sent, {skipped} skipped (nothing matched), {errors} errors")

    try:
        send_weekly_recap(subscribers)
    except Exception as e:
        logger.error(f"Weekly recap failed: {e}")


if __name__ == "__main__":
    main()
