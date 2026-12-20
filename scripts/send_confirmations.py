"""
Unreeled - send "confirm your digest signup" and "sign in" emails.

Run by .github/workflows/digest-confirmations.yml, which the `unreeled-analytics`
Worker starts whenever someone signs up or asks to sign in on the site. Picks up every
confirmation and sign-in email that hasn't gone out yet, sends it, and tells the Worker.

Requires: RESEND_API_KEY, DIGEST_TOKEN (see digest_api.py)
Usage: python scripts/send_confirmations.py [--dry-run]
"""

import html as html_lib
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from digest_api import DIGEST_TOKEN, RESEND_API_KEY, SITE_URL, api, confirm_url, mask_email, send_email, signin_url  # noqa: E402
from send_digest import MC, unreeled_header_html  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("unreeled_confirm")

DRY_RUN = "--dry-run" in sys.argv


def picks_summary(picks):
    types = [MC[t]["icon"] + " " + MC[t]["label"] for t in (picks.get("media_types") or []) if t in MC]
    genres = list(picks.get("genres") or [])
    parts = []
    if types:
        parts.append(", ".join(types))
    if genres:
        parts.append("genres: " + ", ".join(genres[:12]) + (" …" if len(genres) > 12 else ""))
    return html_lib.escape(" · ".join(parts)) if parts else "your picks"


def build_confirm_html(link, picks):
    return f'''<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head>
<body style="margin:0;padding:0;background:#08090c;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif">
<div style="max-width:600px;margin:0 auto;padding:20px">
{unreeled_header_html("Confirm your daily digest", "One click and you're in")}
<div style="padding:24px 0;text-align:center">
<p style="color:#a0a0ae;font-size:14px;line-height:1.6;margin:0 0 8px">Someone (hopefully you) asked for the Unreeled daily release digest at this address.</p>
<p style="color:#8888a0;font-size:12px;line-height:1.6;margin:0 0 22px">You'll get: {picks_summary(picks)}</p>
<a href="{link}" style="display:inline-block;background:#ff6b35;color:#fff;padding:12px 32px;border-radius:8px;font-size:14px;font-weight:600;text-decoration:none">Yes, send me the digest</a>
</div>
<div style="border-top:1px solid #1e1f28;padding:20px 0;text-align:center"><p style="color:#8888a0;font-size:11px;margin:0">Didn't ask for this? Just ignore this email and nothing will be sent.<br>The link works for 7 days. <a href="{SITE_URL}" style="color:#ff6b35;text-decoration:none">unreeled.co.za</a></p></div>
</div></body></html>'''


def build_signin_html(link):
    return f'''<!DOCTYPE html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head>
<body style="margin:0;padding:0;background:#08090c;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif">
<div style="max-width:600px;margin:0 auto;padding:20px">
{unreeled_header_html("Sign in to Unreeled", "Manage your daily digest")}
<div style="padding:24px 0;text-align:center">
<p style="color:#a0a0ae;font-size:14px;line-height:1.6;margin:0 0 22px">Click below to sign in on unreeled.co.za. You can then change your digest picks or unsubscribe.</p>
<a href="{link}" style="display:inline-block;background:#ff6b35;color:#fff;padding:12px 32px;border-radius:8px;font-size:14px;font-weight:600;text-decoration:none">Sign me in</a>
</div>
<div style="border-top:1px solid #1e1f28;padding:20px 0;text-align:center"><p style="color:#8888a0;font-size:11px;margin:0">Didn't ask for this? Just ignore this email: nobody can sign in without the link.<br>The link works once, for 30 minutes. <a href="{SITE_URL}" style="color:#ff6b35;text-decoration:none">unreeled.co.za</a></p></div>
</div></body></html>'''


def send_signins():
    """Returns (sent, failed)."""
    pending = api("GET", "/digest/pending-logins").get("pending", [])
    logger.info("%d sign-in email(s) to send", len(pending))
    sent_ids = []
    for p in pending:
        if DRY_RUN:
            logger.info("[dry run] would send sign-in link to %s", mask_email(p["email"]))
            continue
        if send_email(p["email"], "Your Unreeled sign-in link", build_signin_html(signin_url(p["token"]))):
            sent_ids.append(p["id"])
            logger.info("Sign-in link sent to %s", mask_email(p["email"]))
    if sent_ids:
        api("POST", "/digest/logins-sent", {"ids": sent_ids})
    return len(sent_ids), 0 if DRY_RUN else len(pending) - len(sent_ids)


def main():
    if not DIGEST_TOKEN or (not RESEND_API_KEY and not DRY_RUN):
        logger.error("DIGEST_TOKEN and RESEND_API_KEY must be set")
        sys.exit(1)

    pending = api("GET", "/digest/pending-confirmations").get("pending", [])
    logger.info("%d confirmation email(s) to send", len(pending))

    sent_ids = []
    for p in pending:
        html = build_confirm_html(confirm_url(p["confirm_token"]), p.get("picks") or {})
        if DRY_RUN:
            logger.info("[dry run] would send confirmation to %s", mask_email(p["email"]))
            continue
        if send_email(p["email"], "Confirm your Unreeled daily digest", html):
            sent_ids.append(p["id"])
            logger.info("Confirmation sent to %s", mask_email(p["email"]))

    if sent_ids:
        api("POST", "/digest/confirmations-sent", {"ids": sent_ids})
    failed = 0 if DRY_RUN else len(pending) - len(sent_ids)
    s_sent, s_failed = send_signins()
    logger.info("Done: %d confirmation(s) sent, %d sign-in(s) sent, %d failed", len(sent_ids), s_sent, failed + s_failed)
    if failed or s_failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
