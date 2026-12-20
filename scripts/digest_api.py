"""
Shared helpers for the Unreeled email digest: the subscriber list lives in Cloudflare D1
behind the `unreeled-analytics` Worker (replaced Supabase in Dec 2026).

Environment:
  DIGEST_API_URL  Worker base URL (default https://unreeled-analytics.keenest.workers.dev)
  DIGEST_TOKEN    shared secret, same value as the Worker's DIGEST_TOKEN secret
  RESEND_API_KEY  Resend key for sending

This repo is public, so its Action logs are public too: never log a full email address,
use mask_email().
"""

import logging
import os
import time
from urllib.parse import quote

import requests

logger = logging.getLogger("unreeled_digest")

DIGEST_API_URL = os.environ.get("DIGEST_API_URL", "https://unreeled-analytics.keenest.workers.dev").rstrip("/")
# strip(): a pasted secret often carries a trailing newline, which is invalid in a header.
DIGEST_TOKEN = os.environ.get("DIGEST_TOKEN", "").strip()
RESEND_API_KEY = os.environ.get("RESEND_API_KEY", "")
SITE_URL = "https://unreeled.co.za"
FROM_EMAIL = "Unreeled <digest@unreeled.co.za>"


def mask_email(email):
    user, _, domain = (email or "").partition("@")
    if not domain:
        return "***"
    return (user[:2] if len(user) > 2 else user[:1]) + "***@" + domain


def unsubscribe_url(token):
    return f"{DIGEST_API_URL}/digest/unsubscribe?t={quote(token)}"


def confirm_url(token):
    return f"{DIGEST_API_URL}/digest/confirm?t={quote(token)}"


def manage_url(token):
    """Signs the reader in on the site and opens My digest (their own subscriber token)."""
    return f"{SITE_URL}/?manage={quote(token)}"


def signin_url(token):
    return f"{SITE_URL}/?signin={quote(token)}"


def api(method, path, json_body=None):
    """Call the Worker; retry brief network or 5xx failures, then raise."""
    headers = {"Authorization": f"Bearer {DIGEST_TOKEN}", "Content-Type": "application/json"}
    for attempt in range(1, 5):
        try:
            resp = requests.request(method, f"{DIGEST_API_URL}{path}", headers=headers, json=json_body, timeout=30)
            if resp.status_code >= 500 and attempt < 4:
                reason = f"HTTP {resp.status_code}"
            else:
                resp.raise_for_status()
                return resp.json()
        except (requests.Timeout, requests.ConnectionError) as exc:
            if attempt == 4:
                raise
            reason = type(exc).__name__
        delay = 2 ** attempt
        logger.warning("Digest API %s %s failed (%s); retry %d/3 in %ds", method, path, reason, attempt, delay)
        time.sleep(delay)


def send_email(to, subject, html, unsubscribe_token=None):
    payload = {"from": FROM_EMAIL, "to": [to], "subject": subject, "html": html}
    if unsubscribe_token:
        # One-click unsubscribe button in Gmail/Apple Mail/Outlook (RFC 8058).
        payload["headers"] = {
            "List-Unsubscribe": f"<{unsubscribe_url(unsubscribe_token)}>",
            "List-Unsubscribe-Post": "List-Unsubscribe=One-Click",
        }
    resp = requests.post(
        "https://api.resend.com/emails",
        headers={"Authorization": f"Bearer {RESEND_API_KEY}", "Content-Type": "application/json"},
        json=payload,
        timeout=30,
    )
    if resp.status_code in (200, 201):
        return True
    logger.error("Resend error for %s: %s %s", mask_email(to), resp.status_code, resp.text[:300])
    return False
