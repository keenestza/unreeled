# Unreeled analytics collector + email digest

## Email digest (replaced Supabase, Dec 2026)

The site has no accounts. People pick categories/genres, enter an email, and this Worker stores
them in the `digest_subscribers` table (same D1 database as the analytics events).

- `POST /digest/subscribe` (site) saves the picks as pending and starts the GitHub Action
  `digest-confirmations.yml`, which emails the confirmation link via Resend.
- `GET /digest/confirm?t=` activates the subscriber.
- `GET/POST /digest/unsubscribe?t=` stops the emails (GET only shows a button; POST also
  serves the one-click unsubscribe header in each email).
- `GET /digest/subscribers`, `GET /digest/pending-confirmations`, `POST /digest/confirmations-sent`
  are for the GitHub Actions and need `Authorization: Bearer <DIGEST_TOKEN>`.
- `POST /feedback` stores the site's feedback form in `site_feedback`.

Setup (once): `npx wrangler d1 execute unreeled-analytics --remote --file=schema-digest.sql`,
`npx wrangler deploy`, then `.\set-digest-token.ps1` (Worker secret + GitHub secret `DIGEST_TOKEN`).
The Worker's existing `GITHUB_PAT` starts the confirmation Action.

Subscriber counts:

```powershell
npx wrangler d1 execute unreeled-analytics --remote --command "SELECT status, COUNT(*) AS n FROM digest_subscribers GROUP BY status"
```

Latest feedback:

```powershell
npx wrangler d1 execute unreeled-analytics --remote --command "SELECT id, created_at, feedback_type, subject, email FROM site_feedback ORDER BY id DESC LIMIT 20"
```

## Analytics events

Privacy-minimal first-party event collector for Unreeled. It stores event names,
coarse metadata, page paths, device classes, and timestamps in Cloudflare D1.
It does not collect search terms, release titles, account details, or IP
addresses.

Query recent totals:

```powershell
npx wrangler d1 execute unreeled-analytics --remote --command "SELECT event_name, COUNT(*) AS total FROM analytics_events GROUP BY event_name ORDER BY total DESC"
```

Query MerchShake clicks by placement:

```powershell
npx wrangler d1 execute unreeled-analytics --remote --command "SELECT json_extract(properties, '$.placement') AS placement, COUNT(*) AS clicks FROM analytics_events WHERE event_name = 'merchshake_click' GROUP BY placement ORDER BY clicks DESC"
```

Query daily MerchShake clicks:

```powershell
npx wrangler d1 execute unreeled-analytics --remote --command "SELECT date(created_at) AS day, COUNT(*) AS clicks FROM analytics_events WHERE event_name = 'merchshake_click' GROUP BY day ORDER BY day DESC LIMIT 30"
```
