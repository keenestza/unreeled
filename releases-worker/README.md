# Unreeled Releases & SEO Worker

Dedicated Cloudflare Worker + D1 database for Unreeled's release archive, global search, upcoming calendar, dynamic `/r/:slug` SEO pages, and `/sitemap.xml`—keeping `analytics-worker/` separate.

## First-time Setup

1. Create the D1 database and copy the returned `database_id` into `wrangler.jsonc`:
   ```powershell
   npx wrangler d1 create unreeled-releases
   ```
2. Apply the schema:
   ```powershell
   npx wrangler d1 execute unreeled-releases --remote --file=schema.sql
   ```
3. Set the ingestion secret (and add the same value as `RELEASES_INGEST_TOKEN` in GitHub Actions secrets):
   ```powershell
   npx wrangler secret put INGEST_TOKEN
   ```
4. Deploy the Worker:
   ```powershell
   npx wrangler deploy
   ```
5. Attach routes on `unreeled.co.za` in Cloudflare Dashboard (or `wrangler.jsonc` `routes`):
   - `unreeled.co.za/api/*`
   - `unreeled.co.za/r/*`
   - `unreeled.co.za/sitemap.xml`
6. Backfill existing `docs/data/releases_*.json` into D1:
   ```powershell
   python scripts/sync_d1.py --all --url https://unreeled-releases.<your-subdomain>.workers.dev --token <INGEST_TOKEN>
   ```
