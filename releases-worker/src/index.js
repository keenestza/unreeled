const MEDIA_LABELS = {
  movie: "Film",
  tv: "TV",
  book: "Book",
  game: "Game",
  anime: "Anime",
  music: "Music",
  podcast: "Podcast",
  boardgame: "Board Game",
  disc: "Physical",
  news: "News",
};

function allowedOrigin(origin) {
  if (!origin) return true;
  if (origin === "https://unreeled.co.za" || origin === "https://www.unreeled.co.za") return true;
  return /^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/.test(origin);
}

function corsHeaders(origin) {
  return {
    "Access-Control-Allow-Origin": origin && allowedOrigin(origin) ? origin : "https://unreeled.co.za",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization",
    "Access-Control-Max-Age": "86400",
    Vary: "Origin",
  };
}

function jsonResponse(data, status = 200, origin = "", cacheSeconds = 300) {
  const headers = {
    "Content-Type": "application/json; charset=utf-8",
    ...corsHeaders(origin),
  };
  if (cacheSeconds > 0 && status === 200) {
    headers["Cache-Control"] = `public, max-age=${cacheSeconds}, stale-while-revalidate=${cacheSeconds * 2}`;
  } else {
    headers["Cache-Control"] = "no-store";
  }
  return new Response(JSON.stringify(data), { status, headers });
}

function escHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function makeSlug(title, dateStr, mediaType) {
  const base = String(title || "")
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9 ]+/g, "")
    .trim()
    .replace(/\s+/g, "-")
    .slice(0, 80);
  if (!base) return "";
  return `${dateStr}-${mediaType || "movie"}-${base}`;
}

function safeParseJson(str, fallback) {
  try {
    return JSON.parse(str);
  } catch {
    return fallback;
  }
}

function rowToRelease(row) {
  return {
    slug: row.slug,
    source: row.source,
    media_type: row.media_type,
    title: row.title,
    release_date: row.release_date,
    synopsis: row.synopsis,
    genres: safeParseJson(row.genres, []),
    metadata: safeParseJson(row.metadata, {}),
    poster_url: row.poster_url,
    external_ids: safeParseJson(row.external_ids, {}),
    is_upcoming: Boolean(row.is_upcoming),
  };
}

function timingSafeEqualStr(a, b) {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.byteLength !== bb.byteLength) return false;
  return crypto.subtle.timingSafeEqual(ab, bb);
}

function renderSeoPage(release) {
  const typeLabel = MEDIA_LABELS[release.media_type] || release.media_type;
  const title = escHtml(release.title);
  const desc = escHtml(
    release.synopsis ? release.synopsis.slice(0, 160) : `New ${typeLabel.toLowerCase()} release: ${release.title}`
  );
  const syn = escHtml((release.synopsis || "").slice(0, 360));
  const genres = escHtml((release.genres || []).slice(0, 5).join(" · "));
  const poster = escHtml(release.poster_url || "");
  const slug = escHtml(release.slug);
  const dateStr = escHtml(release.release_date);
  const deepUrl = `https://unreeled.co.za/?date=${encodeURIComponent(release.release_date)}&slug=${encodeURIComponent(release.slug)}`;

  const meta = release.metadata || {};
  const zaStream = meta.streaming_za || {};
  const globalStream = meta.streaming || {};
  const providers = Object.keys(zaStream).length ? zaStream : globalStream;
  const providerRegion = Object.keys(zaStream).length ? "South Africa" : "Global";

  let providerHtml = "";
  const provEntries = Object.entries(providers).slice(0, 6);
  if (provEntries.length) {
    const badges = provEntries
      .map(([name, info]) => {
        const lbl = info.type === "sub" ? "Stream" : info.type === "rent" ? "Rent" : info.type === "buy" ? "Buy" : "Watch";
        return `<span class="prov"><small>${escHtml(lbl)}</small> ${escHtml(name)}</span>`;
      })
      .join("");
    providerHtml = `<div class="prov-wrap"><div class="prov-title">Where to Watch (${providerRegion})</div><div class="provs">${badges}</div></div>`;
  }

  const ldJson = JSON.stringify({
    "@context": "https://schema.org",
    "@type": release.media_type === "movie" ? "Movie" : release.media_type === "tv" ? "TVSeries" : "CreativeWork",
    name: release.title,
    datePublished: release.release_date,
    description: release.synopsis || undefined,
    image: release.poster_url || undefined,
    url: `https://unreeled.co.za/r/${release.slug}`,
  }).replace(/</g, "\\u003c");

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>${title} — ${escHtml(typeLabel)} | UNREELED</title>
<meta name="description" content="${desc}">
<meta property="og:title" content="${title} — ${escHtml(typeLabel)} Release">
<meta property="og:description" content="${desc}">
<meta property="og:type" content="website">
<meta property="og:url" content="https://unreeled.co.za/r/${slug}">
<meta property="og:site_name" content="UNREELED">
${poster ? `<meta property="og:image" content="${poster}">` : ""}
<meta name="twitter:card" content="summary_large_image">
<meta name="twitter:title" content="${title} — ${escHtml(typeLabel)} | UNREELED">
<meta name="twitter:description" content="${desc}">
${poster ? `<meta name="twitter:image" content="${poster}">` : ""}
<link rel="canonical" href="https://unreeled.co.za/r/${slug}">
<script type="application/ld+json">${ldJson}</script>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{background:#08090c;color:#e8e8ec;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh;padding:20px}
.card{max-width:520px;width:100%;background:#0f1014;border:1px solid #1e1f28;border-radius:16px;overflow:hidden}
.poster{width:100%;height:300px;object-fit:cover;display:block;background:#16171d}
.info{padding:22px}
.type{display:inline-block;padding:3px 10px;border-radius:4px;font-size:11px;font-weight:700;text-transform:uppercase;letter-spacing:.7px;background:rgba(255,107,53,0.15);color:#ff6b35;margin-bottom:10px}
h1{font-size:24px;font-weight:700;letter-spacing:-0.5px;margin-bottom:8px;line-height:1.2}
.date{font-size:13px;color:#8888a0;margin-bottom:12px}
.desc{font-size:14px;color:#b4b4c2;line-height:1.6;margin-bottom:16px}
.genres{font-size:12px;color:#8888a0;margin-bottom:16px}
.prov-wrap{margin-bottom:18px;padding:12px;background:#16171d;border:1px solid #1e1f28;border-radius:10px}
.prov-title{font-size:11px;font-weight:600;color:#8888a0;margin-bottom:8px;text-transform:uppercase;letter-spacing:.5px}
.provs{display:flex;flex-wrap:wrap;gap:6px}
.prov{font-size:12px;padding:4px 9px;background:#0f1014;border:1px solid #282935;border-radius:6px;color:#e8e8ec}
.prov small{color:#3ec98c;margin-right:3px}
.cta{display:inline-block;padding:12px 26px;background:#ff6b35;color:#fff;border-radius:8px;font-size:14px;font-weight:600;text-decoration:none}
.cta:hover{filter:brightness(1.1)}
.footer{text-align:center;padding:16px;font-size:12px;color:#8888a0;border-top:1px solid #1e1f28}
</style>
</head>
<body>
<div class="card">
${poster ? `<img class="poster" src="${poster}" alt="${title}">` : ""}
<div class="info">
<span class="type">${escHtml(typeLabel)}</span>
<h1>${title}</h1>
<div class="date">${release.is_upcoming ? "Releasing" : "Released"} ${dateStr}</div>
${syn ? `<p class="desc">${syn}</p>` : ""}
${genres ? `<div class="genres">${genres}</div>` : ""}
${providerHtml}
<a class="cta" href="${deepUrl}">Open on UNREELED →</a>
</div>
<div class="footer">Daily releases across movies, TV, books, games, anime &amp; music at <a href="https://unreeled.co.za" style="color:#ff6b35;text-decoration:none">unreeled.co.za</a></div>
</div>
</body>
</html>`;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const origin = request.headers.get("Origin") || "";

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders(origin) });
    }

    // ── Dynamic SEO release page: GET /r/:slug ──
    if (request.method === "GET" && url.pathname.startsWith("/r/")) {
      const rawSlug = decodeURIComponent(url.pathname.slice(3)).replace(/\.html$/, "");
      if (!rawSlug) return Response.redirect("https://unreeled.co.za/", 302);

      const row = await env.RELEASES_DB.prepare("SELECT * FROM releases WHERE slug = ? LIMIT 1")
        .bind(rawSlug)
        .first();

      if (!row) {
        return new Response("Release not found", {
          status: 404,
          headers: { "Content-Type": "text/plain; charset=utf-8" },
        });
      }

      return new Response(renderSeoPage(rowToRelease(row)), {
        status: 200,
        headers: {
          "Content-Type": "text/html; charset=utf-8",
          "Cache-Control": "public, max-age=3600, stale-while-revalidate=86400",
        },
      });
    }

    // ── Dynamic XML sitemap: GET /sitemap.xml ──
    if (request.method === "GET" && url.pathname === "/sitemap.xml") {
      const { results } = await env.RELEASES_DB.prepare(
        "SELECT slug, release_date FROM releases ORDER BY release_date DESC, popularity DESC LIMIT 5000"
      ).all();

      const lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">',
        '  <url><loc>https://unreeled.co.za/</loc><changefreq>daily</changefreq><priority>1.0</priority></url>',
      ];
      for (const r of results || []) {
        lines.push(
          `  <url><loc>https://unreeled.co.za/r/${escHtml(r.slug)}</loc><lastmod>${escHtml(r.release_date)}</lastmod><changefreq>weekly</changefreq></url>`
        );
      }
      lines.push("</urlset>");

      return new Response(lines.join("\n"), {
        status: 200,
        headers: {
          "Content-Type": "application/xml; charset=utf-8",
          "Cache-Control": "public, max-age=3600",
        },
      });
    }

    // ── GET /api/dates ──
    if (request.method === "GET" && url.pathname === "/api/dates") {
      const { results } = await env.RELEASES_DB.prepare(
        "SELECT release_date AS date, COUNT(*) AS total FROM releases WHERE is_upcoming = 0 GROUP BY release_date ORDER BY release_date DESC LIMIT 365"
      ).all();
      return jsonResponse({ dates: results || [] }, 200, origin, 300);
    }

    // ── GET /api/releases?date=YYYY-MM-DD ──
    if (request.method === "GET" && url.pathname === "/api/releases") {
      let dateStr = url.searchParams.get("date");
      if (!dateStr) {
        const latest = await env.RELEASES_DB.prepare(
          "SELECT MAX(release_date) AS d FROM releases WHERE is_upcoming = 0"
        ).first();
        dateStr = latest?.d || "";
      }
      if (!dateStr) return jsonResponse({ date: "", total_releases: 0, releases: [] }, 200, origin, 60);

      const { results } = await env.RELEASES_DB.prepare(
        "SELECT * FROM releases WHERE release_date = ? AND is_upcoming = 0 ORDER BY popularity DESC LIMIT 300"
      )
        .bind(dateStr)
        .all();

      const releases = (results || []).map(rowToRelease);
      return jsonResponse({ date: dateStr, total_releases: releases.length, releases }, 200, origin, 300);
    }

    // ── GET /api/upcoming ──
    if (request.method === "GET" && url.pathname === "/api/upcoming") {
      const today = new Date().toISOString().slice(0, 10);
      const { results } = await env.RELEASES_DB.prepare(
        "SELECT * FROM releases WHERE is_upcoming = 1 AND release_date >= ? ORDER BY release_date ASC, popularity DESC LIMIT 120"
      )
        .bind(today)
        .all();
      const releases = (results || []).map(rowToRelease);
      return jsonResponse({ total_releases: releases.length, releases }, 200, origin, 300);
    }

    // ── GET /api/release/:slug ──
    if (request.method === "GET" && url.pathname.startsWith("/api/release/")) {
      const slug = decodeURIComponent(url.pathname.slice("/api/release/".length));
      const row = await env.RELEASES_DB.prepare("SELECT * FROM releases WHERE slug = ? LIMIT 1")
        .bind(slug)
        .first();
      if (!row) return jsonResponse({ error: "Not found" }, 404, origin, 0);
      return jsonResponse({ release: rowToRelease(row) }, 200, origin, 600);
    }

    // ── GET /api/search?q=...&type=...&limit=40 ──
    if (request.method === "GET" && url.pathname === "/api/search") {
      const q = (url.searchParams.get("q") || "").trim().toLowerCase();
      if (q.length < 2) return jsonResponse({ query: q, total: 0, releases: [] }, 200, origin, 60);

      const mediaType = (url.searchParams.get("type") || "").trim().toLowerCase();
      const limit = Math.min(Math.max(parseInt(url.searchParams.get("limit") || "40", 10) || 40, 1), 100);
      const pattern = `%${q}%`;

      let stmt;
      if (mediaType && mediaType !== "all") {
        stmt = env.RELEASES_DB.prepare(
          "SELECT * FROM releases WHERE title_lower LIKE ? AND media_type = ? ORDER BY release_date DESC, popularity DESC LIMIT ?"
        ).bind(pattern, mediaType, limit);
      } else {
        stmt = env.RELEASES_DB.prepare(
          "SELECT * FROM releases WHERE title_lower LIKE ? ORDER BY release_date DESC, popularity DESC LIMIT ?"
        ).bind(pattern, limit);
      }

      const { results } = await stmt.all();
      const releases = (results || []).map(rowToRelease);
      return jsonResponse({ query: q, total: releases.length, releases }, 200, origin, 120);
    }

    // ── POST /api/ingest (authenticated bulk upsert) ──
    if (request.method === "POST" && url.pathname === "/api/ingest") {
      const expected = env.INGEST_TOKEN || "";
      const authHeader = request.headers.get("Authorization") || "";
      const token = authHeader.startsWith("Bearer ") ? authHeader.slice(7) : "";
      if (!expected || !token || !timingSafeEqualStr(token, expected)) {
        return jsonResponse({ error: "Unauthorized" }, 401, origin, 0);
      }

      let payload;
      try {
        payload = await request.json();
      } catch {
        return jsonResponse({ error: "Invalid JSON" }, 400, origin, 0);
      }

      const items = Array.isArray(payload?.releases) ? payload.releases : [];
      const isUpcoming = payload?.is_upcoming ? 1 : 0;
      const defaultDate = String(payload?.date || new Date().toISOString().slice(0, 10));

      const upsertSql = `
        INSERT INTO releases (
          slug, release_date, media_type, title, title_lower,
          synopsis, poster_url, genres, metadata, external_ids,
          source, popularity, is_upcoming, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(slug) DO UPDATE SET
          synopsis = CASE WHEN length(excluded.synopsis) > length(releases.synopsis) THEN excluded.synopsis ELSE releases.synopsis END,
          poster_url = CASE WHEN excluded.poster_url != '' THEN excluded.poster_url ELSE releases.poster_url END,
          genres = excluded.genres,
          metadata = excluded.metadata,
          popularity = MAX(releases.popularity, excluded.popularity),
          is_upcoming = excluded.is_upcoming,
          updated_at = CURRENT_TIMESTAMP
      `;

      const statements = [];
      for (const r of items) {
        const title = String(r?.title || "").trim();
        if (!title) continue;
        const dateStr = String(r.release_date || defaultDate).slice(0, 10);
        const mediaType = String(r.media_type || "movie");
        const slug = r.slug || makeSlug(title, dateStr, mediaType);
        if (!slug) continue;
        const pop = Number(r?.metadata?.popularity || 0) || 0;

        statements.push(
          env.RELEASES_DB.prepare(upsertSql).bind(
            slug,
            dateStr,
            mediaType,
            title,
            title.toLowerCase(),
            String(r.synopsis || "").slice(0, 1000),
            String(r.poster_url || ""),
            JSON.stringify(r.genres || []),
            JSON.stringify(r.metadata || {}),
            JSON.stringify(r.external_ids || {}),
            String(r.source || ""),
            pop,
            isUpcoming
          )
        );
      }

      // D1 batch limit safety: chunk by 100 statements
      let written = 0;
      for (let i = 0; i < statements.length; i += 100) {
        await env.RELEASES_DB.batch(statements.slice(i, i + 100));
        written += Math.min(100, statements.length - i);
      }

      return jsonResponse({ ok: true, upserted: written }, 200, origin, 0);
    }

    return jsonResponse({ error: "Not found" }, 404, origin, 0);
  },
};
