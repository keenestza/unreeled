import { handleAdmin as handleAdminSite } from "./admin.js";
import { cleanupAccounts, handleLoginQueue, looksLikeBot, handleLoginRequest, handleMe, handleSession } from "./account.js";

const ALLOWED_EVENTS = new Set([
  "digest_signup_submitted",
  "filter_used",
  "merchshake_click",
  "search_used",
  "section_reached",
  "signup_completed",
  "signup_started",
  "signup_submitted",
  "watchlist_attempt",
]);

const ALLOWED_PROPERTIES = new Set([
  "action",
  "authenticated",
  "filter",
  "has_query",
  "media_type",
  "method",
  "placement",
  "result_bucket",
  "section",
  "source",
  "value",
]);

// ─── Email digest ───────────────────────────────────────────────────────────
const SITE_URL = "https://unreeled.co.za";
const MEDIA_TYPES = new Set(["movie", "tv", "book", "game", "anime", "music", "podcast", "boardgame", "disc", "news"]);
const MAX_GENRES = 40;
const CONFIRM_RESEND_MINUTES = 10; // same address again within this window: no second email
const CONFIRM_VALID_DAYS = 7;
const DAILY_CONFIRM_CAP = 300; // confirmation emails per 24 h, whole site (abuse brake)
const CONFIRM_WORKFLOW = "digest-confirmations.yml";

function corsHeaders(origin) {
  return {
    "Access-Control-Allow-Origin": origin,
    "Access-Control-Allow-Methods": "POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Access-Control-Max-Age": "86400",
    Vary: "Origin",
  };
}

function allowedOrigin(origin) {
  if (origin === "https://unreeled.co.za" || origin === "https://www.unreeled.co.za") return true;
  return /^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/.test(origin);
}

function cleanString(value, maxLength = 80) {
  return String(value ?? "").replace(/[\u0000-\u001f\u007f]/g, "").slice(0, maxLength);
}

function cleanProperties(properties) {
  const clean = {};
  if (!properties || typeof properties !== "object" || Array.isArray(properties)) return clean;

  for (const [key, value] of Object.entries(properties)) {
    if (!ALLOWED_PROPERTIES.has(key)) continue;
    if (typeof value === "boolean") clean[key] = value;
    else if (typeof value === "string" || typeof value === "number") clean[key] = cleanString(value);
  }
  return clean;
}

function json(data, status = 200, extra = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store", ...extra },
  });
}

function randomToken() {
  const bytes = new Uint8Array(24);
  crypto.getRandomValues(bytes);
  return btoa(String.fromCharCode(...bytes)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function cleanEmail(value) {
  const email = String(value ?? "").trim().toLowerCase();
  if (email.length < 6 || email.length > 254) return null;
  if (!/^[^\s@<>()",;:]+@[^\s@<>()",;:]+\.[a-z]{2,}$/.test(email)) return null;
  return email;
}

function cleanPicks(body) {
  const mediaTypes = Array.isArray(body?.media_types)
    ? [...new Set(body.media_types.map((t) => String(t)).filter((t) => MEDIA_TYPES.has(t)))]
    : [];
  const genres = Array.isArray(body?.genres)
    ? [...new Set(body.genres.map((g) => cleanString(g, 40).trim()).filter(Boolean))].slice(0, MAX_GENRES)
    : [];
  return { media_types: mediaTypes, genres };
}

function maskEmail(email) {
  const [user, domain] = String(email).split("@");
  if (!domain) return "your address";
  return (user.length <= 2 ? user[0] + "*" : user.slice(0, 2) + "***") + "@" + domain;
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
}

function page(title, bodyHtml, status = 200) {
  const html = `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>${escapeHtml(title)} · Unreeled</title>
<style>body{margin:0;background:#08090c;color:#e8e8ec;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;display:flex;min-height:100vh;align-items:center;justify-content:center;padding:20px;box-sizing:border-box}
.card{max-width:440px;width:100%;background:#0f1014;border:1px solid #1e1f28;border-radius:14px;padding:28px;text-align:center}
.logo{display:inline-flex;align-items:center;gap:10px;text-decoration:none;margin-bottom:18px}.logo i{background:#ff6b35;border-radius:8px;width:34px;height:34px;display:flex;align-items:center;justify-content:center;font-style:normal;font-weight:800;color:#fff;font-size:19px}
.logo span{font-family:Georgia,serif;font-size:24px;font-weight:700;color:#fff}h1{font-size:20px;margin:0 0 10px}p{color:#a0a0ae;font-size:14px;line-height:1.6;margin:0 0 16px}
.btn{display:inline-block;background:#ff6b35;color:#fff;border:0;border-radius:8px;padding:11px 26px;font-size:14px;font-weight:600;text-decoration:none;cursor:pointer}.muted{font-size:12px;color:#8888a0}</style></head>
<body><div class="card"><a class="logo" href="${SITE_URL}"><i>U</i><span>unreeled</span></a>${bodyHtml}</div></body></html>`;
  return new Response(html, {
    status,
    headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store", "X-Robots-Tag": "noindex" },
  });
}

async function bearerOk(request, env) {
  // trim(): the secret may have been stored with a trailing newline (piped or pasted).
  const expected = (env.DIGEST_TOKEN || "").trim();
  const header = request.headers.get("Authorization") || "";
  const given = header.startsWith("Bearer ") ? header.slice(7).trim() : "";
  if (!expected || given.length !== expected.length) return false;
  const enc = new TextEncoder();
  return crypto.subtle.timingSafeEqual(enc.encode(given), enc.encode(expected));
}

async function dispatchConfirmations(env) {
  if (!env.GITHUB_PAT) {
    console.error(JSON.stringify({ event: "digest_confirm_dispatch", ok: false, error: "GITHUB_PAT secret not set" }));
    return;
  }
  const resp = await fetch(
    `https://api.github.com/repos/keenestza/unreeled/actions/workflows/${CONFIRM_WORKFLOW}/dispatches`,
    {
      method: "POST",
      headers: {
        Authorization: `Bearer ${env.GITHUB_PAT}`,
        Accept: "application/vnd.github+json",
        "User-Agent": "unreeled-digest-worker",
        "X-GitHub-Api-Version": "2022-11-28",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ ref: "main" }),
    }
  );
  if (!resp.ok) {
    console.error(
      JSON.stringify({ event: "digest_confirm_dispatch", ok: false, status: resp.status, body: (await resp.text()).slice(0, 300) })
    );
  }
}

async function handleSubscribe(request, env, ctx, origin) {
  const cors = corsHeaders(origin);
  if (Number(request.headers.get("Content-Length") || 0) > 8192) return json({ ok: false, error: "Too large" }, 413, cors);

  let body;
  try {
    body = await request.json();
  } catch {
    return json({ ok: false, error: "Invalid request" }, 400, cors);
  }

  // Honeypot field: people never see it, simple bots fill it in. Pretend it worked.
  if (looksLikeBot(body?.website)) return json({ ok: true }, 200, cors);

  const email = cleanEmail(body?.email);
  if (!email) return json({ ok: false, error: "Please enter a valid email address." }, 400, cors);
  const picks = cleanPicks(body);
  if (!picks.media_types.length && !picks.genres.length) {
    return json({ ok: false, error: "Pick at least one category or genre." }, 400, cors);
  }

  const db = env.ANALYTICS_DB;
  const recent = await db
    .prepare("SELECT COUNT(*) AS n FROM digest_subscribers WHERE confirm_requested_at > datetime('now', '-1 day')")
    .first();
  if ((recent?.n || 0) >= DAILY_CONFIRM_CAP) {
    return json({ ok: false, error: "Too many sign-ups right now. Please try again tomorrow." }, 429, cors);
  }

  const picksJson = JSON.stringify(picks);
  const existing = await db
    .prepare("SELECT id, confirm_token, confirm_requested_at FROM digest_subscribers WHERE email = ?")
    .bind(email)
    .first();

  let needsMail = true;
  if (!existing) {
    await db
      .prepare(
        `INSERT INTO digest_subscribers (email, status, picks, pending_picks, token, confirm_token, confirm_requested_at, confirm_mailed)
         VALUES (?, 'pending', '{}', ?, ?, ?, datetime('now'), 0)`
      )
      .bind(email, picksJson, randomToken(), randomToken())
      .run();
  } else {
    const recentRequest = await db
      .prepare(
        `SELECT 1 AS hit FROM digest_subscribers WHERE id = ? AND confirm_token IS NOT NULL
         AND confirm_requested_at > datetime('now', ?)`
      )
      .bind(existing.id, `-${CONFIRM_RESEND_MINUTES} minutes`)
      .first();
    if (recentRequest) {
      // A confirmation email went out moments ago: keep its link, just update what it will confirm.
      await db
        .prepare("UPDATE digest_subscribers SET pending_picks = ?, updated_at = datetime('now') WHERE id = ?")
        .bind(picksJson, existing.id)
        .run();
      needsMail = false;
    } else {
      await db
        .prepare(
          `UPDATE digest_subscribers SET pending_picks = ?, confirm_token = ?, confirm_requested_at = datetime('now'),
           confirm_mailed = 0, updated_at = datetime('now') WHERE id = ?`
        )
        .bind(picksJson, randomToken(), existing.id)
        .run();
    }
  }

  if (needsMail) ctx.waitUntil(dispatchConfirmations(env));
  // Same answer whether or not the address was already on the list.
  return json({ ok: true }, 200, cors);
}

async function handleConfirm(url, env) {
  const t = url.searchParams.get("t") || "";
  if (t.length < 20) return page("Link not valid", "<h1>That link isn't valid</h1><p>Please sign up again on the site.</p>", 400);
  const db = env.ANALYTICS_DB;
  const row = await db
    .prepare(
      `SELECT id, email, pending_picks FROM digest_subscribers WHERE confirm_token = ?
       AND confirm_requested_at > datetime('now', ?)`
    )
    .bind(t, `-${CONFIRM_VALID_DAYS} days`)
    .first();
  if (!row) {
    return page(
      "Link expired",
      `<h1>This link has expired or was already used</h1><p>If you already confirmed, you're all set. Otherwise sign up again on the site.</p><a class="btn" href="${SITE_URL}/?tab=streams">Go to Unreeled</a>`,
      410
    );
  }
  await db
    .prepare(
      `UPDATE digest_subscribers SET status = 'active', picks = COALESCE(pending_picks, picks), pending_picks = NULL,
       confirm_token = NULL, confirm_mailed = 1, confirmed_at = datetime('now'), updated_at = datetime('now') WHERE id = ?`
    )
    .bind(row.id)
    .run();
  return page(
    "You're subscribed",
    `<h1>You're in! 🎬</h1><p>The Unreeled daily digest will go to <b>${escapeHtml(maskEmail(row.email))}</b>, starting with the next daily update. Every email has an unsubscribe link.</p><a class="btn" href="${SITE_URL}">Browse today's releases</a>`
  );
}

async function handleUnsubscribe(request, url, env) {
  const t = url.searchParams.get("t") || "";
  const db = env.ANALYTICS_DB;
  const row = t.length >= 20
    ? await db.prepare("SELECT id, email, status FROM digest_subscribers WHERE token = ?").bind(t).first()
    : null;
  if (!row) return page("Link not valid", "<h1>That unsubscribe link isn't valid</h1><p>Nothing was changed.</p>", 400);

  // GET only shows a button: email scanners open links, and that must not unsubscribe anyone.
  // POST comes from the button or from the mail app's one-click unsubscribe (RFC 8058).
  if (request.method === "POST") {
    await db
      .prepare(
        "UPDATE digest_subscribers SET status = 'unsubscribed', confirm_token = NULL, pending_picks = NULL, updated_at = datetime('now') WHERE id = ?"
      )
      .bind(row.id)
      .run();
    return page(
      "Unsubscribed",
      `<h1>You're unsubscribed</h1><p>No more Unreeled emails will go to <b>${escapeHtml(maskEmail(row.email))}</b>. Changed your mind? You can sign up again any time.</p><a class="btn" href="${SITE_URL}">Back to Unreeled</a>`
    );
  }
  if (row.status === "unsubscribed") {
    return page("Unsubscribed", `<h1>Already unsubscribed</h1><p><b>${escapeHtml(maskEmail(row.email))}</b> doesn't get Unreeled emails.</p><a class="btn" href="${SITE_URL}">Back to Unreeled</a>`);
  }
  return page(
    "Unsubscribe",
    `<h1>Unsubscribe from Unreeled?</h1><p>Stop the daily digest and Friday recap to <b>${escapeHtml(maskEmail(row.email))}</b>.</p>
<form method="POST" action="/digest/unsubscribe?t=${encodeURIComponent(t)}"><button class="btn" type="submit">Unsubscribe</button></form>
<p class="muted" style="margin-top:16px">Want different categories instead? <a href="${SITE_URL}/?manage=${encodeURIComponent(t)}" style="color:#ff6b35">Change your picks</a>.</p>`
  );
}

async function handleAdmin(request, url, env) {
  if (!(await bearerOk(request, env))) return json({ ok: false, error: "Unauthorized" }, 401);
  const db = env.ANALYTICS_DB;
  const path = url.pathname;

  if (request.method === "GET" && path === "/digest/subscribers") {
    const { results } = await db
      .prepare("SELECT email, picks, token FROM digest_subscribers WHERE status = 'active' ORDER BY id")
      .all();
    return json({
      subscribers: results.map((r) => ({ email: r.email, token: r.token, picks: safeParse(r.picks) })),
    });
  }

  if (request.method === "GET" && path === "/digest/pending-confirmations") {
    const { results } = await db
      .prepare(
        `SELECT id, email, confirm_token, pending_picks FROM digest_subscribers
         WHERE confirm_mailed = 0 AND confirm_token IS NOT NULL AND confirm_requested_at > datetime('now', ?) ORDER BY id LIMIT 200`
      )
      .bind(`-${CONFIRM_VALID_DAYS} days`)
      .all();
    return json({
      pending: results.map((r) => ({ id: r.id, email: r.email, confirm_token: r.confirm_token, picks: safeParse(r.pending_picks) })),
    });
  }

  if (request.method === "POST" && path === "/digest/confirmations-sent") {
    let body;
    try {
      body = await request.json();
    } catch {
      return json({ ok: false, error: "Invalid JSON" }, 400);
    }
    const ids = Array.isArray(body?.ids) ? body.ids.map(Number).filter(Number.isInteger).slice(0, 200) : [];
    if (ids.length) {
      await db.batch(ids.map((id) => db.prepare("UPDATE digest_subscribers SET confirm_mailed = 1 WHERE id = ?").bind(id)));
    }
    return json({ ok: true, marked: ids.length });
  }

  return json({ ok: false, error: "Not found" }, 404);
}

async function handleFeedback(request, env, origin) {
  const cors = corsHeaders(origin);
  if (Number(request.headers.get("Content-Length") || 0) > 8192) return json({ ok: false, error: "Too large" }, 413, cors);
  let body;
  try {
    body = await request.json();
  } catch {
    return json({ ok: false, error: "Invalid request" }, 400, cors);
  }
  if (looksLikeBot(body?.website)) return json({ ok: true }, 200, cors); // honeypot

  const type = ["bug", "feature", "general"].includes(body?.feedback_type) ? body.feedback_type : "general";
  const subject = cleanString(body?.subject, 200).trim();
  const text = String(body?.body ?? "").replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, "").slice(0, 4000).trim();
  const email = body?.email ? cleanEmail(body.email) : null;
  if (subject.length < 3) return json({ ok: false, error: "Subject must be at least 3 characters." }, 400, cors);
  if (text.length < 10) return json({ ok: false, error: "Description must be at least 10 characters." }, 400, cors);

  const db = env.ANALYTICS_DB;
  const recent = await db.prepare("SELECT COUNT(*) AS n FROM site_feedback WHERE created_at > datetime('now', '-1 day')").first();
  if ((recent?.n || 0) >= 200) return json({ ok: false, error: "Too much feedback today. Please try again tomorrow." }, 429, cors);

  await db
    .prepare("INSERT INTO site_feedback (feedback_type, subject, body, email) VALUES (?, ?, ?, ?)")
    .bind(type, subject, text, email)
    .run();
  return json({ ok: true }, 200, cors);
}

function safeParse(text) {
  try {
    return JSON.parse(text || "{}");
  } catch {
    return {};
  }
}

async function handleEvent(request, env, origin) {
  if (Number(request.headers.get("Content-Length") || 0) > 4096) {
    return new Response("Payload too large", { status: 413, headers: corsHeaders(origin) });
  }

  let body;
  try {
    body = await request.json();
  } catch {
    return new Response("Invalid JSON", { status: 400, headers: corsHeaders(origin) });
  }

  const eventName = cleanString(body?.event, 40);
  if (!ALLOWED_EVENTS.has(eventName)) {
    return new Response("Invalid event", { status: 400, headers: corsHeaders(origin) });
  }

  const pagePath = cleanString(body?.page || "/", 120);
  const device = ["mobile", "tablet", "desktop"].includes(body?.device) ? body.device : "unknown";
  const properties = JSON.stringify(cleanProperties(body?.properties));

  await env.ANALYTICS_DB.prepare(
    "INSERT INTO analytics_events (event_name, page, device, properties) VALUES (?, ?, ?, ?)"
  ).bind(eventName, pagePath, device, properties).run();

  return new Response(null, { status: 204, headers: corsHeaders(origin) });
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const path = url.pathname;

    // Private admin site: its own hostname, behind Cloudflare Access (checked again in admin.js).
    if (env.ADMIN_HOST && url.hostname === env.ADMIN_HOST) return handleAdminSite(request, env, url);
    if (env.DEV_ADMIN && path.startsWith("/admin")) return handleAdminSite(request, env, url); // wrangler dev only

    // Links opened from emails: no Origin header, plain pages.
    if (path === "/digest/confirm" && request.method === "GET") return handleConfirm(url, env);
    if (path === "/digest/unsubscribe" && (request.method === "GET" || request.method === "POST")) {
      return handleUnsubscribe(request, url, env);
    }
    // Used by the GitHub Actions (bearer token).
    if (path === "/digest/subscribers" || path === "/digest/pending-confirmations" || path === "/digest/confirmations-sent") {
      return handleAdmin(request, url, env);
    }
    if (path === "/digest/pending-logins" || path === "/digest/logins-sent") {
      if (!(await bearerOk(request, env))) return json({ ok: false, error: "Unauthorized" }, 401);
      return handleLoginQueue(request, env, path);
    }

    // Everything else is called from the website itself.
    const origin = request.headers.get("Origin") || "";
    if (!allowedOrigin(origin)) return new Response("Forbidden", { status: 403 });

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders(origin) });
    }
    if (request.method === "POST" && path === "/event") return handleEvent(request, env, origin);
    if (request.method === "POST" && path === "/digest/subscribe") return handleSubscribe(request, env, ctx, origin);
    if (request.method === "POST" && path === "/feedback") return handleFeedback(request, env, origin);
    if (request.method === "POST" && path === "/digest/login") {
      return handleLoginRequest(request, env, ctx, corsHeaders(origin), dispatchConfirmations);
    }
    if (request.method === "POST" && path === "/digest/session") return handleSession(request, env, corsHeaders(origin));
    if (request.method === "POST" && (path === "/digest/me" || path.startsWith("/digest/me/") || path === "/digest/logout")) {
      return handleMe(request, env, corsHeaders(origin), path);
    }

    return new Response("Not found", { status: 404, headers: corsHeaders(origin) });
  },

  async scheduled(controller, env, ctx) {
    ctx.waitUntil(cleanupAccounts(env).catch((e) => console.error(JSON.stringify({ event: "account_cleanup", ok: false, error: String(e) }))));
    if (!env.GITHUB_PAT) {
      console.error(JSON.stringify({ event: "daily_ingest_dispatch", ok: false, error: "GITHUB_PAT secret not set" }));
      return;
    }

    const resp = await fetch(
      "https://api.github.com/repos/keenestza/unreeled/actions/workflows/daily-ingest.yml/dispatches",
      {
        method: "POST",
        headers: {
          Authorization: `Bearer ${env.GITHUB_PAT}`,
          Accept: "application/vnd.github+json",
          "User-Agent": "unreeled-cron-worker",
          "X-GitHub-Api-Version": "2022-11-28",
          "Content-Type": "application/json",
        },
        body: JSON.stringify({ ref: "main" }),
      }
    );

    if (!resp.ok) {
      const text = await resp.text();
      console.error(
        JSON.stringify({
          event: "daily_ingest_dispatch",
          ok: false,
          status: resp.status,
          body: text.slice(0, 300),
          cron: controller.cron,
        })
      );
      throw new Error(`GitHub dispatch failed: HTTP ${resp.status}`);
    }

    console.log(
      JSON.stringify({
        event: "daily_ingest_dispatch",
        ok: true,
        status: resp.status,
        cron: controller.cron,
      })
    );
  },
};
