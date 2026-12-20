// Email-link sign-in for digest subscribers. No passwords:
//  1. POST /digest/login {email}       -> stores a one-time link token; the GitHub Action emails it.
//  2. The link opens unreeled.co.za/?signin=<token>; the page POSTs it to /digest/session,
//     which returns a 90-day session token (only its hash is stored). Email scanners that open
//     the link don't use it up: only the page's POST does.
//     Digest emails link to ?manage=<subscriber token>, which signs in the same way.
//  3. /digest/me, /digest/me/picks, /digest/me/unsubscribe, /digest/logout take {session}.

const LOGIN_VALID_MINUTES = 30;
const LOGIN_RESEND_MINUTES = 2; // same address again within this window: no second email
const DAILY_LOGIN_CAP = 300; // sign-in emails per 24 h, whole site (abuse brake)
const SESSION_DAYS = 90;
const MEDIA_TYPES = new Set(["movie", "tv", "book", "game", "anime", "music", "podcast", "boardgame", "disc", "news"]);
const MAX_GENRES = 40;

function json(data, status, cors) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store", ...cors },
  });
}

function randomToken() {
  const bytes = new Uint8Array(24);
  crypto.getRandomValues(bytes);
  return btoa(String.fromCharCode(...bytes)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

async function sha256(text) {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

// Honeypot: a hidden "website" field. Browser autofill can put the person's own email or
// name in it, so only a link counts as a bot (what simple spam bots put there).
export function looksLikeBot(value) {
  const v = typeof value === "string" ? value.trim() : "";
  return v !== "" && !v.includes("@") && /https?:\/\/|www\.|\.(com|net|org|ru|xyz|info|top)\b/i.test(v);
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
    ? [...new Set(body.genres.map((g) => String(g ?? "").replace(/[\u0000-\u001f\u007f]/g, "").slice(0, 40).trim()).filter(Boolean))].slice(0, MAX_GENRES)
    : [];
  return { media_types: mediaTypes, genres };
}

function safeParse(text) {
  try {
    const p = JSON.parse(text || "{}");
    return { media_types: Array.isArray(p.media_types) ? p.media_types : [], genres: Array.isArray(p.genres) ? p.genres : [] };
  } catch {
    return { media_types: [], genres: [] };
  }
}

function isAdminEmail(env, email) {
  return String(env.ADMIN_EMAILS || "").toLowerCase().split(/[\s,]+/).filter(Boolean).includes(email);
}

async function readBody(request, cors) {
  if (Number(request.headers.get("Content-Length") || 0) > 8192) return { error: json({ ok: false, error: "Too large" }, 413, cors) };
  try {
    return { body: await request.json() };
  } catch {
    return { error: json({ ok: false, error: "Invalid request" }, 400, cors) };
  }
}

async function sessionEmail(env, session) {
  if (typeof session !== "string" || session.length < 20 || session.length > 100) return null;
  const row = await env.ANALYTICS_DB
    .prepare("SELECT email FROM digest_sessions WHERE token_hash = ? AND expires_at > datetime('now')")
    .bind(await sha256(session))
    .first();
  return row?.email || null;
}

async function me(env, email) {
  const row = await env.ANALYTICS_DB
    .prepare("SELECT status, picks, pending_picks FROM digest_subscribers WHERE email = ?")
    .bind(email)
    .first();
  return {
    ok: true,
    email,
    is_admin: isAdminEmail(env, email),
    status: row?.status || "none", // none | pending | active | unsubscribed
    picks: row ? safeParse(row.status === "active" ? row.picks : row.pending_picks || row.picks) : { media_types: [], genres: [] },
  };
}

// POST /digest/login {email, website}
export async function handleLoginRequest(request, env, ctx, cors, dispatch) {
  const { body, error } = await readBody(request, cors);
  if (error) return error;
  if (looksLikeBot(body?.website)) return json({ ok: true }, 200, cors); // honeypot
  const email = cleanEmail(body?.email);
  if (!email) return json({ ok: false, error: "Please enter a valid email address." }, 400, cors);

  const db = env.ANALYTICS_DB;
  const recent = await db.prepare("SELECT COUNT(*) AS n FROM digest_logins WHERE requested_at > datetime('now', '-1 day')").first();
  if ((recent?.n || 0) >= DAILY_LOGIN_CAP) {
    return json({ ok: false, error: "Too many sign-in requests right now. Please try again later." }, 429, cors);
  }
  const justSent = await db
    .prepare("SELECT 1 AS hit FROM digest_logins WHERE email = ? AND used_at IS NULL AND requested_at > datetime('now', ?)")
    .bind(email, `-${LOGIN_RESEND_MINUTES} minutes`)
    .first();
  if (!justSent) {
    await db.prepare("INSERT INTO digest_logins (email, token) VALUES (?, ?)").bind(email, randomToken()).run();
    ctx.waitUntil(dispatch(env));
  }
  return json({ ok: true }, 200, cors);
}

// POST /digest/session {signin} or {manage}
export async function handleSession(request, env, cors) {
  const { body, error } = await readBody(request, cors);
  if (error) return error;
  const db = env.ANALYTICS_DB;
  let email = null;

  const signin = typeof body?.signin === "string" ? body.signin : "";
  const manage = typeof body?.manage === "string" ? body.manage : "";
  if (signin.length >= 20 && signin.length <= 100) {
    const row = await db
      .prepare("SELECT id, email FROM digest_logins WHERE token = ? AND used_at IS NULL AND requested_at > datetime('now', ?)")
      .bind(signin, `-${LOGIN_VALID_MINUTES} minutes`)
      .first();
    if (row) {
      await db.prepare("UPDATE digest_logins SET used_at = datetime('now') WHERE id = ?").bind(row.id).run();
      email = row.email;
      // The link proves the address: a sign-up still waiting for its confirmation click is confirmed now.
      await db
        .prepare(
          `UPDATE digest_subscribers SET status = 'active', picks = COALESCE(pending_picks, picks), pending_picks = NULL,
           confirm_token = NULL, confirm_mailed = 1, confirmed_at = datetime('now'), updated_at = datetime('now')
           WHERE email = ? AND status = 'pending'`
        )
        .bind(email)
        .run();
    }
  } else if (manage.length >= 20 && manage.length <= 100) {
    // "Manage my picks" link from a digest email (the subscriber's own long-lived token).
    const row = await db.prepare("SELECT email FROM digest_subscribers WHERE token = ?").bind(manage).first();
    if (row) email = row.email;
  }
  if (!email) {
    return json({ ok: false, error: "This sign-in link has expired or was already used. Please ask for a new one." }, 400, cors);
  }

  const session = randomToken() + randomToken();
  await db
    .prepare("INSERT INTO digest_sessions (token_hash, email, expires_at) VALUES (?, ?, datetime('now', ?))")
    .bind(await sha256(session), email, `+${SESSION_DAYS} days`)
    .run();
  return json({ ...(await me(env, email)), session }, 200, cors);
}

// POST /digest/me, /digest/me/picks, /digest/me/unsubscribe, /digest/logout  {session, ...}
export async function handleMe(request, env, cors, path) {
  const { body, error } = await readBody(request, cors);
  if (error) return error;
  const db = env.ANALYTICS_DB;

  if (path === "/digest/logout") {
    if (typeof body?.session === "string" && body.session.length <= 100) {
      await db.prepare("DELETE FROM digest_sessions WHERE token_hash = ?").bind(await sha256(body.session)).run();
    }
    return json({ ok: true }, 200, cors);
  }

  const email = await sessionEmail(env, body?.session);
  if (!email) return json({ ok: false, error: "signed_out" }, 401, cors);

  if (path === "/digest/me") return json(await me(env, email), 200, cors);

  if (path === "/digest/me/picks") {
    const picks = JSON.stringify(cleanPicks(body));
    const existing = await db.prepare("SELECT id, status FROM digest_subscribers WHERE email = ?").bind(email).first();
    // Signed in = address proven, so saving picks needs no confirmation email.
    // "activate" is set by the Start button; plain edits keep an unsubscribed address unsubscribed.
    const activate = body?.activate === true || existing?.status === "active" || existing?.status === "pending";
    if (!existing) {
      if (!activate) return json({ ok: false, error: "Not subscribed" }, 400, cors);
      await db
        .prepare(
          `INSERT INTO digest_subscribers (email, status, picks, token, confirm_mailed, confirmed_at)
           VALUES (?, 'active', ?, ?, 1, datetime('now'))`
        )
        .bind(email, picks, randomToken())
        .run();
    } else if (activate) {
      await db
        .prepare(
          `UPDATE digest_subscribers SET status = 'active', picks = ?, pending_picks = NULL, confirm_token = NULL, confirm_mailed = 1,
           confirmed_at = COALESCE(confirmed_at, datetime('now')), updated_at = datetime('now') WHERE id = ?`
        )
        .bind(picks, existing.id)
        .run();
    } else {
      await db
        .prepare("UPDATE digest_subscribers SET pending_picks = ?, updated_at = datetime('now') WHERE id = ?")
        .bind(picks, existing.id)
        .run();
    }
    return json(await me(env, email), 200, cors);
  }

  if (path === "/digest/me/unsubscribe") {
    await db
      .prepare(
        "UPDATE digest_subscribers SET status = 'unsubscribed', confirm_token = NULL, updated_at = datetime('now') WHERE email = ?"
      )
      .bind(email)
      .run();
    return json(await me(env, email), 200, cors);
  }

  return json({ ok: false, error: "Not found" }, 404, cors);
}

// Bearer-protected queue for the GitHub Action that sends sign-in emails.
export async function handleLoginQueue(request, env, path) {
  const db = env.ANALYTICS_DB;
  if (request.method === "GET" && path === "/digest/pending-logins") {
    const { results } = await db
      .prepare(
        `SELECT id, email, token FROM digest_logins WHERE mailed = 0 AND used_at IS NULL
         AND requested_at > datetime('now', ?) ORDER BY id LIMIT 200`
      )
      .bind(`-${LOGIN_VALID_MINUTES} minutes`)
      .all();
    return json({ pending: results }, 200, {});
  }
  if (request.method === "POST" && path === "/digest/logins-sent") {
    let body;
    try {
      body = await request.json();
    } catch {
      return json({ ok: false, error: "Invalid JSON" }, 400, {});
    }
    const ids = Array.isArray(body?.ids) ? body.ids.map(Number).filter(Number.isInteger).slice(0, 200) : [];
    if (ids.length) await db.batch(ids.map((id) => db.prepare("UPDATE digest_logins SET mailed = 1 WHERE id = ?").bind(id)));
    return json({ ok: true, marked: ids.length }, 200, {});
  }
  return json({ ok: false, error: "Not found" }, 404, {});
}

// Daily tidy-up (from the cron): old sign-in links and expired sessions.
export async function cleanupAccounts(env) {
  await env.ANALYTICS_DB.batch([
    env.ANALYTICS_DB.prepare("DELETE FROM digest_logins WHERE requested_at < datetime('now', '-2 days')"),
    env.ANALYTICS_DB.prepare("DELETE FROM digest_sessions WHERE expires_at < datetime('now')"),
  ]);
}
