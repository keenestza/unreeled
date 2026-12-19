// Cloudflare Access check (same approach as the MerchShake hub's access.mjs). Access puts a signed
// login token on every request it lets through (Cf-Access-Jwt-Assertion). The Worker verifies it
// itself, so the admin pages stay locked even if Access is switched off or misconfigured.

const b64url = (s) =>
  Uint8Array.from(atob(s.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((s.length + 3) % 4)), (c) => c.charCodeAt(0));
const b64json = (s) => JSON.parse(new TextDecoder().decode(b64url(s)));

let certs = null;
let certsAt = 0;
async function signingKeys(team) {
  if (!certs || Date.now() - certsAt > 3600_000) {
    const r = await fetch(`${team}/cdn-cgi/access/certs`);
    if (!r.ok) throw new Error(`Access certs: ${r.status}`);
    certs = (await r.json()).keys;
    certsAt = Date.now();
  }
  return certs;
}

// Returns the signed-in admin email, or null.
export async function accessEmail(request, env) {
  // Local testing only (wrangler dev): DEV_ADMIN from .dev.vars, and only on a localhost address.
  const host = new URL(request.url).hostname;
  if (env.DEV_ADMIN && (host === "localhost" || host === "127.0.0.1")) return env.DEV_ADMIN;

  const team = (env.ACCESS_TEAM_DOMAIN || "").replace(/\/+$/, "");
  if (!team || !env.ACCESS_AUD) return null; // Access not set up yet: admin stays locked
  const token = request.headers.get("cf-access-jwt-assertion");
  if (!token) return null;
  const [h, p, s] = token.split(".");
  if (!h || !p || !s) return null;
  let header, payload;
  try {
    header = b64json(h);
    payload = b64json(p);
  } catch {
    return null;
  }
  if (header.alg !== "RS256") return null;

  const jwk = (await signingKeys(team)).find((k) => k.kid === header.kid);
  if (!jwk) {
    certs = null;
    return null;
  }
  const key = await crypto.subtle.importKey("jwk", jwk, { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" }, false, ["verify"]);
  const ok = await crypto.subtle.verify("RSASSA-PKCS1-v1_5", key, b64url(s), new TextEncoder().encode(`${h}.${p}`));
  if (!ok) return null;

  const now = Date.now() / 1000;
  const aud = [].concat(payload.aud || []);
  if (!aud.includes(env.ACCESS_AUD) || payload.iss !== team || !(payload.exp > now)) return null;

  const email = String(payload.email || "").toLowerCase();
  const allowed = String(env.ADMIN_EMAILS || "").toLowerCase().split(/[\s,]+/).filter(Boolean);
  return allowed.includes(email) ? email : null;
}
