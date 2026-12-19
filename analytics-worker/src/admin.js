// Unreeled admin: a private page on the admin hostname (Cloudflare Access + accessEmail check).
// Tabs: Analytics (digest + site usage), Subscribers (privacy requests), Feedback inbox.
// Every request is one page view's worth of small D1 queries; nothing polls.

import { accessEmail } from "./access.js";

const SITE_URL = "https://unreeled.co.za";
const FEEDBACK_STATUSES = ["open", "in_progress", "resolved", "closed"];

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" },
  });
}

function safeParse(text) {
  try {
    return JSON.parse(text || "{}");
  } catch {
    return {};
  }
}

async function rows(db, sql, ...binds) {
  const { results } = await db.prepare(sql).bind(...binds).all();
  return results;
}

async function overview(env, days) {
  const db = env.ANALYTICS_DB;
  const since = `-${days} days`;
  const [status, signups, confirms, feedbackOpen, perDay, byEvent, clicks, sections, filters, devices] = await Promise.all([
    rows(db, "SELECT status, COUNT(*) AS n FROM digest_subscribers GROUP BY status"),
    rows(db, "SELECT date(created_at) AS day, COUNT(*) AS n FROM digest_subscribers WHERE created_at > datetime('now', ?) GROUP BY day", since),
    rows(db, "SELECT date(confirmed_at) AS day, COUNT(*) AS n FROM digest_subscribers WHERE confirmed_at > datetime('now', ?) GROUP BY day", since),
    rows(db, "SELECT COUNT(*) AS n FROM site_feedback WHERE status = 'open'"),
    rows(db, "SELECT date(created_at) AS day, COUNT(*) AS n FROM analytics_events WHERE created_at > datetime('now', ?) GROUP BY day", since),
    rows(db, "SELECT event_name AS k, COUNT(*) AS n FROM analytics_events WHERE created_at > datetime('now', ?) GROUP BY k ORDER BY n DESC", since),
    rows(db, "SELECT json_extract(properties, '$.placement') AS k, COUNT(*) AS n FROM analytics_events WHERE event_name = 'merchshake_click' AND created_at > datetime('now', ?) GROUP BY k ORDER BY n DESC LIMIT 12", since),
    rows(db, "SELECT json_extract(properties, '$.section') AS k, COUNT(*) AS n FROM analytics_events WHERE event_name = 'section_reached' AND created_at > datetime('now', ?) GROUP BY k ORDER BY n DESC LIMIT 12", since),
    rows(db, "SELECT json_extract(properties, '$.filter') AS k, COUNT(*) AS n FROM analytics_events WHERE event_name = 'filter_used' AND created_at > datetime('now', ?) GROUP BY k ORDER BY n DESC LIMIT 12", since),
    rows(db, "SELECT device AS k, COUNT(*) AS n FROM analytics_events WHERE created_at > datetime('now', ?) GROUP BY k ORDER BY n DESC", since),
  ]);

  // Today's release mix straight from the published site data (cached 10 min at the edge).
  let media = [];
  let releasesDate = null;
  try {
    const r = await fetch(`${SITE_URL}/data/latest.json`, { cf: { cacheTtl: 600, cacheEverything: true } });
    if (r.ok) {
      const data = await r.json();
      releasesDate = data.date || null;
      const counts = {};
      for (const rel of data.releases || []) counts[rel.media_type || "other"] = (counts[rel.media_type || "other"] || 0) + 1;
      media = Object.entries(counts).map(([k, n]) => ({ k, n })).sort((a, b) => b.n - a.n);
    }
  } catch {
    /* site data unavailable: leave the panel empty */
  }

  // Last daily update runs (they send the digest), so a missed day shows up here.
  let runs = [];
  try {
    const r = await fetch("https://api.github.com/repos/keenestza/unreeled/actions/workflows/daily-ingest.yml/runs?per_page=7", {
      headers: {
        Accept: "application/vnd.github+json",
        "User-Agent": "unreeled-admin",
        ...(env.GITHUB_PAT ? { Authorization: `Bearer ${env.GITHUB_PAT}` } : {}),
      },
    });
    if (r.ok) {
      runs = ((await r.json()).workflow_runs || []).map((w) => ({
        at: w.created_at,
        status: w.status,
        conclusion: w.conclusion,
        event: w.event,
        url: w.html_url,
      }));
    }
  } catch {
    /* GitHub unavailable: panel says so */
  }

  return {
    days,
    runs,
    subscribers: Object.fromEntries(status.map((r) => [r.status, r.n])),
    feedback_open: feedbackOpen[0]?.n || 0,
    signups,
    confirms,
    events_per_day: perDay,
    events_by_name: byEvent,
    merchshake_clicks: clicks,
    sections,
    filters,
    devices,
    media,
    releases_date: releasesDate,
  };
}

async function handleApi(request, env, url) {
  const db = env.ANALYTICS_DB;
  const path = url.pathname;

  if (request.method === "POST") {
    // Same-origin only: blocks other sites from making the admin's browser change anything.
    if (request.headers.get("Origin") !== url.origin) return json({ ok: false, error: "Bad origin" }, 403);
    let body;
    try {
      body = await request.json();
    } catch {
      return json({ ok: false, error: "Invalid JSON" }, 400);
    }

    let m = path.match(/^\/admin\/api\/subscribers\/(\d+)$/);
    if (m) {
      const id = Number(m[1]);
      if (body.action === "unsubscribe") {
        await db
          .prepare("UPDATE digest_subscribers SET status = 'unsubscribed', confirm_token = NULL, pending_picks = NULL, updated_at = datetime('now') WHERE id = ?")
          .bind(id)
          .run();
        return json({ ok: true });
      }
      if (body.action === "delete") {
        await db.prepare("DELETE FROM digest_subscribers WHERE id = ?").bind(id).run();
        return json({ ok: true });
      }
      return json({ ok: false, error: "Unknown action" }, 400);
    }

    m = path.match(/^\/admin\/api\/feedback\/(\d+)$/);
    if (m) {
      const id = Number(m[1]);
      if (body.action === "delete") {
        await db.prepare("DELETE FROM site_feedback WHERE id = ?").bind(id).run();
        return json({ ok: true });
      }
      if (FEEDBACK_STATUSES.includes(body.status)) {
        await db.prepare("UPDATE site_feedback SET status = ? WHERE id = ?").bind(body.status, id).run();
        return json({ ok: true });
      }
      return json({ ok: false, error: "Unknown action" }, 400);
    }
    return json({ ok: false, error: "Not found" }, 404);
  }

  if (request.method !== "GET") return json({ ok: false, error: "Method not allowed" }, 405);

  if (path === "/admin/api/overview") {
    const d = Number(url.searchParams.get("days"));
    return json(await overview(env, [7, 30, 90].includes(d) ? d : 30));
  }
  if (path === "/admin/api/subscribers") {
    const list = await rows(
      db,
      "SELECT id, email, status, picks, pending_picks, created_at, confirmed_at, updated_at FROM digest_subscribers ORDER BY id DESC LIMIT 5000"
    );
    return json({ subscribers: list.map((r) => ({ ...r, picks: safeParse(r.picks), pending_picks: r.pending_picks ? safeParse(r.pending_picks) : null })) });
  }
  if (path === "/admin/api/feedback") {
    return json({ feedback: await rows(db, "SELECT id, feedback_type, subject, body, email, status, created_at FROM site_feedback ORDER BY id DESC LIMIT 300") });
  }
  return json({ ok: false, error: "Not found" }, 404);
}

export async function handleAdmin(request, env, url) {
  const email = await accessEmail(request, env);
  if (!email) {
    return new Response("Not authorised. Sign in through Cloudflare Access with the admin email.", {
      status: 403,
      headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" },
    });
  }
  if (url.pathname.startsWith("/admin/api/")) return handleApi(request, env, url);
  if (url.pathname === "/" || url.pathname === "/admin" || url.pathname === "/admin/") {
    return new Response(adminPage(email), {
      headers: {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store",
        "X-Robots-Tag": "noindex",
        "X-Frame-Options": "DENY",
        "Content-Security-Policy": "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'",
      },
    });
  }
  return new Response("Not found", { status: 404 });
}

function adminPage(email) {
  const who = email.replace(/[&<>"']/g, "");
  return `<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex"><title>Unreeled admin</title>
<style>
:root{--bg:#08090c;--card:#0f1014;--el:#16171d;--brd:#1e1f28;--text:#e8e8ec;--ts:#a0a0ae;--td:#8888a0;--accent:#ff6b35;--ok:#22c55e;--warn:#eab308}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 -apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif}
header{display:flex;align-items:center;gap:14px;flex-wrap:wrap;padding:12px 20px;border-bottom:1px solid var(--brd);position:sticky;top:0;background:var(--bg);z-index:5}
.logo{display:flex;align-items:center;gap:8px;color:#fff;text-decoration:none;font-family:Georgia,serif;font-weight:700;font-size:19px}.logo i{background:var(--accent);border-radius:7px;width:28px;height:28px;display:flex;align-items:center;justify-content:center;font-style:normal;font-family:inherit;font-size:15px}
.tabs{display:flex;gap:4px}.tab{background:none;border:1px solid transparent;color:var(--ts);padding:6px 12px;border-radius:8px;cursor:pointer;font:inherit;font-weight:600}.tab.on{background:var(--el);border-color:var(--brd);color:var(--text)}
.sp{flex:1}.who{font-size:12px;color:var(--td)}a{color:var(--accent)}
main{max-width:1100px;margin:0 auto;padding:20px}
h2{font-size:15px;margin:26px 0 10px}.sub{color:var(--td);font-size:12px;margin:-6px 0 10px}
.tiles{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:10px}
.tile{background:var(--card);border:1px solid var(--brd);border-radius:12px;padding:14px}.tile b{display:block;font-size:26px;line-height:1.1}.tile span{font-size:12px;color:var(--ts)}
.card{background:var(--card);border:1px solid var(--brd);border-radius:12px;padding:16px}
.grid2{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:12px}
.cols{display:flex;align-items:flex-end;gap:2px;height:120px;border-bottom:1px solid var(--brd)}
.col{flex:1;display:flex;align-items:flex-end;height:100%;position:relative;cursor:default}
.col i{display:block;width:100%;background:var(--accent);border-radius:4px 4px 0 0;min-height:0}
.col:hover i{filter:brightness(1.25)}.col.zero i{height:1px!important;background:var(--brd);border-radius:0}
.axis{display:flex;justify-content:space-between;font-size:11px;color:var(--td);margin-top:6px}
.tip{position:fixed;pointer-events:none;background:#1c1d25;border:1px solid #2c2d38;border-radius:6px;padding:4px 8px;font-size:12px;display:none;z-index:20;white-space:nowrap}
.hb{display:grid;grid-template-columns:minmax(90px,38%) 1fr auto;align-items:center;gap:8px;margin:5px 0;font-size:12.5px}
.hb .l{color:var(--ts);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.hb .t{background:var(--el);border-radius:4px;height:10px;overflow:hidden}.hb .t i{display:block;height:100%;background:var(--accent);border-radius:4px}.hb .v{font-variant-numeric:tabular-nums;color:var(--text)}
.empty{color:var(--td);font-size:12.5px}
.seg{display:inline-flex;border:1px solid var(--brd);border-radius:8px;overflow:hidden}.seg button{background:none;border:0;color:var(--ts);padding:5px 12px;cursor:pointer;font:inherit;font-size:12px}.seg button.on{background:var(--el);color:var(--text);font-weight:600}
table{width:100%;border-collapse:collapse;font-size:12.5px}th,td{text-align:left;padding:8px 6px;border-bottom:1px solid var(--brd);vertical-align:top}th{color:var(--td);font-weight:600;font-size:11.5px}
.pill{display:inline-block;padding:1px 8px;border-radius:99px;font-size:11px;font-weight:600;background:var(--el);border:1px solid var(--brd)}
.pill.active{color:var(--ok)}.pill.pending{color:var(--warn)}.pill.unsubscribed{color:var(--td)}.pill.open{color:var(--accent)}
.btn{background:var(--el);border:1px solid var(--brd);color:var(--text);border-radius:6px;padding:4px 10px;font:inherit;font-size:12px;cursor:pointer}.btn:hover{border-color:var(--accent)}.btn.danger{color:#f87171}
input[type=search],select{background:var(--el);border:1px solid var(--brd);color:var(--text);border-radius:8px;padding:7px 10px;font:inherit}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
.fb{background:var(--card);border:1px solid var(--brd);border-radius:12px;padding:14px;margin-bottom:10px}.fb h3{margin:0 0 4px;font-size:14px}.fb p{margin:6px 0;color:var(--ts);white-space:pre-wrap;word-break:break-word}.meta{font-size:11.5px;color:var(--td)}
@media(max-width:600px){main{padding:14px}.hide-sm{display:none}}
</style></head><body>
<header><a class="logo" href="${SITE_URL}/?admin=1"><i>U</i>unreeled</a><span class="pill">Admin</span>
<nav class="tabs"><button class="tab on" data-t="analytics">Analytics</button><button class="tab" data-t="subscribers">Subscribers</button><button class="tab" data-t="feedback">Feedback</button></nav>
<span class="sp"></span><span class="who">${who}</span><a href="${SITE_URL}/?admin=1" style="font-size:12px">Back to site ↗</a></header>
<main id="main"><p class="empty">Loading…</p></main><div class="tip" id="tip"></div>
<script>
const MC={movie:'🎬 Film',tv:'📺 TV',book:'📖 Book',game:'🎮 Game',anime:'🎌 Anime',music:'🎵 Music',podcast:'🎙 Podcast',boardgame:'🎲 Board Game',disc:'💿 Physical',news:'📰 News'};
const EV={section_reached:'Section reached',search_used:'Search used',filter_used:'Filter used',merchshake_click:'MerchShake click',signup_started:'Digest form opened',digest_signup_submitted:'Digest form sent',signup_submitted:'Old sign-up sent',signup_completed:'Old sign-up done',watchlist_attempt:'Old watchlist tap'};
let tab='analytics',days=30,subs=null,fb=null,q='';
const main=document.getElementById('main'),tip=document.getElementById('tip');
const esc=s=>String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt=n=>Number(n||0).toLocaleString('en-ZA');
async function api(path,body){const r=await fetch(path,body?{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}:{});if(!r.ok)throw new Error((await r.text()).slice(0,200)||r.status);return r.json()}
document.querySelectorAll('.tab').forEach(b=>b.onclick=()=>{tab=b.dataset.t;document.querySelectorAll('.tab').forEach(x=>x.classList.toggle('on',x===b));render()});
document.addEventListener('mousemove',e=>{const t=e.target.closest('[data-tip]');if(!t){tip.style.display='none';return}tip.textContent=t.dataset.tip;tip.style.display='block';tip.style.left=Math.min(e.clientX+12,innerWidth-tip.offsetWidth-8)+'px';tip.style.top=(e.clientY-34)+'px'});

function dayList(n){const out=[];const d=new Date();for(let i=n-1;i>=0;i--){const x=new Date(Date.UTC(d.getUTCFullYear(),d.getUTCMonth(),d.getUTCDate()-i));out.push(x.toISOString().slice(0,10))}return out}
function columns(series,label){const map=Object.fromEntries((series||[]).map(r=>[r.day,r.n]));const ds=dayList(days);const max=Math.max(1,...ds.map(d=>map[d]||0));const total=ds.reduce((s,d)=>s+(map[d]||0),0);
  let h='<div class="cols" role="img" aria-label="'+esc(label)+': '+total+' in '+days+' days">';ds.forEach(d=>{const n=map[d]||0;h+='<div class="col'+(n?'':' zero')+'" data-tip="'+d+': '+fmt(n)+'"><i style="height:'+(n/max*100)+'%"></i></div>'});
  return h+'</div><div class="axis"><span>'+ds[0]+'</span><span>'+fmt(total)+' total</span><span>'+ds[ds.length-1]+'</span></div>'}
function hbars(list,labeler){if(!list||!list.length)return'<p class="empty">Nothing recorded yet.</p>';const max=Math.max(...list.map(r=>r.n));return list.map(r=>{const l=labeler?labeler(r.k):(r.k==null?'(none)':r.k);return'<div class="hb" data-tip="'+esc(l)+': '+fmt(r.n)+'"><span class="l">'+esc(l)+'</span><span class="t"><i style="width:'+(r.n/max*100)+'%"></i></span><span class="v">'+fmt(r.n)+'</span></div>'}).join('')}
function picksText(p){if(!p)return'';const t=(p.media_types||[]).map(x=>MC[x]||x);const g=p.genres||[];return t.concat(g.length?['Genres: '+g.join(', ')]:[]).join(' · ')}

async function render(){
  try{
    if(tab==='analytics')return renderAnalytics();
    if(tab==='subscribers'){if(!subs)subs=(await api('/admin/api/subscribers')).subscribers;return renderSubs()}
    if(tab==='feedback'){if(!fb)fb=(await api('/admin/api/feedback')).feedback;return renderFb()}
  }catch(e){main.innerHTML='<p class="empty">Could not load: '+esc(e.message)+'</p>'}
}
async function renderAnalytics(){
  main.innerHTML='<p class="empty">Loading…</p>';
  const o=await api('/admin/api/overview?days='+days);const s=o.subscribers||{};
  let h='<div class="row"><h2 style="margin:0">📊 Analytics</h2><span class="sp"></span><div class="seg">'+[7,30,90].map(d=>'<button class="'+(d===days?'on':'')+'" data-d="'+d+'">'+d+' days</button>').join('')+'</div></div>';
  h+='<div class="tiles">'+[['📧',s.active,'Digest subscribers'],['⏳',s.pending,'Waiting to confirm'],['🚪',s.unsubscribed,'Unsubscribed'],['📬',o.feedback_open,'Open feedback'],['👆',o.events_by_name.reduce((a,r)=>a+r.n,0),'Site events ('+days+'d)']].map(t=>'<div class="tile"><span>'+t[0]+' '+t[2]+'</span><b>'+fmt(t[1])+'</b></div>').join('')+'</div>';
  h+='<div class="card" style="margin-top:12px"><h2 style="margin-top:0">Daily email runs</h2><p class="sub">The daily update starts 13:50 SAST and sends the digest. Last 7 runs on GitHub.</p>'+(o.runs.length?'<table><tbody>'+o.runs.map(r=>{const ok=r.conclusion==='success',st=r.status!=='completed'?'running':(r.conclusion||'?');return'<tr><td>'+esc(new Date(r.at).toLocaleString('en-ZA',{timeZone:'Africa/Johannesburg',dateStyle:'medium',timeStyle:'short'}))+'</td><td><span class="pill '+(ok?'active':st==='running'?'pending':'open')+'">'+(ok?'✓ ':st==='running'?'… ':'✗ ')+esc(st)+'</span></td><td class="hide-sm">'+esc(r.event==='workflow_dispatch'?'started by Worker / by hand':r.event)+'</td><td><a href="'+esc(r.url)+'" target="_blank" rel="noopener">log ↗</a></td></tr>'}).join('')+'</tbody></table>':'<p class="empty">Could not read GitHub right now.</p>')+'</div>';
  h+='<div class="grid2" style="margin-top:12px"><div class="card"><h2 style="margin-top:0">Digest sign-ups per day</h2><p class="sub">Form sent (confirmed or not)</p>'+columns(o.signups,'Digest sign-ups')+'</div>';
  h+='<div class="card"><h2 style="margin-top:0">Confirmations per day</h2><p class="sub">Clicked the link in the confirmation email</p>'+columns(o.confirms,'Confirmations')+'</div></div>';
  h+='<div class="card" style="margin-top:12px"><h2 style="margin-top:0">Site activity per day</h2><p class="sub">All anonymous usage events</p>'+columns(o.events_per_day,'Site events')+'</div>';
  h+='<div class="grid2" style="margin-top:12px">';
  h+='<div class="card"><h2 style="margin-top:0">What people did</h2>'+hbars(o.events_by_name,k=>EV[k]||k)+'</div>';
  h+='<div class="card"><h2 style="margin-top:0">MerchShake clicks by placement</h2>'+hbars(o.merchshake_clicks)+'</div>';
  h+='<div class="card"><h2 style="margin-top:0">Sections reached</h2>'+hbars(o.sections)+'</div>';
  h+='<div class="card"><h2 style="margin-top:0">Filters used</h2>'+hbars(o.filters)+'</div>';
  h+='<div class="card"><h2 style="margin-top:0">Devices</h2>'+hbars(o.devices)+'</div>';
  h+='<div class="card"><h2 style="margin-top:0">Today\\'s releases by type</h2><p class="sub">'+(o.releases_date?'Site data for '+esc(o.releases_date):'Site data unavailable')+'</p>'+hbars(o.media,k=>MC[k]||k)+'</div>';
  h+='</div>';
  main.innerHTML=h;
  main.querySelectorAll('[data-d]').forEach(b=>b.onclick=()=>{days=Number(b.dataset.d);renderAnalytics()});
}
function renderSubs(){
  const list=subs.filter(r=>!q||r.email.includes(q.toLowerCase()));
  const counts={};subs.forEach(r=>counts[r.status]=(counts[r.status]||0)+1);
  let h='<div class="row"><h2 style="margin:0">📧 Subscribers</h2><span class="sub" style="margin:0">'+Object.entries(counts).map(([k,n])=>n+' '+k).join(' · ')+'</span><span class="sp"></span><input type="search" id="q" placeholder="Search email" value="'+esc(q)+'"></div>';
  if(!list.length){main.innerHTML=h+'<p class="empty">No subscribers'+(q?' match':' yet')+'.</p>';bindQ();return}
  h+='<div class="card" style="padding:4px 12px;overflow-x:auto"><table><thead><tr><th>Email</th><th>Status</th><th>Picks</th><th class="hide-sm">Signed up</th><th class="hide-sm">Confirmed</th><th></th></tr></thead><tbody>';
  list.forEach(r=>{h+='<tr><td>'+esc(r.email)+'</td><td><span class="pill '+esc(r.status)+'">'+esc(r.status)+'</span></td><td>'+esc(picksText(r.status==='active'?r.picks:(r.pending_picks||r.picks)))+'</td><td class="hide-sm">'+esc((r.created_at||'').slice(0,16))+'</td><td class="hide-sm">'+esc((r.confirmed_at||'—').slice(0,16))+'</td><td style="white-space:nowrap">'+(r.status!=='unsubscribed'?'<button class="btn" data-a="unsubscribe" data-id="'+r.id+'">Unsubscribe</button> ':'')+'<button class="btn danger" data-a="delete" data-id="'+r.id+'">Delete</button></td></tr>'});
  main.innerHTML=h+'</tbody></table></div><p class="sub" style="margin-top:10px">Delete removes the address completely (use it for "delete my data" requests). Unsubscribe keeps it marked so no more emails go out.</p>';
  bindQ();
  main.querySelectorAll('[data-a]').forEach(b=>b.onclick=async()=>{const r=subs.find(x=>x.id==b.dataset.id);const del=b.dataset.a==='delete';
    if(!confirm((del?'Permanently delete ':'Unsubscribe ')+r.email+'?'+(del?' This cannot be undone.':'')))return;
    try{await api('/admin/api/subscribers/'+r.id,{action:b.dataset.a});if(del)subs=subs.filter(x=>x!==r);else r.status='unsubscribed';renderSubs()}catch(e){alert('Failed: '+e.message)}});
}
function bindQ(){const i=document.getElementById('q');if(!i)return;i.oninput=()=>{q=i.value.trim();const pos=i.selectionStart;renderSubs();const n=document.getElementById('q');n.focus();n.setSelectionRange(pos,pos)}}
function renderFb(){
  let h='<div class="row"><h2 style="margin:0">📬 Feedback</h2><span class="sub" style="margin:0">'+fb.filter(f=>f.status==='open').length+' open of '+fb.length+'</span></div>';
  if(!fb.length){main.innerHTML=h+'<p class="empty">No feedback yet.</p>';return}
  const ic={bug:'🐛',feature:'✨',general:'💬'};
  fb.forEach(f=>{h+='<div class="fb"><div class="row" style="margin:0"><h3>'+(ic[f.feedback_type]||'💬')+' '+esc(f.subject)+'</h3><span class="pill '+esc(f.status)+'">'+esc(f.status.replace('_',' '))+'</span><span class="sp"></span><select data-s="'+f.id+'">'+['open','in_progress','resolved','closed'].map(s=>'<option value="'+s+'"'+(s===f.status?' selected':'')+'>'+s.replace('_',' ')+'</option>').join('')+'</select><button class="btn danger" data-del="'+f.id+'">Delete</button></div><p>'+esc(f.body)+'</p><div class="meta">'+esc(f.created_at)+(f.email?' · reply to <a href="mailto:'+esc(f.email)+'">'+esc(f.email)+'</a>':' · no email left')+'</div></div>'});
  main.innerHTML=h;
  main.querySelectorAll('[data-s]').forEach(s=>s.onchange=async()=>{const f=fb.find(x=>x.id==s.dataset.s);try{await api('/admin/api/feedback/'+f.id,{status:s.value});f.status=s.value;renderFb()}catch(e){alert('Failed: '+e.message)}});
  main.querySelectorAll('[data-del]').forEach(b=>b.onclick=async()=>{const f=fb.find(x=>x.id==b.dataset.del);if(!confirm('Delete "'+f.subject+'"? This cannot be undone.'))return;try{await api('/admin/api/feedback/'+f.id,{action:'delete'});fb=fb.filter(x=>x!==f);renderFb()}catch(e){alert('Failed: '+e.message)}});
}
render();
</script></body></html>`;
}
