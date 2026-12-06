// Deadlock patches site — Cloudflare Worker
// Serves the static site from ./public, handles Steam login (OpenID 2.0),
// stores linked players in a Durable Object (SQLite) and refreshes their
// win rates from the public deadlock-api.com once a day.

import { DurableObject } from "cloudflare:workers";

const STEAM_OPENID = "https://steamcommunity.com/openid/login";
const STEAMID64_BASE = 76561197960265728n;
const API = "https://api.deadlock-api.com/v1";
const COOKIE = "dl_session";
const DAY = 86400;
const BATCH = 12; // players per alarm run (keeps well under subrequest limits)
const MANUAL_REFRESH_MS = 10 * 60 * 1000;
const ADDS_PER_DAY = 10; // new players one visitor may add per day
const MAX_PLAYERS = 500;

// Accepts: steamcommunity.com/profiles/<id64>, steamcommunity.com/id/<vanity>,
// a bare SteamID64, [U:1:<n>] or a bare Deadlock account id.
async function resolveSteam(input) {
  const s = String(input || "").trim().slice(0, 200);
  let m = s.match(/^(\d{17})$/) || s.match(/steamcommunity\.com\/profiles\/(\d{17})/i);
  if (m) return BigInt(m[1]) > STEAMID64_BASE ? m[1] : null;
  m = s.match(/^\[?U:1:(\d{1,10})\]?$/i) || s.match(/^(\d{1,10})$/);
  if (m) return (BigInt(m[1]) + STEAMID64_BASE).toString();
  m = s.match(/steamcommunity\.com\/id\/([A-Za-z0-9_-]{2,64})/i);
  if (m) {
    const r = await fetch(`https://steamcommunity.com/id/${m[1]}/?xml=1`, { headers: { "user-agent": "deadlock-patches-site" } });
    if (!r.ok) return null;
    const x = await r.text();
    const id = x.match(/<steamID64>(\d{17})<\/steamID64>/);
    return id ? id[1] : null;
  }
  return null;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function json(data, status = 200, headers = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store", ...headers },
  });
}

async function getJSON(url) {
  const r = await fetch(url, { headers: { "user-agent": "deadlock-patches-site", accept: "application/json" } });
  if (r.status === 404) return [];
  if (!r.ok) throw new Error("HTTP " + r.status);
  return r.json();
}

async function steamProfile(steamid, env) {
  if (env.STEAM_API_KEY) {
    const u = `https://api.steampowered.com/ISteamUser/GetPlayerSummaries/v2/?key=${encodeURIComponent(env.STEAM_API_KEY)}&steamids=${steamid}`;
    const j = await getJSON(u);
    const p = j?.response?.players?.[0];
    if (p) return { name: p.personaname || null, avatar: p.avatarmedium || null };
  }
  const r = await fetch(`https://steamcommunity.com/profiles/${steamid}/?xml=1`, { headers: { "user-agent": "deadlock-patches-site" } });
  if (!r.ok) return { name: null, avatar: null };
  const x = await r.text();
  const pick = (tag) => {
    const m = x.match(new RegExp(`<${tag}>\\s*(?:<!\\[CDATA\\[([\\s\\S]*?)\\]\\]>|([^<]*))\\s*</${tag}>`));
    return m ? (m[1] ?? m[2] ?? "").trim() || null : null;
  };
  return { name: pick("steamID"), avatar: pick("avatarMedium") };
}

async function fetchStats(accountId, steamid, env) {
  const out = { name: null, avatar: null, matches: 0, wins: 0, m30: 0, w30: 0, heroes: "[]", error: null };
  try {
    Object.assign(out, await steamProfile(steamid, env));
  } catch (e) {
    /* profile is optional */
  }
  if (out.avatar && !out.avatar.startsWith("https://")) out.avatar = null;
  if (out.name) out.name = out.name.slice(0, 64);
  try {
    const since = Math.floor(Date.now() / 1000) - 30 * DAY;
    const all = await getJSON(`${API}/players/${accountId}/hero-stats`);
    await sleep(400);
    const recent = await getJSON(`${API}/players/${accountId}/hero-stats?min_unix_timestamp=${since}`);
    for (const h of all) { out.matches += h.matches_played || 0; out.wins += h.wins || 0; }
    for (const h of recent) { out.m30 += h.matches_played || 0; out.w30 += h.wins || 0; }
    out.heroes = JSON.stringify(
      all.map((h) => ({ id: h.hero_id, m: h.matches_played || 0, w: h.wins || 0 }))
        .sort((a, b) => b.m - a.m)
        .slice(0, 3),
    );
    if (!out.matches) out.error = "no_matches";
  } catch (e) {
    out.error = "stats_unavailable";
  }
  return out;
}

export class Store extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.sql.exec(`CREATE TABLE IF NOT EXISTS players(
      steamid TEXT PRIMARY KEY, account_id INTEGER NOT NULL, name TEXT, avatar TEXT,
      joined INTEGER, updated INTEGER, matches INTEGER DEFAULT 0, wins INTEGER DEFAULT 0,
      m30 INTEGER DEFAULT 0, w30 INTEGER DEFAULT 0, heroes TEXT DEFAULT '[]', error TEXT)`);
    this.sql.exec(`CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT)`);
    this.sql.exec(`CREATE TABLE IF NOT EXISTS adds(h TEXT, ts INTEGER)`);
  }

  // Add a player by Steam link (no login). Rate-limited per (hashed) IP.
  async track(steamid, ipHash) {
    if (this.get(steamid)) return { ok: true, existed: true, player: this.get(steamid) };
    const dayAgo = Date.now() - DAY * 1000;
    this.sql.exec(`DELETE FROM adds WHERE ts < ?`, dayAgo);
    const n = this.sql.exec(`SELECT COUNT(*) AS n FROM adds WHERE h=?`, ipHash).toArray()[0].n;
    if (n >= ADDS_PER_DAY) return { ok: false, error: "rate_limited" };
    const total = this.sql.exec(`SELECT COUNT(*) AS n FROM players`).toArray()[0].n;
    if (total >= MAX_PLAYERS) return { ok: false, error: "full" };
    this.join(steamid);
    const p = await this.refresh(steamid);
    if (!p || !p.matches) {
      this.remove(steamid);
      return { ok: false, error: p && p.error === "stats_unavailable" ? "stats_unavailable" : "no_matches" };
    }
    this.sql.exec(`INSERT INTO adds(h, ts) VALUES(?, ?)`, ipHash, Date.now());
    return { ok: true, existed: false, player: p };
  }

  secret() {
    const row = this.sql.exec(`SELECT v FROM kv WHERE k='secret'`).toArray()[0];
    if (row) return row.v;
    const v = [...crypto.getRandomValues(new Uint8Array(32))].map((b) => b.toString(16).padStart(2, "0")).join("");
    this.sql.exec(`INSERT INTO kv(k,v) VALUES('secret',?)`, v);
    return v;
  }

  join(steamid) {
    const accountId = Number(BigInt(steamid) - STEAMID64_BASE);
    this.sql.exec(`INSERT OR IGNORE INTO players(steamid, account_id, joined) VALUES(?,?,?)`, steamid, accountId, Date.now());
  }

  get(steamid) {
    return this.sql.exec(`SELECT * FROM players WHERE steamid=?`, steamid).toArray()[0] || null;
  }

  list() {
    return this.sql
      .exec(`SELECT steamid, name, avatar, updated, matches, wins, m30, w30, heroes, error FROM players`)
      .toArray();
  }

  remove(steamid) {
    this.sql.exec(`DELETE FROM players WHERE steamid=?`, steamid);
  }

  async refresh(steamid) {
    const p = this.get(steamid);
    if (!p) return null;
    const s = await fetchStats(p.account_id, steamid, this.env);
    this.sql.exec(
      `UPDATE players SET name=COALESCE(?,name), avatar=COALESCE(?,avatar), updated=?, matches=?, wins=?, m30=?, w30=?, heroes=?, error=? WHERE steamid=?`,
      s.name, s.avatar, Date.now(), s.matches, s.wins, s.m30, s.w30, s.heroes, s.error, steamid,
    );
    return this.get(steamid);
  }

  // Daily cycle: mark the start time and process players in small batches via alarms.
  async startCycle() {
    this.sql.exec(`INSERT OR REPLACE INTO kv(k,v) VALUES('cycle', ?)`, String(Date.now()));
    await this.ctx.storage.setAlarm(Date.now() + 1000);
  }

  async alarm() {
    const cycle = Number(this.sql.exec(`SELECT v FROM kv WHERE k='cycle'`).toArray()[0]?.v || Date.now());
    const due = this.sql
      .exec(`SELECT steamid FROM players WHERE updated IS NULL OR updated < ? ORDER BY updated LIMIT ?`, cycle, BATCH)
      .toArray();
    for (const r of due) {
      try { await this.refresh(r.steamid); } catch (e) { /* keep going */ }
      await sleep(1200);
    }
    const left = this.sql.exec(`SELECT COUNT(*) AS n FROM players WHERE updated IS NULL OR updated < ?`, cycle).toArray()[0].n;
    if (left > 0) await this.ctx.storage.setAlarm(Date.now() + 60 * 1000);
  }
}

// ---- session cookie (HMAC-signed steamid) ----
const enc = new TextEncoder();
const b64url = (buf) => btoa(String.fromCharCode(...new Uint8Array(buf))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");

async function sign(secret, value) {
  const key = await crypto.subtle.importKey("raw", enc.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return b64url(await crypto.subtle.sign("HMAC", key, enc.encode(value)));
}

async function makeCookie(store, steamid) {
  const sig = await sign(await store.secret(), steamid);
  return `${COOKIE}=${steamid}.${sig}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=${30 * DAY}`;
}

const clearCookie = `${COOKIE}=; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=0`;

async function sessionUser(req, store) {
  const c = req.headers.get("cookie") || "";
  const m = c.match(new RegExp(`(?:^|;\\s*)${COOKIE}=(\\d{17})\\.([A-Za-z0-9_-]+)`));
  if (!m) return null;
  const expected = await sign(await store.secret(), m[1]);
  if (expected.length !== m[2].length) return null;
  let diff = 0;
  for (let i = 0; i < expected.length; i++) diff |= expected.charCodeAt(i) ^ m[2].charCodeAt(i);
  return diff === 0 ? m[1] : null;
}

const sameOrigin = (req, url) => req.headers.get("origin") === url.origin;

const redirect = (to, headers = {}) => new Response(null, { status: 302, headers: { location: to, ...headers } });

// ---- Steam OpenID ----
function loginRedirect(url) {
  const next = url.searchParams.get("next") === "delete" ? "?next=delete" : "";
  const p = new URLSearchParams({
    "openid.ns": "http://specs.openid.net/auth/2.0",
    "openid.mode": "checkid_setup",
    "openid.return_to": `${url.origin}/auth/callback${next}`,
    "openid.realm": url.origin,
    "openid.identity": "http://specs.openid.net/auth/2.0/identifier_select",
    "openid.claimed_id": "http://specs.openid.net/auth/2.0/identifier_select",
  });
  return redirect(`${STEAM_OPENID}?${p}`);
}

async function verifyCallback(url) {
  const q = url.searchParams;
  if (q.get("openid.mode") !== "id_res") return null;
  if (q.get("openid.op_endpoint") !== STEAM_OPENID) return null;
  if (!(q.get("openid.return_to") || "").startsWith(`${url.origin}/auth/callback`)) return null;
  const m = (q.get("openid.claimed_id") || "").match(/^https?:\/\/steamcommunity\.com\/openid\/id\/(\d{17})$/);
  if (!m) return null;
  const body = new URLSearchParams();
  for (const [k, v] of q) if (k.startsWith("openid.")) body.set(k, v);
  body.set("openid.mode", "check_authentication");
  const r = await fetch(STEAM_OPENID, {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body,
  });
  const t = await r.text();
  return /is_valid\s*:\s*true/.test(t) ? m[1] : null;
}

// ---- public shape of a player ----
function publicPlayer(p) {
  if (!p) return null;
  let heroes = [];
  try { heroes = JSON.parse(p.heroes || "[]"); } catch (e) { /* ignore */ }
  return {
    steamid: p.steamid, name: p.name, avatar: p.avatar, updated: p.updated,
    matches: p.matches || 0, wins: p.wins || 0, m30: p.m30 || 0, w30: p.w30 || 0,
    heroes, error: p.error || null,
  };
}

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    const store = env.STORE.get(env.STORE.idFromName("main"));
    const path = url.pathname;

    if (path === "/auth/login") return loginRedirect(url);

    if (path === "/auth/callback") {
      const steamid = await verifyCallback(url);
      if (!steamid) return redirect("/?login=failed#players");
      if (url.searchParams.get("next") === "delete") {
        // Removal only: Steam confirmed ownership, delete and do not create a session.
        await store.remove(steamid);
        return redirect("/?removed=1#players", { "set-cookie": clearCookie });
      }
      await store.join(steamid);
      ctx.waitUntil(store.refresh(steamid));
      return redirect("/#players", { "set-cookie": await makeCookie(store, steamid) });
    }

    if (path === "/auth/logout") {
      if (req.method !== "POST" || !sameOrigin(req, url)) return json({ error: "bad_request" }, 400);
      return json({ ok: true }, 200, { "set-cookie": clearCookie });
    }

    if (path === "/api/players" && req.method === "GET") {
      const players = (await store.list()).map(publicPlayer);
      return json({ players });
    }

    if (path === "/api/me" && req.method === "GET") {
      const me = await sessionUser(req, store);
      return json({ user: me ? publicPlayer(await store.get(me)) : null });
    }

    if (path === "/api/me/refresh" && req.method === "POST") {
      if (!sameOrigin(req, url)) return json({ error: "bad_request" }, 400);
      const me = await sessionUser(req, store);
      if (!me) return json({ error: "not_logged_in" }, 401);
      const p = await store.get(me);
      if (!p) return json({ error: "not_found" }, 404);
      if (p.updated && Date.now() - p.updated < MANUAL_REFRESH_MS) return json({ error: "too_soon", user: publicPlayer(p) }, 429);
      return json({ user: publicPlayer(await store.refresh(me)) });
    }

    if (path === "/api/track" && req.method === "POST") {
      if (!sameOrigin(req, url)) return json({ error: "bad_request" }, 400);
      let body = {};
      try { body = await req.json(); } catch (e) { /* empty */ }
      const steamid = await resolveSteam(body.link);
      if (!steamid) return json({ error: "bad_link" }, 400);
      const ip = req.headers.get("cf-connecting-ip") || "unknown";
      const ipHash = await sign(await store.secret(), "ip:" + ip);
      const r = await store.track(steamid, ipHash);
      if (!r.ok) return json({ error: r.error }, r.error === "rate_limited" ? 429 : 400);
      return json({ player: publicPlayer(r.player), existed: r.existed });
    }

    if (path === "/api/me/delete" && req.method === "POST") {
      if (!sameOrigin(req, url)) return json({ error: "bad_request" }, 400);
      const me = await sessionUser(req, store);
      if (!me) return json({ error: "not_logged_in" }, 401);
      await store.remove(me);
      return json({ ok: true }, 200, { "set-cookie": clearCookie });
    }

    if (path.startsWith("/api/") || path.startsWith("/auth/")) return json({ error: "not_found" }, 404);

    return env.ASSETS.fetch(req);
  },

  async scheduled(event, env, ctx) {
    const store = env.STORE.get(env.STORE.idFromName("main"));
    ctx.waitUntil(store.startCycle());
  },
};
