const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const fs = require('fs');
const zlib = require('zlib');
const { Server } = require('socket.io');

const app = express();
/* Render sits behind one proxy hop: without this req.ip is the proxy for
   everyone, so the login rate limit would lock out all users together. */
app.set('trust proxy', 1);
app.disable('x-powered-by');
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' }, maxHttpBufferSize: 2e6,
  /* reconnect-fix-v2: restore socket id/data after a network blip */
  connectionStateRecovery: { maxDisconnectionDuration: 60000 } });
const PORT = process.env.PORT || 3000;
const SESSION_SECRET = process.env.SESSION_SECRET || crypto.randomBytes(32).toString('hex');
if (!process.env.SESSION_SECRET) console.warn('SESSION_SECRET not set: sessions will reset on restart.');

/* ================= Database =================
   Postgres via DATABASE_URL (Supabase/Neon free tier works).
   Without DATABASE_URL the site runs in guest mode: random chat works,
   accounts/friends are disabled and the UI says "coming soon".
   ADDA_MEMORY_DB=1 enables an in-memory store for local testing only. */
const HAS_DB = !!process.env.DATABASE_URL;
const MEMORY_DB = process.env.ADDA_MEMORY_DB === '1';
const ACCOUNTS_ON = HAS_DB || MEMORY_DB;

let pool = null;
if (HAS_DB) {
  const { Pool } = require('pg');
  pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: /localhost|127\.0\.0\.1/.test(process.env.DATABASE_URL) ? false : { rejectUnauthorized: false },
    max: 5,
  });
  pool.on('error', (e) => console.error('DB pool error:', e.message));
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS users (
  id TEXT PRIMARY KEY,
  phone TEXT UNIQUE,
  password_hash TEXT,
  google_id TEXT UNIQUE,
  facebook_id TEXT UNIQUE,
  email TEXT,
  name TEXT NOT NULL DEFAULT '',
  username TEXT UNIQUE,
  age INT,
  gender TEXT DEFAULT 'other',
  country TEXT DEFAULT '',
  district TEXT DEFAULT '',
  interests TEXT DEFAULT '',
  bio TEXT DEFAULT '',
  avatar TEXT DEFAULT '🍵',
  color TEXT DEFAULT '#2c4f85',
  photo TEXT,
  total_chat_seconds INT NOT NULL DEFAULT 0,
  chats_count INT NOT NULL DEFAULT 0,
  gifts_sent INT NOT NULL DEFAULT 0,
  gifts_received INT NOT NULL DEFAULT 0,
  streak_count INT NOT NULL DEFAULT 0,
  streak_last_date TEXT,
  bonus_points INT NOT NULL DEFAULT 0,
  referred_by TEXT,
  cover TEXT,
  today_chat_seconds INT NOT NULL DEFAULT 0,
  today_chat_date TEXT,
  level_bonus INT NOT NULL DEFAULT 0,
  level_bonus_date TEXT,
  owner_grant_done INT NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ DEFAULT now()
);
ALTER TABLE users ADD COLUMN IF NOT EXISTS total_chat_seconds INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS chats_count INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS gifts_sent INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS gifts_received INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS streak_count INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS streak_last_date TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_points INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS referred_by TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS cover TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS today_chat_seconds INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS today_chat_date TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS level_bonus INT NOT NULL DEFAULT 0;
ALTER TABLE users ADD COLUMN IF NOT EXISTS level_bonus_date TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS owner_grant_done INT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS friendships (
  id TEXT PRIMARY KEY,
  requester_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  addressee_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  pair_key TEXT UNIQUE NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  created_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS blocks (
  blocker_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  blocked_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  created_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (blocker_id, blocked_id)
);
CREATE TABLE IF NOT EXISTS reports (
  id TEXT PRIMARY KEY,
  from_id TEXT,
  against_id TEXT,
  reason TEXT DEFAULT '',
  created_at TIMESTAMPTZ DEFAULT now()
);`;

let dbReady = Promise.resolve(false);
let dbOk = !pool;
if (pool) {
  dbReady = pool.query(SCHEMA)
    .then(() => pool.query(
      `UPDATE users SET level_bonus = level_bonus + 50, bonus_points = bonus_points + 1000, owner_grant_done = 1
       WHERE lower(username) = 'tammzy1' AND owner_grant_done = 0`))
    .then(() => { dbOk = true; console.log('Database ready.'); return true; })
    .catch((e) => { dbOk = false; console.error('Database init failed:', e.message); return false; });
}

/* Store interface shared by Postgres and the in-memory test store. */
const mem = { users: new Map(), friendships: new Map(), blocks: [], reports: [] };
const pairKey = (a, b) => [a, b].sort().join(':');

/* ===== Owner (site মালিক) =====
   Exactly one account is the owner, recognised server-side by its
   database username (case-insensitive). The client can never claim it. */
const OWNER_USERNAME = 'tammzy1';
const isOwnerUser = (u) => !!u && String(u.username || '').trim().toLowerCase() === OWNER_USERNAME;

/* ===== Profile cover (preset তালিকা) =====
   Only these values are ever stored; anything else is rejected.
   Owner default is the gold premium cover until he picks another. */
const COVERS = ['pink', 'blue', 'green', 'gold', 'red', 'dark'];
const coverOf = (u) => (u && COVERS.includes(u.cover)) ? u.cover : (isOwnerUser(u) ? 'gold' : 'pink');

/* ===== আড্ডার আগুন (daily streak) =====
   A day counts only when a match really starts. Dates are Asia/Dhaka
   calendar days (YYYY-MM-DD), so string compare works. */
function dhakaDateStr(now = new Date()) {
  return new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Dhaka', year: 'numeric', month: '2-digit', day: '2-digit' }).format(now);
}
function shiftDateStr(dateStr, days) {
  const d = new Date(dateStr + 'T00:00:00Z');
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}
/* Pure streak logic: given the stored count/last day and today, what is
   the new stored value after an adda starts today? */
function nextStreak(prevCount, prevDate, today, freeze = false) {
  if (prevDate === today) return { count: Math.max(1, prevCount || 0), lastDate: today };
  if (prevDate === shiftDateStr(today, -1)) return { count: (prevCount || 0) + 1, lastDate: today };
  /* Owner streak freeze: one missed day does not put the flame out. */
  if (freeze && prevDate === shiftDateStr(today, -2)) return { count: (prevCount || 0) + 1, lastDate: today };
  return { count: 1, lastDate: today };
}
/* What to show: yesterday's streak is still alive (dim until today's
   first adda); older than that it has gone out. */
function streakOf(u, today = dhakaDateStr()) {
  const count = u.streak_count || 0;
  if (!count || !u.streak_last_date) return { streak: 0, streakToday: false };
  if (u.streak_last_date === today) return { streak: count, streakToday: true };
  if (u.streak_last_date === shiftDateStr(today, -1)) return { streak: count, streakToday: false };
  /* Owner freeze window: still alive (dim) on the second day. */
  if (isOwnerUser(u) && u.streak_last_date === shiftDateStr(today, -2)) return { streak: count, streakToday: false };
  return { streak: 0, streakToday: false };
}

const store = {
  async createUser(u) {
    if (pool) {
      const r = await pool.query(
        `INSERT INTO users (id,phone,password_hash,google_id,facebook_id,email,name,username,age,gender,country,district,interests,bio,avatar,color,photo,cover)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18) RETURNING *`,
        [u.id, u.phone || null, u.password_hash || null, u.google_id || null, u.facebook_id || null, u.email || null,
         u.name || '', u.username || null, u.age || null, u.gender || 'other', u.country || '', u.district || '',
         u.interests || '', u.bio || '', u.avatar || '🍵', u.color || '#2c4f85', u.photo || null,
         COVERS.includes(u.cover) ? u.cover : null]);
      return r.rows[0];
    }
    if (u.phone && [...mem.users.values()].some((x) => x.phone === u.phone)) throw Object.assign(new Error('dup'), { code: '23505', constraint: 'phone' });
    if (u.username && [...mem.users.values()].some((x) => x.username === u.username)) throw Object.assign(new Error('dup'), { code: '23505', constraint: 'username' });
    const row = { photo: null, bio: '', total_chat_seconds: 0, chats_count: 0, gifts_sent: 0, gifts_received: 0, streak_count: 0, streak_last_date: null, bonus_points: 0, referred_by: null, cover: null, today_chat_seconds: 0, today_chat_date: null, level_bonus: 0, level_bonus_date: null, owner_grant_done: 0, ...u };
    mem.users.set(u.id, row);
    return row;
  },
  async userBy(field, value) {
    if (!value) return null;
    if (pool) {
      const col = { id: 'id', phone: 'phone', username: 'username', google_id: 'google_id', facebook_id: 'facebook_id' }[field];
      const r = await pool.query(`SELECT * FROM users WHERE ${col} = $1`, [value]);
      return r.rows[0] || null;
    }
    return [...mem.users.values()].find((x) => x[field] === value) || null;
  },
  async updateUser(id, f) {
    if (pool) {
      const r = await pool.query(
        `UPDATE users SET name=$2, username=$3, age=$4, gender=$5, country=$6, district=$7, interests=$8, bio=$9, avatar=$10, color=$11, photo=$12, cover=$13
         WHERE id=$1 RETURNING *`,
        [id, f.name, f.username, f.age, f.gender, f.country, f.district, f.interests, f.bio, f.avatar, f.color, f.photo,
         COVERS.includes(f.cover) ? f.cover : null]);
      return r.rows[0];
    }
    if (f.username && [...mem.users.values()].some((x) => x.id !== id && x.username === f.username)) throw Object.assign(new Error('dup'), { code: '23505', constraint: 'username' });
    const row = mem.users.get(id);
    Object.assign(row, f);
    return row;
  },
  async searchUsers(q, excludeId) {
    if (pool) {
      const r = await pool.query(
        `SELECT * FROM users WHERE username ILIKE $1 AND id <> $2 ORDER BY username LIMIT 10`,
        [q.replace(/[%_\\]/g, '') + '%', excludeId]);
      return r.rows;
    }
    return [...mem.users.values()].filter((x) => x.id !== excludeId && x.username && x.username.startsWith(q)).slice(0, 10);
  },
  async friendshipBetween(a, b) {
    if (pool) {
      const r = await pool.query('SELECT * FROM friendships WHERE pair_key = $1', [pairKey(a, b)]);
      return r.rows[0] || null;
    }
    return [...mem.friendships.values()].find((f) => f.pair_key === pairKey(a, b)) || null;
  },
  async createFriendship(requester, addressee) {
    const f = { id: crypto.randomUUID(), requester_id: requester, addressee_id: addressee, pair_key: pairKey(requester, addressee), status: 'pending' };
    if (pool) {
      const r = await pool.query(
        'INSERT INTO friendships (id,requester_id,addressee_id,pair_key,status) VALUES ($1,$2,$3,$4,$5) RETURNING *',
        [f.id, f.requester_id, f.addressee_id, f.pair_key, f.status]);
      return r.rows[0];
    }
    mem.friendships.set(f.id, f);
    return f;
  },
  async friendshipById(id) {
    if (pool) {
      const r = await pool.query('SELECT * FROM friendships WHERE id = $1', [id]);
      return r.rows[0] || null;
    }
    return mem.friendships.get(id) || null;
  },
  async setFriendshipStatus(id, status) {
    if (pool) await pool.query('UPDATE friendships SET status = $2 WHERE id = $1', [id, status]);
    else { const f = mem.friendships.get(id); if (f) f.status = status; }
  },
  async deleteFriendship(id) {
    if (pool) await pool.query('DELETE FROM friendships WHERE id = $1', [id]);
    else mem.friendships.delete(id);
  },
  async friendshipsOf(userId) {
    if (pool) {
      const r = await pool.query('SELECT * FROM friendships WHERE requester_id = $1 OR addressee_id = $1', [userId]);
      return r.rows;
    }
    return [...mem.friendships.values()].filter((f) => f.requester_id === userId || f.addressee_id === userId);
  },
  /* Profile upgrade counts, from existing data only. */
  async invitedCount(userId) {
    if (pool) {
      const r = await pool.query('SELECT COUNT(*)::int AS n FROM users WHERE referred_by = $1', [userId]);
      return r.rows[0] ? r.rows[0].n : 0;
    }
    return [...mem.users.values()].filter((x) => x.referred_by === userId).length;
  },
  async friendCount(userId) {
    const rows = await store.friendshipsOf(userId);
    return rows.filter((f) => f.status === 'accepted' || f.status === 'friend').length;
  },
  async addBlock(blocker, blocked) {
    if (pool) await pool.query('INSERT INTO blocks (blocker_id,blocked_id) VALUES ($1,$2) ON CONFLICT DO NOTHING', [blocker, blocked]);
    else if (!mem.blocks.some((b) => b.blocker_id === blocker && b.blocked_id === blocked)) mem.blocks.push({ blocker_id: blocker, blocked_id: blocked });
    const f = await store.friendshipBetween(blocker, blocked);
    if (f) await store.deleteFriendship(f.id);
  },
  async blockedIds(userId) {
    if (pool) {
      const r = await pool.query('SELECT blocked_id FROM blocks WHERE blocker_id = $1 UNION SELECT blocker_id FROM blocks WHERE blocked_id = $1', [userId]);
      return r.rows.map((x) => x.blocked_id);
    }
    return mem.blocks.filter((b) => b.blocker_id === userId).map((b) => b.blocked_id)
      .concat(mem.blocks.filter((b) => b.blocked_id === userId).map((b) => b.blocker_id));
  },
  async addStats(userId, d) {
    if (!userId) return;
    const today = dhakaDateStr();
    if (pool) await pool.query(
      `UPDATE users SET total_chat_seconds = total_chat_seconds + $2, chats_count = chats_count + $3,
       gifts_sent = gifts_sent + $4, gifts_received = gifts_received + $5,
       today_chat_seconds = CASE WHEN today_chat_date = $6 THEN today_chat_seconds + $2 ELSE $2 END,
       today_chat_date = $6
       WHERE id = $1`,
      [userId, d.seconds || 0, d.chats || 0, d.giftsSent || 0, d.giftsReceived || 0, today]);
    else { const u = mem.users.get(userId); if (u) {
      u.total_chat_seconds = (u.total_chat_seconds || 0) + (d.seconds || 0);
      if (d.seconds) {
        u.today_chat_seconds = u.today_chat_date === today ? (u.today_chat_seconds || 0) + d.seconds : d.seconds;
        u.today_chat_date = today;
      }
      u.chats_count = (u.chats_count || 0) + (d.chats || 0);
      u.gifts_sent = (u.gifts_sent || 0) + (d.giftsSent || 0);
      u.gifts_received = (u.gifts_received || 0) + (d.giftsReceived || 0);
    } }
  },
  async touchStreak(userId) {
    if (!userId) return null;
    const today = dhakaDateStr();
    const yesterday = shiftDateStr(today, -1);
    const dayBefore = shiftDateStr(today, -2);
    if (pool) {
      const r = await pool.query(
        `UPDATE users SET
           streak_count = CASE
             WHEN streak_last_date = $2 THEN GREATEST(streak_count, 1)
             WHEN streak_last_date = $3 THEN streak_count + 1
             WHEN lower(username) = $5 AND streak_last_date = $4 THEN streak_count + 1
             ELSE 1 END,
           streak_last_date = $2
         WHERE id = $1 RETURNING streak_count, streak_last_date`,
        [userId, today, yesterday, dayBefore, OWNER_USERNAME]);
      return r.rows[0] ? { streak: r.rows[0].streak_count, streakToday: true } : null;
    }
    const u = mem.users.get(userId);
    if (!u) return null;
    const next = nextStreak(u.streak_count, u.streak_last_date, today, isOwnerUser(u));
    u.streak_count = next.count;
    u.streak_last_date = next.lastDate;
    return { streak: next.count, streakToday: true };
  },
  /* One-time owner grant: +50 level, +1000 points, exactly once ever.
     The owner_grant_done flag is flipped in the same atomic UPDATE, so
     restarts, logins and repeated calls can never grant it twice. */
  async grantOwnerOnce(userId) {
    if (!userId) return null;
    if (pool) {
      const r = await pool.query(
        `UPDATE users SET level_bonus = level_bonus + 50, bonus_points = bonus_points + 1000,
           owner_grant_done = 1
         WHERE id = $1 AND lower(username) = $2 AND owner_grant_done = 0
         RETURNING *`,
        [userId, OWNER_USERNAME]);
      return r.rows[0] || null;
    }
    const u = mem.users.get(userId);
    if (!u || !isOwnerUser(u) || u.owner_grant_done) return null;
    u.level_bonus = (u.level_bonus || 0) + 50;
    u.bonus_points = (u.bonus_points || 0) + 1000;
    u.owner_grant_done = 1;
    return u;
  },
  /* Owner daily bonus: first real adda of the day (Asia/Dhaka) gives
     level +1 and +100 points, once a day, owner account only. Atomic
     date guard, so a second match the same day earns nothing. */
  async touchOwnerDaily(userId) {
    if (!userId) return null;
    const today = dhakaDateStr();
    if (pool) {
      const r = await pool.query(
        `UPDATE users SET level_bonus = level_bonus + 1, bonus_points = bonus_points + 100,
           level_bonus_date = $2
         WHERE id = $1 AND lower(username) = $3
           AND (level_bonus_date IS NULL OR level_bonus_date <> $2)
         RETURNING *`,
        [userId, today, OWNER_USERNAME]);
      return r.rows[0] || null;
    }
    const u = mem.users.get(userId);
    if (!u || !isOwnerUser(u) || u.level_bonus_date === today) return null;
    u.level_bonus = (u.level_bonus || 0) + 1;
    u.bonus_points = (u.bonus_points || 0) + 100;
    u.level_bonus_date = today;
    return u;
  },
  async leaderboard(limit = 20) {
    if (pool) {
      const r = await pool.query('SELECT * FROM users ORDER BY (total_chat_seconds/60 + chats_count*2 + gifts_received*3 + bonus_points) DESC, total_chat_seconds DESC LIMIT $1', [limit]);
      return r.rows;
    }
    return [...mem.users.values()].sort((a, b) => levelOf(b).points - levelOf(a).points).slice(0, limit);
  },
  async countUsers() {
    if (pool) {
      const r = await pool.query('SELECT COUNT(*)::int AS n FROM users');
      return r.rows[0] ? r.rows[0].n : 0;
    }
    return mem.users.size;
  },
  /* Referral: a brand-new account that arrived via ?ref=username gives
     the inviter +50 points and itself +20, exactly once. Self-referral,
     unknown names and second attempts earn nothing. Points land in
     bonus_points, which levelOf() adds to the usual stats points. */
  async applyReferral(newUserId, refUsername) {
    const ref = String(refUsername || '').trim().toLowerCase().replace(/^@/, '');
    if (!newUserId || !/^[a-z0-9_]{3,20}$/.test(ref)) return null;
    const inviter = await store.userBy('username', ref).catch(() => null);
    if (!inviter || inviter.id === newUserId) return null;
    if (pool) {
      const r = await pool.query(
        `UPDATE users SET referred_by = $2, bonus_points = bonus_points + 20
         WHERE id = $1 AND referred_by IS NULL RETURNING id`, [newUserId, inviter.id]);
      if (!r.rows[0]) return null;
      await pool.query('UPDATE users SET bonus_points = bonus_points + 50 WHERE id = $1', [inviter.id]);
      return { from: inviter.username, bonus: 20, inviterBonus: 50 };
    }
    const u = mem.users.get(newUserId);
    if (!u || u.referred_by) return null;
    u.referred_by = inviter.id;
    u.bonus_points = (u.bonus_points || 0) + 20;
    inviter.bonus_points = (inviter.bonus_points || 0) + 50;
    return { from: inviter.username, bonus: 20, inviterBonus: 50 };
  },
  async addReport(fromId, againstId, reason) {
    if (pool) await pool.query('INSERT INTO reports (id,from_id,against_id,reason) VALUES ($1,$2,$3,$4)',
      [crypto.randomUUID(), fromId, againstId, reason]);
    else mem.reports.push({ from_id: fromId, against_id: againstId, reason });
  },
};

/* ================= Auth helpers ================= */
const b64url = (buf) => Buffer.from(buf).toString('base64url');
function signSession(userId) {
  const payload = b64url(JSON.stringify({ uid: userId, exp: Date.now() + 30 * 24 * 3600 * 1000 }));
  const sig = crypto.createHmac('sha256', SESSION_SECRET).update(payload).digest('base64url');
  return payload + '.' + sig;
}
function verifySession(token) {
  if (!token || typeof token !== 'string') return null;
  const [payload, sig] = token.split('.');
  if (!payload || !sig) return null;
  const expect = crypto.createHmac('sha256', SESSION_SECRET).update(payload).digest('base64url');
  if (sig.length !== expect.length || !crypto.timingSafeEqual(Buffer.from(sig), Buffer.from(expect))) return null;
  try {
    const data = JSON.parse(Buffer.from(payload, 'base64url').toString());
    return data.exp > Date.now() ? data.uid : null;
  } catch { return null; }
}
function parseCookies(req) {
  const out = {};
  for (const part of String(req.headers.cookie || '').split(';')) {
    const i = part.indexOf('=');
    if (i > 0) {
      const raw = part.slice(i + 1).trim();
      try { out[part.slice(0, i).trim()] = decodeURIComponent(raw); }
      catch { out[part.slice(0, i).trim()] = raw; } // malformed cookie must not crash the request
    }
  }
  return out;
}
function setSessionCookie(req, res, userId) {
  const secure = req.headers['x-forwarded-proto'] === 'https' || req.protocol === 'https';
  res.setHeader('Set-Cookie',
    `adda_session=${signSession(userId)}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${30 * 24 * 3600}${secure ? '; Secure' : ''}`);
}
function hashPassword(pw) {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(pw, salt, 64).toString('hex');
  return `scrypt$${salt}$${hash}`;
}
function checkPassword(pw, stored) {
  if (!stored || !stored.startsWith('scrypt$')) return false;
  const [, salt, hash] = stored.split('$');
  const calc = crypto.scryptSync(pw, salt, 64);
  const storedBuf = Buffer.from(hash || '', 'hex');
  return storedBuf.length === calc.length && crypto.timingSafeEqual(calc, storedBuf);
}

/* Rate limit: login/signup attempts per IP+identifier */
const attempts = new Map();
function rateLimited(key) {
  const now = Date.now();
  const list = (attempts.get(key) || []).filter((t) => now - t < 15 * 60 * 1000);
  list.push(now);
  attempts.set(key, list);
  if (attempts.size > 5000) { // prune stale keys so the map cannot grow forever
    for (const [k, v] of attempts) if (!v.some((t) => now - t < 15 * 60 * 1000)) attempts.delete(k);
  }
  return list.length > 12;
}

/* ================= Validation / public shape ================= */
const cleanStr = (v, max) => String(v || '').trim().slice(0, max);
function validPhoto(p) {
  if (p === null || p === undefined || p === '') return null;
  if (typeof p !== 'string') return undefined;
  // Browser-resized JPEG data URL only, ~120KB max.
  if (!/^data:image\/jpeg;base64,[A-Za-z0-9+/=]+$/.test(p) || p.length > 170000) return undefined;
  return p;
}
function cleanAccountProfile(body, existing = {}) {
  const name = cleanStr(body.name ?? existing.name, 30);
  const username = cleanStr(body.username ?? existing.username, 20).toLowerCase();
  const age = parseInt(body.age ?? existing.age, 10);
  const photo = body.photo !== undefined ? validPhoto(body.photo) : (existing.photo || null);
  if (photo === undefined) return { error: 'photo' };
  /* Cover: only preset names; a made-up value is rejected outright. */
  if (body.cover !== undefined && body.cover !== null && !COVERS.includes(body.cover)) return { error: 'cover' };
  if (!name) return { error: 'name' };
  if (!/^[a-z0-9_]{3,20}$/.test(username)) return { error: 'username' };
  if (!Number.isFinite(age) || age < 18 || age > 99) return { error: 'age' };
  return {
    name, username, age,
    gender: ['male', 'female', 'other'].includes(body.gender ?? existing.gender) ? (body.gender ?? existing.gender) : 'other',
    country: cleanStr(body.country ?? existing.country, 40),
    district: cleanStr(body.district ?? existing.district, 40),
    interests: cleanStr(body.interests ?? existing.interests, 120).replace(/[\u0000-\u001f\u007f]/g, ' ').replace(/\s+/g, ' ').trim(),
    bio: cleanStr(body.bio ?? existing.bio, 160).replace(/[\u0000-\u001f\u007f]/g, ' ').replace(/\s+/g, ' ').trim(),
    avatar: cleanStr(body.avatar ?? existing.avatar, 4) || '🍵',
    color: /^#[0-9a-fA-F]{6}$/.test((body.color ?? existing.color) || '') ? (body.color ?? existing.color) : '#2c4f85',
    photo,
    cover: COVERS.includes(body.cover) ? body.cover : (COVERS.includes(existing.cover) ? existing.cover : null),
  };
}
/* Never expose phone/email/password to other users. */
function levelOf(u) {
  const points = Math.floor((u.total_chat_seconds || 0) / 60) + (u.chats_count || 0) * 2 + (u.gifts_received || 0) * 3 + (u.bonus_points || 0);
  const thresholds = [0, 10, 30, 70, 140, 250, 420, 650, 950, 1400];
  let level = 1;
  thresholds.forEach((th, i) => { if (points >= th) level = i + 1; });
  const next = thresholds[level] ?? null;
  /* Owner automatic level: daily bonus stacks on the earned level. */
  const levelBonus = isOwnerUser(u) ? (u.level_bonus || 0) : 0;
  return { level: level + levelBonus, points, nextPoints: next, levelBonus };
}
function publicUser(u, extra = {}) {
  if (!u) return null;
  const { own, ...rest } = extra;
  return {
    id: u.id, name: u.name, username: u.username, owner: isOwnerUser(u), age: u.age, gender: u.gender,
    country: u.country, district: u.district, interests: u.interests, bio: u.bio || '',
    avatar: u.avatar, color: u.color, photo: u.photo || null, cover: coverOf(u),
    ...levelOf(u),
    stats: {
      chatSeconds: u.total_chat_seconds || 0,
      todayChatSeconds: u.today_chat_date === dhakaDateStr() ? (u.today_chat_seconds || 0) : 0,
      chats: u.chats_count || 0,
      giftsSent: u.gifts_sent || 0, giftsReceived: u.gifts_received || 0, bonusPoints: u.bonus_points || 0,
    },
    ...streakOf(u),
    ...rest,
  };
}
/* Own profile: public shape + counts only the owner of the account
   needs (invited friends for the achievement, friend total). */
async function ownUser(u) {
  if (!u) return null;
  if (isOwnerUser(u) && !u.owner_grant_done) {
    const granted = await store.grantOwnerOnce(u.id).catch(() => null);
    if (granted) u = granted;
  }
  const [invited, friendCount] = await Promise.all([
    store.invitedCount(u.id).catch(() => 0),
    store.friendCount(u.id).catch(() => 0),
  ]);
  return publicUser(u, { own: true, invited, friendCount });
}
const normalizePhone = (v) => {
  const p = String(v || '').replace(/[\s()-]/g, '');
  return /^\+?\d{7,15}$/.test(p) ? p : null;
};

/* ================= HTTP API ================= */
app.use((req, res, next) => {
  res.set({
    'X-Content-Type-Options': 'nosniff',
    'Referrer-Policy': 'strict-origin-when-cross-origin',
    'X-Frame-Options': 'SAMEORIGIN',
    'Permissions-Policy': 'camera=(self), microphone=(self), geolocation=()',
  });
  next();
});
app.use(express.json({ limit: '300kb' }));
/* The single-file page is ~400KB; gzip it once at boot (~5x smaller on
   mobile data) and let browsers revalidate cheaply with an ETag. */
const indexHtml = fs.readFileSync(path.join(__dirname, 'index.html'));
const indexGzip = zlib.gzipSync(indexHtml, { level: 9 });
const indexEtag = '"' + crypto.createHash('sha256').update(indexHtml).digest('hex').slice(0, 16) + '"';
app.get(['/', '/index.html'], (req, res) => {
  res.set({ 'Content-Type': 'text/html; charset=utf-8', ETag: indexEtag, 'Cache-Control': 'no-cache', Vary: 'Accept-Encoding' });
  if (req.headers['if-none-match'] === indexEtag) return res.status(304).end();
  if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) {
    res.set('Content-Encoding', 'gzip');
    return res.send(indexGzip);
  }
  res.send(indexHtml);
});
/* index:false — otherwise express.static serves public/index.html for '/'
   and the root copy is silently ignored, so the two copies can drift. */
app.use(express.static(path.join(__dirname, 'public'), { index: false, maxAge: '1h' }));
app.get('/og-image.jpg', (req, res) => res.set('Cache-Control', 'public, max-age=86400').sendFile(path.join(__dirname, 'og-image.jpg')));
/* PWA: installable on the phone home screen. The service worker is
   network-only (never caches), so an update can never get stuck
   behind an old cached page. */
app.get('/manifest.webmanifest', (req, res) => res.set('Cache-Control', 'public, max-age=86400').type('application/manifest+json').send(JSON.stringify({
  name: 'আড্ডা সেতু', short_name: 'আড্ডা সেতু', lang: 'bn',
  description: 'অচেনা মানুষের সঙ্গে ফ্রি ভিডিও ও টেক্সট আড্ডা। শুধু ১৮+ দের জন্য।',
  start_url: '/', scope: '/', display: 'standalone',
  background_color: '#120633', theme_color: '#120633',
  categories: ['social', 'entertainment'],
  icons: [
    { src: '/icon-192.png', sizes: '192x192', type: 'image/png', purpose: 'any' },
    { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'any' },
    { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'maskable' },
  ],
})));
app.get('/icon-192.png', (req, res) => res.set('Cache-Control', 'public, max-age=86400').sendFile(path.join(__dirname, 'icon-192.png')));
app.get('/icon-512.png', (req, res) => res.set('Cache-Control', 'public, max-age=86400').sendFile(path.join(__dirname, 'icon-512.png')));
app.get('/sw.js', (req, res) => res.set('Cache-Control', 'no-cache').type('application/javascript').send(
  "self.addEventListener('install',e=>{self.skipWaiting();});" +
  "self.addEventListener('activate',e=>{e.waitUntil((async()=>{const ks=await caches.keys();await Promise.all(ks.map(k=>caches.delete(k)));await self.clients.claim();})());});" +
  "self.addEventListener('fetch',e=>{e.respondWith(fetch(e.request));});"));
app.get('/robots.txt', (req, res) => res.type('text/plain').send('User-agent: *\nAllow: /\nSitemap: https://adda-setu.onrender.com/sitemap.xml\n'));
app.get('/sitemap.xml', (req, res) => res.type('application/xml').send('<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://adda-setu.onrender.com/</loc><changefreq>weekly</changefreq><priority>1.0</priority></url></urlset>'));
app.get('/health', (req, res) => res.json({ ok: true, online: io.engine.clientsCount, accounts: ACCOUNTS_ON, db: dbOk }));

const GOOGLE_ON = !!(process.env.GOOGLE_CLIENT_ID && process.env.GOOGLE_CLIENT_SECRET);
const FACEBOOK_ON = !!(process.env.FACEBOOK_APP_ID && process.env.FACEBOOK_APP_SECRET);
app.get('/api/config', (req, res) => res.json({ accounts: ACCOUNTS_ON, google: GOOGLE_ON && ACCOUNTS_ON, facebook: FACEBOOK_ON && ACCOUNTS_ON }));

/* ICE servers for WebRTC. STUN alone fails when both phones are behind strict
   NAT (common on mobile data) -> partner video stays black. TURN relay fixes it.
   Default: free Open Relay Project static-auth (public documented secret,
   time-limited HMAC credentials generated here). Override with own TURN via
   env TURN_URLS (comma separated) + TURN_USERNAME + TURN_CREDENTIAL, or set
   TURN_SECRET for a different static-auth secret. */
app.get('/api/ice-servers', (req, res) => {
  const iceServers = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun.relay.metered.ca:80' },
  ];
  if (process.env.TURN_USERNAME && process.env.TURN_CREDENTIAL) {
    const urls = (process.env.TURN_URLS || 'turn:global.relay.metered.ca:80,turn:global.relay.metered.ca:443,turns:global.relay.metered.ca:443?transport=tcp')
      .split(',').map(u => u.trim()).filter(Boolean);
    iceServers.push({ urls, username: process.env.TURN_USERNAME, credential: process.env.TURN_CREDENTIAL });
  } else {
    const expiry = Math.floor(Date.now() / 1000) + 12 * 3600;
    const username = expiry + ':addasetu';
    const credential = crypto.createHmac('sha1', process.env.TURN_SECRET || 'openrelayprojectsecret')
      .update(username).digest('base64');
    iceServers.push({
      urls: [
        'turn:staticauth.openrelay.metered.ca:80',
        'turn:staticauth.openrelay.metered.ca:443',
        'turn:staticauth.openrelay.metered.ca:443?transport=tcp',
        'turn:staticauth.openrelay.metered.ca:80?transport=tcp',
        'turns:staticauth.openrelay.metered.ca:443?transport=tcp',
      ],
      username, credential,
    });
  }
  res.set('Cache-Control', 'no-store');
  res.json({ iceServers });
});

function requireAccounts(req, res, next) {
  if (!ACCOUNTS_ON) return res.status(503).json({ error: 'coming-soon' });
  next();
}
function requireCsrf(req, res, next) {
  if (req.method !== 'GET' && req.headers['x-adda-request'] !== '1') return res.status(403).json({ error: 'csrf' });
  next();
}
async function currentUser(req) {
  if (!ACCOUNTS_ON) return null;
  const uid = verifySession(parseCookies(req).adda_session);
  if (!uid) return null;
  return store.userBy('id', uid).catch(() => null);
}
async function requireUser(req, res, next) {
  const u = await currentUser(req);
  if (!u) return res.status(401).json({ error: 'login' });
  req.user = u;
  next();
}
const api = express.Router();
api.use(requireAccounts, requireCsrf);
app.use('/api', api);

api.get('/me', async (req, res) => {
  const u = await currentUser(req);
  res.json({ user: await ownUser(u) });
});

/* Owner-only site হিসাব. Guest and every other account get 403. */
api.get('/owner/stats', async (req, res) => {
  const u = await currentUser(req);
  if (!isOwnerUser(u)) return res.status(403).json({ error: 'owner-only' });
  const today = dhakaDateStr();
  res.json({
    online: io.engine.clientsCount,
    accounts: await store.countUsers().catch(() => null),
    addasToday: addasToday.date === today ? addasToday.count : 0,
  });
});

api.post('/auth/signup', async (req, res) => {
  const phone = normalizePhone(req.body.phone);
  const password = String(req.body.password || '');
  if (rateLimited('signup:' + req.ip)) return res.status(429).json({ error: 'rate' });
  if (!phone) return res.status(400).json({ error: 'phone' });
  if (password.length < 6) return res.status(400).json({ error: 'password' });
  const profile = cleanAccountProfile(req.body);
  if (profile.error) return res.status(400).json({ error: profile.error });
  try {
    let user = await store.createUser({
      id: crypto.randomUUID(), phone, password_hash: hashPassword(password), ...profile,
    });
    const referral = await store.applyReferral(user.id, req.body.ref).catch(() => null);
    if (referral) user = (await store.userBy('id', user.id).catch(() => null)) || user;
    setSessionCookie(req, res, user.id);
    res.json({ user: await ownUser(user), referral });
  } catch (e) {
    if (e.code === '23505') return res.status(409).json({ error: String(e.constraint || e.message).includes('username') ? 'username-taken' : 'phone-taken' });
    console.error(e); res.status(500).json({ error: 'server' });
  }
});

api.post('/auth/login', async (req, res) => {
  const phone = normalizePhone(req.body.phone);
  if (rateLimited('login:' + req.ip + ':' + (phone || ''))) return res.status(429).json({ error: 'rate' });
  const user = phone ? await store.userBy('phone', phone).catch(() => null) : null;
  if (!user || !checkPassword(String(req.body.password || ''), user.password_hash)) {
    return res.status(401).json({ error: 'credentials' });
  }
  setSessionCookie(req, res, user.id);
  res.json({ user: await ownUser(user) });
});

api.post('/auth/logout', (req, res) => {
  res.setHeader('Set-Cookie', 'adda_session=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0');
  res.json({ ok: true });
});

api.put('/profile', requireUser, async (req, res) => {
  const profile = cleanAccountProfile(req.body, req.user);
  if (profile.error) return res.status(400).json({ error: profile.error });
  try {
    const user = await store.updateUser(req.user.id, profile);
    res.json({ user: await ownUser(user) });
  } catch (e) {
    if (e.code === '23505') return res.status(409).json({ error: 'username-taken' });
    console.error(e); res.status(500).json({ error: 'server' });
  }
});

/* ---- Friends ---- */
const onlineUsers = new Map(); // userId -> Set<socketId>
const isOnline = (uid) => onlineUsers.has(uid) && onlineUsers.get(uid).size > 0;

api.get('/users/search', requireUser, async (req, res) => {
  const q = cleanStr(req.query.q, 20).toLowerCase().replace(/^@/, '');
  if (q.length < 2) return res.json({ users: [] });
  const rows = await store.searchUsers(q, req.user.id);
  const blocked = new Set(await store.blockedIds(req.user.id));
  const mine = await store.friendshipsOf(req.user.id);
  const rel = new Map(mine.map((f) => [f.requester_id === req.user.id ? f.addressee_id : f.requester_id, f]));
  res.json({
    users: rows.filter((u) => !blocked.has(u.id)).map((u) => {
      const f = rel.get(u.id);
      return publicUser(u, {
        online: isOnline(u.id),
        relation: !f ? 'none' : f.status === 'accepted' ? 'friend' : f.requester_id === req.user.id ? 'outgoing' : 'incoming',
        friendshipId: f ? f.id : null,
      });
    }),
  });
});

api.get('/leaderboard', async (req, res) => {
  const rows = await store.leaderboard(20);
  res.json({ users: rows.map((u) => publicUser(u, { online: isOnline(u.id) })) });
});

api.get('/friends', requireUser, async (req, res) => {
  const rows = await store.friendshipsOf(req.user.id);
  const out = { friends: [], incoming: [], outgoing: [] };
  for (const f of rows) {
    const otherId = f.requester_id === req.user.id ? f.addressee_id : f.requester_id;
    const other = await store.userBy('id', otherId);
    if (!other) continue;
    const item = publicUser(other, { online: isOnline(otherId), friendshipId: f.id });
    if (f.status === 'accepted') out.friends.push(item);
    else if (f.addressee_id === req.user.id) out.incoming.push(item);
    else out.outgoing.push(item);
  }
  out.friends.sort((a, b) => (b.online - a.online) || a.name.localeCompare(b.name));
  res.json(out);
});

api.post('/friends/request', requireUser, async (req, res) => {
  let target = null;
  if (req.body.userId) target = await store.userBy('id', cleanStr(req.body.userId, 60));
  else if (req.body.username) target = await store.userBy('username', cleanStr(req.body.username, 20).toLowerCase().replace(/^@/, ''));
  if (!target) return res.status(404).json({ error: 'not-found' });
  if (target.id === req.user.id) return res.status(400).json({ error: 'self' });
  const blocked = new Set(await store.blockedIds(req.user.id));
  if (blocked.has(target.id)) return res.status(403).json({ error: 'blocked' });
  const existing = await store.friendshipBetween(req.user.id, target.id);
  if (existing) {
    if (existing.status === 'accepted') return res.json({ status: 'friend' });
    if (existing.addressee_id === req.user.id) { // they asked first: accept
      await store.setFriendshipStatus(existing.id, 'accepted');
      notifyUser(target.id, 'friend-accepted', publicUser(req.user));
      return res.json({ status: 'friend' });
    }
    return res.json({ status: 'outgoing' });
  }
  const f = await store.createFriendship(req.user.id, target.id);
  notifyUser(target.id, 'friend-request', publicUser(req.user, { friendshipId: f.id }));
  res.json({ status: 'outgoing', friendshipId: f.id });
});

api.post('/friends/:id/accept', requireUser, async (req, res) => {
  const f = await store.friendshipById(req.params.id);
  if (!f || f.addressee_id !== req.user.id) return res.status(404).json({ error: 'not-found' });
  await store.setFriendshipStatus(f.id, 'accepted');
  notifyUser(f.requester_id, 'friend-accepted', publicUser(req.user));
  res.json({ ok: true });
});

api.delete('/friends/:id', requireUser, async (req, res) => {
  const f = await store.friendshipById(req.params.id);
  if (!f || (f.requester_id !== req.user.id && f.addressee_id !== req.user.id)) return res.status(404).json({ error: 'not-found' });
  await store.deleteFriendship(f.id);
  res.json({ ok: true });
});

api.post('/block', requireUser, async (req, res) => {
  const target = await store.userBy('id', cleanStr(req.body.userId, 60));
  if (!target || target.id === req.user.id) return res.status(404).json({ error: 'not-found' });
  await store.addBlock(req.user.id, target.id);
  res.json({ ok: true });
});

/* ---- OAuth (Google / Facebook): active only when env keys are set ---- */
function oauthState(req, res) {
  const state = crypto.randomBytes(16).toString('hex');
  const secure = req.headers['x-forwarded-proto'] === 'https';
  res.setHeader('Set-Cookie', `adda_oauth_state=${state}; Path=/auth; HttpOnly; SameSite=Lax; Max-Age=600${secure ? '; Secure' : ''}`);
  return state;
}
function checkState(req) {
  const s = parseCookies(req).adda_oauth_state;
  return s && req.query.state && s === req.query.state;
}
const baseUrl = (req) => `${req.headers['x-forwarded-proto'] || req.protocol}://${req.headers.host}`;
async function uniqueUsername(base) {
  let name = String(base || 'adda').toLowerCase().replace(/[^a-z0-9_]/g, '').slice(0, 16) || 'adda';
  if (name.length < 3) name += '_user';
  let candidate = name;
  for (let i = 0; i < 50; i++) {
    if (!(await store.userBy('username', candidate))) return candidate;
    candidate = (name + Math.floor(Math.random() * 9000 + 100)).slice(0, 20);
  }
  return candidate;
}
function refCookie(req, res) {
  const ref = String(req.query.ref || '').trim().toLowerCase().replace(/^@/, '');
  if (/^[a-z0-9_]{3,20}$/.test(ref)) {
    const secure = req.headers['x-forwarded-proto'] === 'https';
    res.setHeader('Set-Cookie', `adda_ref=${ref}; Path=/auth; HttpOnly; SameSite=Lax; Max-Age=600${secure ? '; Secure' : ''}`);
  }
}
async function oauthLogin(req, res, provider, profile) {
  const field = provider === 'google' ? 'google_id' : 'facebook_id';
  let user = await store.userBy(field, profile.id);
  const isNew = !user;
  if (!user) {
    user = await store.createUser({
      id: crypto.randomUUID(), [field]: profile.id, email: profile.email || null,
      name: cleanStr(profile.name, 30) || 'Adda বন্ধু',
      username: await uniqueUsername((profile.email || profile.name || 'adda').split('@')[0]),
      age: null, avatar: '🍵', color: '#2c4f85',
    });
  }
  if (isNew) await store.applyReferral(user.id, parseCookies(req).adda_ref).catch(() => null);
  setSessionCookie(req, res, user.id);
  res.redirect('/?signedin=1');
}

app.get('/auth/google', requireAccounts, (req, res) => {
  if (!GOOGLE_ON) return res.redirect('/?auth=soon');
  refCookie(req, res);
  const params = new URLSearchParams({
    client_id: process.env.GOOGLE_CLIENT_ID,
    redirect_uri: baseUrl(req) + '/auth/google/callback',
    response_type: 'code', scope: 'openid email profile', state: oauthState(req, res),
  });
  res.redirect('https://accounts.google.com/o/oauth2/v2/auth?' + params);
});
app.get('/auth/google/callback', requireAccounts, async (req, res) => {
  try {
    if (!GOOGLE_ON || !checkState(req) || !req.query.code) return res.redirect('/?auth=error');
    const tokenRes = await fetch('https://oauth2.googleapis.com/token', {
      method: 'POST', headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        code: req.query.code, client_id: process.env.GOOGLE_CLIENT_ID,
        client_secret: process.env.GOOGLE_CLIENT_SECRET,
        redirect_uri: baseUrl(req) + '/auth/google/callback', grant_type: 'authorization_code',
      }),
    });
    const token = await tokenRes.json();
    if (!token.access_token) return res.redirect('/?auth=error');
    const info = await (await fetch('https://openidconnect.googleapis.com/v1/userinfo', {
      headers: { Authorization: 'Bearer ' + token.access_token },
    })).json();
    if (!info.sub) return res.redirect('/?auth=error');
    await oauthLogin(req, res, 'google', { id: info.sub, name: info.name, email: info.email });
  } catch (e) { console.error('Google OAuth:', e.message); res.redirect('/?auth=error'); }
});

app.get('/auth/facebook', requireAccounts, (req, res) => {
  if (!FACEBOOK_ON) return res.redirect('/?auth=soon');
  refCookie(req, res);
  const params = new URLSearchParams({
    client_id: process.env.FACEBOOK_APP_ID,
    redirect_uri: baseUrl(req) + '/auth/facebook/callback',
    response_type: 'code', scope: 'public_profile,email', state: oauthState(req, res),
  });
  res.redirect('https://www.facebook.com/v19.0/dialog/oauth?' + params);
});
app.get('/auth/facebook/callback', requireAccounts, async (req, res) => {
  try {
    if (!FACEBOOK_ON || !checkState(req) || !req.query.code) return res.redirect('/?auth=error');
    const params = new URLSearchParams({
      client_id: process.env.FACEBOOK_APP_ID, client_secret: process.env.FACEBOOK_APP_SECRET,
      redirect_uri: baseUrl(req) + '/auth/facebook/callback', code: req.query.code,
    });
    const token = await (await fetch('https://graph.facebook.com/v19.0/oauth/access_token?' + params)).json();
    if (!token.access_token) return res.redirect('/?auth=error');
    const info = await (await fetch('https://graph.facebook.com/me?fields=id,name,email&access_token=' + encodeURIComponent(token.access_token))).json();
    if (!info.id) return res.redirect('/?auth=error');
    await oauthLogin(req, res, 'facebook', { id: info.id, name: info.name, email: info.email });
  } catch (e) { console.error('Facebook OAuth:', e.message); res.redirect('/?auth=error'); }
});

/* ================= Matching / chat ================= */
// In-memory state only: resets on restart, single instance only.
const queue = [];            // { id, since } waiting for a match
const matchTimers = new Map();
const partner = new Map();   // socket id -> partner socket id
const pairSince = new Map(); // socket id -> match start ms
const pairUsers = new Map(); // socket id -> account userId (survives disconnect, for time হিসাব)
const MAX_ADDA_SECONDS = 4 * 60 * 60; // এক আড্ডায় সর্বোচ্চ ৪ ঘণ্টা গণনা, ভুয়া বাড়ানো যাবে না
const profiles = new Map();  // socket id -> profile
const blocked = new Map();   // socket id -> Set of blocked session ids
const disconnectTimers = new Map(); // socket id -> grace timer (reconnect window)
const reports = [];
/* Owner stats: matches started today (Asia/Dhaka). In-memory, resets
   on restart like the rest of the matching state. */
const addasToday = { date: dhakaDateStr(), count: 0 };
const GROUP_ROOMS = ['general', 'music', 'cinema', 'sports', 'study', 'fun'];
const groupRooms = new Map(GROUP_ROOMS.map((r) => [r, new Map()])); // room -> socketId -> profile
const GROUP_MAX = 8;
function groupMembers(room) {
  return [...groupRooms.get(room).entries()].map(([id, profile]) => ({ id, profile }));
}
function groupCounts() {
  const out = {};
  for (const [room, members] of groupRooms) out[room] = members.size;
  return out;
}

function cleanProfile(p) {
  if (!p || typeof p !== 'object') return null;
  const name = String(p.name || '').trim().slice(0, 30);
  const age = parseInt(p.age, 10);
  if (!name || !Number.isFinite(age) || age < 18 || age > 99) return null;
  return {
    name, age,
    category: ['general', 'music', 'cinema', 'sports', 'study', 'fun', 'travel'].includes(p.category) ? p.category : 'general',
    mood: ['happy', 'calm', 'excited', 'bored', 'sad', 'any'].includes(p.mood) ? p.mood : 'any',
    country: String(p.country || 'বাংলাদেশ').trim().slice(0, 40) || 'বাংলাদেশ',
    locPref: ['all', 'country', 'city'].includes(p.locPref) ? p.locPref : 'all',
    gender: ['male', 'female', 'other'].includes(p.gender) ? p.gender : 'other',
    district: String(p.district || '').trim().slice(0, 40),
    interests: String(p.interests || '').trim().slice(0, 120),
    avatar: String(p.avatar || '🙂').slice(0, 4),
    color: /^#[0-9a-fA-F]{6}$/.test(p.color || '') ? p.color : '#0e7490',
    bio: String(p.bio || '').trim().slice(0, 160),
    photo: validPhoto(p.photo) || null,
    userId: null, username: null, owner: false, cover: 'pink',
  };
}

function leaveQueue(id) {
  const i = queue.findIndex((q) => q.id === id);
  if (i !== -1) queue.splice(i, 1);
  const t = matchTimers.get(id);
  if (t) { clearTimeout(t); matchTimers.delete(id); }
}
function endPair(id, notify = true) {
  const other = partner.get(id);
  if (other) {
    partner.delete(id);
    partner.delete(other);
    const since = pairSince.get(id);
    pairSince.delete(id); pairSince.delete(other);
    const uidA = pairUsers.get(id), uidB = pairUsers.get(other);
    pairUsers.delete(id); pairUsers.delete(other);
    if (since && ACCOUNTS_ON) {
      /* Server-measured duration only, capped — the client cannot inflate it.
         Account ids were captured at match time, so a disconnect still
         credits the person who dropped. */
      const seconds = Math.min(MAX_ADDA_SECONDS, Math.floor((Date.now() - since) / 1000));
      if (seconds >= 5) {
        if (uidA) store.addStats(uidA, { seconds }).catch(() => {});
        if (uidB) store.addStats(uidB, { seconds }).catch(() => {});
      }
    }
    if (notify) io.to(other).emit('partner-left');
  }
  leaveQueue(id);
}
const norm = (v) => String(v || '').trim().toLowerCase();
function matchScore(a, b) {
  let score = 0;
  if (a.category === b.category) score += 4;
  if (a.mood && b.mood && a.mood !== 'any' && a.mood === b.mood) score += 4;
  const sameCountry = norm(a.country) === norm(b.country);
  const sameCity = sameCountry && norm(a.district) && norm(a.district) === norm(b.district);
  if (sameCity) score += 3;
  else if (sameCountry) score += 2;
  return { score, sameCountry, sameCity, sameCategory: a.category === b.category, sameMood: !a.mood || !b.mood || a.mood === 'any' || b.mood === 'any' || a.mood === b.mood };
}
function prefOk(p, m) {
  if (p.locPref === 'city') return m.sameCity;
  if (p.locPref === 'country') return m.sameCountry;
  return true;
}
function tryMatch(socket, allowAny = false) {
  for (let i = queue.length - 1; i >= 0; i--) {
    if ((!io.sockets.sockets.has(queue[i].id) && !disconnectTimers.has(queue[i].id)) || queue[i].id === socket.id) queue.splice(i, 1);
  }
  const me = profiles.get(socket.id);
  const myBlocked = blocked.get(socket.id) || new Set();
  const myBlockedAccounts = socket.data.blockedAccounts || new Set();
  const candidates = queue.filter((q) => {
    if (disconnectTimers.has(q.id)) return false;
    if (myBlocked.has(q.id) || (blocked.get(q.id) || new Set()).has(socket.id)) return false;
    const otherSocket = io.sockets.sockets.get(q.id);
    const otherUid = otherSocket && otherSocket.data.userId;
    if (otherUid && myBlockedAccounts.has(otherUid)) return false;
    if (socket.data.userId && otherSocket && (otherSocket.data.blockedAccounts || new Set()).has(socket.data.userId)) return false;
    return true;
  });
  let best = null;
  for (const q of candidates) {
    const other = profiles.get(q.id);
    if (!other) continue;
    const m = matchScore(me, other);
    const waited = Date.now() - q.since;
    const good = m.sameCategory && m.sameMood && prefOk(me, m) && prefOk(other, m);
    if (!good && !allowAny && waited < 6000) continue;
    if (!best || m.score > best.m.score) best = { q, m };
  }
  if (!best) {
    if (!queue.some((q) => q.id === socket.id)) {
      queue.push({ id: socket.id, since: Date.now() });
      const t = setTimeout(() => {
        matchTimers.delete(socket.id);
        if (queue.some((q) => q.id === socket.id) && !partner.has(socket.id)) tryMatch(socket, true);
      }, 6000);
      matchTimers.set(socket.id, t);
    }
    socket.emit('waiting');
    return;
  }
  const otherId = best.q.id;
  leaveQueue(otherId);
  leaveQueue(socket.id);
  partner.set(socket.id, otherId);
  partner.set(otherId, socket.id);
  { const today = dhakaDateStr();
    if (addasToday.date !== today) { addasToday.date = today; addasToday.count = 0; }
    addasToday.count += 1; }
  const startedAt = Date.now();
  pairSince.set(socket.id, startedAt);
  pairSince.set(otherId, startedAt);
  { const os0 = io.sockets.sockets.get(otherId);
    pairUsers.set(socket.id, socket.data.userId || null);
    pairUsers.set(otherId, (os0 && os0.data.userId) || null); }
  if (ACCOUNTS_ON) {
    const os = io.sockets.sockets.get(otherId);
    for (const s of [socket, os]) {
      if (s && s.data.userId) {
        store.addStats(s.data.userId, { chats: 1 }).catch(() => {});
        store.touchStreak(s.data.userId)
          .then((st) => { if (st) s.emit('streak', st); })
          .catch(() => {});
        if (s.data.isOwner) {
          store.touchOwnerDaily(s.data.userId)
            .then((u) => { if (u) { const lv = levelOf(u); s.emit('owner-bonus', { level: lv.level, points: lv.points, levelBonus: lv.levelBonus }); } })
            .catch(() => {});
        }
      }
    }
  }
  io.to(otherId).emit('matched', { profile: profiles.get(socket.id), initiator: true, startedAt });
  socket.emit('matched', { profile: profiles.get(otherId), initiator: false, startedAt });
}

function leaveGroup(socket) {
  const room = socket.data.groupRoom;
  if (!room) return;
  socket.data.groupRoom = null;
  groupRooms.get(room).delete(socket.id);
  socket.leave('group:' + room);
  io.to('group:' + room).emit('group-member-left', { id: socket.id });
  io.emit('group-counts', groupCounts());
}
function notifyUser(userId, event, data) {
  const set = onlineUsers.get(userId);
  if (set) for (const sid of set) io.to(sid).emit(event, data);
}
async function notifyPresence(userId, online) {
  if (!ACCOUNTS_ON) return;
  try {
    const rows = await store.friendshipsOf(userId);
    const meRow = online ? await store.userBy('id', userId).catch(() => null) : null;
    for (const f of rows) {
      if (f.status !== 'accepted') continue;
      const other = f.requester_id === userId ? f.addressee_id : f.requester_id;
      notifyUser(other, 'friend-presence', { userId, online, name: meRow ? meRow.name : null, owner: meRow ? isOwnerUser(meRow) : false });
    }
  } catch (e) { /* presence is best-effort */ }
}

/* Per-socket flood guard: without it one client can spam chat/images/gifts
   and relay megabytes through the free Render instance. Limits are far
   above normal human use (signalling allows many ICE candidates). */
function floodOk(socket, key, max, windowMs) {
  const now = Date.now();
  socket.data.flood = socket.data.flood || {};
  const list = (socket.data.flood[key] || []).filter((t) => now - t < windowMs);
  if (list.length >= max) { socket.data.flood[key] = list; return false; }
  list.push(now);
  socket.data.flood[key] = list;
  return true;
}

/* কথা শুরু করার প্রশ্ন: হালকা, মজার, ব্যক্তিগত নয়। Server থেকে যায়
   যাতে কেউ নিজের লেখা system message সাজিয়ে পাঠাতে না পারে। */
const ICEBREAKERS = [
  'তোমার প্রিয় চায়ের দোকানের গল্প কী?',
  'বৃষ্টি নামলে প্রথমে কী করতে ইচ্ছা করে?',
  'ছোটবেলার কোন খেলায় তুমি সেরা ছিলে?',
  'শেষ কোন সিনেমা দেখে হেসেছো খুব?',
  'ক্রিকেট ম্যাচে কার ব্যাটিং দেখতে ভালো লাগে?',
  'তোমার এলাকার সেরা খাবার কোনটা?',
  'সকালে উঠে চা, নাকি আগে মোবাইল?',
  'বন্ধুদের আড্ডায় তুমি কোন ভূমিকায় থাকো?',
  'কোন গান শুনলে মন ভালো হয়ে যায়?',
  'গ্রামে গেলে কোন জায়গাটায় আগে যাও?',
  'শীতের পিঠা, নাকি গরম গরম সিঙ্গারা?',
  'ঢাকার জ্যামে বসে কী ভাবো?',
  'তোমার প্রিয় ঋতু কোনটা?',
  'রিকশা ভ্রমণের মজার স্মৃতি আছে?',
  'স্কুলের কোন স্যার/ম্যাডামকে এখনো মনে পড়ে?',
  'ছুটি পেলে কোথায় ঘুরতে যাবে?',
  'মায়ের হাতের কোন রান্না সেরা?',
  'পোষা বিড়াল, নাকি পোষা কুকুর?',
  'ঈদের সকালে প্রথম কাজ কী তোমার?',
  'কোন বই পড়ে শেষ করতে পারোনি?',
  'সন্ধ্যার আড্ডা কোথায় জমে বেশি?',
  'তোমার শহরের কোন জিনিসটা গর্বের?',
  'মেঘলা দিনে ঘুম, নাকি আড্ডা?',
  'আজকের দিনের সবচেয়ে ভালো মুহূর্ত কোনটা?',
];

io.on('connection', async (socket) => {
  const grace = disconnectTimers.get(socket.id);
  if (grace) { clearTimeout(grace); disconnectTimers.delete(socket.id); }
  socket.emit('session', { recovered: !!socket.recovered });
  socket.emit('online', io.engine.clientsCount);
  socket.broadcast.emit('online', io.engine.clientsCount);
  socket.data.userId = null;
  socket.data.blockedAccounts = new Set();
  /* Socket login is async; a fast 'join' must not race ahead of it and
     lose the account identity (owner badge, cover, time হিসাব). */
  socket.data.ensureUser = async () => {
    if (socket.data.userId || !ACCOUNTS_ON) return;
    const uid = verifySession(parseCookies(socket.request).adda_session);
    if (!uid) return;
    const user = await store.userBy('id', uid).catch(() => null);
    if (!user || socket.data.userId) return;
    socket.data.userId = user.id;
    socket.data.account = user;
    socket.data.isOwner = isOwnerUser(user);
    if (!onlineUsers.has(user.id)) onlineUsers.set(user.id, new Set());
    const wasOffline = onlineUsers.get(user.id).size === 0;
    onlineUsers.get(user.id).add(socket.id);
    socket.data.blockedAccounts = new Set(await store.blockedIds(user.id).catch(() => []));
    if (isOwnerUser(user) && !user.owner_grant_done) {
      const granted = await store.grantOwnerOnce(user.id).catch(() => null);
      if (granted) socket.data.account = granted;
    }
    if (wasOffline) notifyPresence(user.id, true);
  };
  await socket.data.ensureUser();

  socket.on('join', async (raw) => {
    if (!floodOk(socket, 'join', 20, 60000)) return;
    await socket.data.ensureUser();
    let profile = cleanProfile(raw);
    // Signed-in users: identity comes from the account, not the client.
    if (socket.data.userId) {
      const user = await store.userBy('id', socket.data.userId).catch(() => null);
      if (user && user.age >= 18) {
        profile = cleanProfile({
          ...raw, name: user.name, age: user.age, gender: user.gender,
          country: user.country || (raw && raw.country), district: user.district,
          interests: user.interests, avatar: user.avatar, color: user.color,
          bio: user.bio, photo: user.photo,
        });
        if (profile) {
          const lv = levelOf(user);
          profile.userId = user.id; profile.username = user.username;
          profile.level = lv.level; profile.points = lv.points;
          profile.streak = streakOf(user).streak;
          profile.chats = user.chats_count || 0;
          profile.cover = coverOf(user);
          profile.chatSeconds = user.total_chat_seconds || 0;
          profile.owner = isOwnerUser(user);
        }
      }
    }
    if (!profile) return socket.emit('join-error', 'নাম দিন এবং বয়স ১৮ বা তার বেশি হতে হবে।');
    /* Same person back on a fresh socket while their old pair is in the
       reconnect grace window: release the old pair so both can re-match. */
    for (const heldId of [...disconnectTimers.keys()]) {
      const held = profiles.get(heldId);
      if (heldId !== socket.id && held && held.name === profile.name && held.age === profile.age) {
        clearTimeout(disconnectTimers.get(heldId));
        disconnectTimers.delete(heldId);
        endPair(heldId);
        profiles.delete(heldId);
        blocked.delete(heldId);
      }
    }
    profiles.set(socket.id, profile);
    endPair(socket.id);
    tryMatch(socket);
  });

  socket.on('next', () => {
    if (!floodOk(socket, 'next', 30, 60000)) return;
    if (!profiles.has(socket.id)) return;
    endPair(socket.id);
    tryMatch(socket);
  });
  socket.on('stop', () => endPair(socket.id));
  socket.on('chat', (data) => {
    if (!floodOk(socket, 'chat', 40, 10000)) return;
    const other = partner.get(socket.id);
    const raw = data && typeof data === 'object' ? data.text : data;
    const msg = String(raw || '').trim().slice(0, 500);
    const id = data && typeof data === 'object' && /^[a-z0-9_]{1,40}$/i.test(String(data.id || '')) ? String(data.id) : null;
    if (other && msg) io.to(other).emit('chat', id ? { id, text: msg } : msg);
  });
  socket.on('reaction', (data) => {
    if (!floodOk(socket, 'reaction', 30, 10000)) return;
    const other = partner.get(socket.id);
    if (!other || !data || typeof data !== 'object') return;
    if (!['❤️', '😂', '👍'].includes(data.emoji)) return;
    if (!/^[a-z0-9_]{1,40}$/i.test(String(data.msgId || ''))) return;
    io.to(other).emit('reaction', { msgId: String(data.msgId), emoji: data.emoji });
  });
  socket.on('icebreaker', () => {
    if (!floodOk(socket, 'icebreaker', 10, 60000)) return;
    const other = partner.get(socket.id);
    if (!other) return;
    let q = ICEBREAKERS[Math.floor(Math.random() * ICEBREAKERS.length)];
    if (q === socket.data.lastIce) q = ICEBREAKERS[(ICEBREAKERS.indexOf(q) + 1) % ICEBREAKERS.length];
    socket.data.lastIce = q;
    socket.emit('icebreaker', { q });
    io.to(other).emit('icebreaker', { q });
  });
  socket.on('gift', (gift) => {
    /* Owner facility: no gift rate limit. Everyone else keeps 30/10s. */
    if (!socket.data.isOwner && !floodOk(socket, 'gift', 30, 10000)) return;
    const other = partner.get(socket.id);
    const allowed = ['tea', 'flower', 'heart', 'star', 'cake', 'rocket'];
    if (!other || !allowed.includes(gift)) return;
    io.to(other).emit('gift', gift);
    if (ACCOUNTS_ON) {
      if (socket.data.userId) store.addStats(socket.data.userId, { giftsSent: 1 }).catch(() => {});
      const os = io.sockets.sockets.get(other);
      if (os && os.data.userId) store.addStats(os.data.userId, { giftsReceived: 1 }).catch(() => {});
    }
  });
  socket.on('typing', () => {
    if (!floodOk(socket, 'typing', 40, 10000)) return;
    const other = partner.get(socket.id);
    if (other) io.to(other).emit('typing');
  });
  socket.on('signal', (data) => {
    if (!floodOk(socket, 'signal', 300, 60000)) return;
    const other = partner.get(socket.id);
    if (other && data && typeof data === 'object') io.to(other).emit('signal', data);
  });
  socket.on('chat-image', (data) => {
    if (!floodOk(socket, 'image', 8, 60000)) return;
    const other = partner.get(socket.id);
    if (!other || typeof data !== 'string') return;
    if (!/^data:image\/jpeg;base64,[A-Za-z0-9+/=]+$/.test(data) || data.length > 700000) return;
    io.to(other).emit('chat-image', data);
  });
  socket.on('group-counts', () => socket.emit('group-counts', groupCounts()));
  socket.on('group-join', async (raw) => {
    if (!floodOk(socket, 'group-join', 20, 60000)) return;
    await socket.data.ensureUser();
    const room = raw && GROUP_ROOMS.includes(raw.room) ? raw.room : null;
    if (!room) return socket.emit('group-error', 'room');
    let profile = cleanProfile(raw.profile || raw);
    if (socket.data.userId) {
      const user = await store.userBy('id', socket.data.userId).catch(() => null);
      if (user && user.age >= 18) {
        profile = cleanProfile({ ...(raw.profile || {}), name: user.name, age: user.age, gender: user.gender,
          country: user.country, district: user.district, interests: user.interests,
          avatar: user.avatar, color: user.color, bio: user.bio, photo: user.photo });
        if (profile) {
          const lv = levelOf(user);
          profile.userId = user.id; profile.username = user.username;
          profile.level = lv.level; profile.points = lv.points;
          profile.streak = streakOf(user).streak;
          profile.chats = user.chats_count || 0;
          profile.cover = coverOf(user);
          profile.chatSeconds = user.total_chat_seconds || 0;
          profile.owner = isOwnerUser(user);
        }
      }
    }
    if (!profile) return socket.emit('group-error', 'profile');
    // leave any previous room / pair
    leaveGroup(socket);
    endPair(socket.id);
    const members = groupRooms.get(room);
    if (members.size >= GROUP_MAX) return socket.emit('group-error', 'full');
    socket.data.groupRoom = room;
    socket.join('group:' + room);
    const existing = groupMembers(room);
    members.set(socket.id, profile);
    socket.emit('group-joined', { room, members: existing, me: profile });
    socket.to('group:' + room).emit('group-member-joined', { id: socket.id, profile });
    io.emit('group-counts', groupCounts());
  });
  socket.on('group-chat', (text) => {
    if (!floodOk(socket, 'group-chat', 40, 10000)) return;
    const room = socket.data.groupRoom;
    const msg = String(text || '').trim().slice(0, 500);
    if (!room || !msg) return;
    socket.to('group:' + room).emit('group-chat', { id: socket.id, text: msg });
  });
  socket.on('group-image', (data) => {
    if (!floodOk(socket, 'group-image', 8, 60000)) return;
    const room = socket.data.groupRoom;
    if (!room || typeof data !== 'string') return;
    if (!/^data:image\/jpeg;base64,[A-Za-z0-9+/=]+$/.test(data) || data.length > 700000) return;
    socket.to('group:' + room).emit('group-image', { id: socket.id, image: data });
  });
  socket.on('group-signal', ({ to, data } = {}) => {
    if (!floodOk(socket, 'group-signal', 600, 60000)) return;
    const room = socket.data.groupRoom;
    if (!room || !to || !groupRooms.get(room).has(to)) return;
    io.to(to).emit('group-signal', { from: socket.id, data });
  });
  socket.on('group-leave', () => leaveGroup(socket));
  socket.on('report', async (reason) => {
    if (!floodOk(socket, 'report', 10, 60000)) return;
    const other = partner.get(socket.id);
    if (other) {
      const entry = { from: socket.id, against: other, reason: String(reason || '').slice(0, 200), at: new Date().toISOString() };
      reports.push(entry);
      if (reports.length > 200) reports.splice(0, reports.length - 200);
      console.log('Report:', entry);
      if (ACCOUNTS_ON) {
        const otherSocket = io.sockets.sockets.get(other);
        store.addReport(socket.data.userId, otherSocket ? otherSocket.data.userId : null, entry.reason).catch(() => {});
      }
    }
    socket.emit('reported');
  });
  socket.on('block', async () => {
    const other = partner.get(socket.id);
    if (other) {
      if (!blocked.has(socket.id)) blocked.set(socket.id, new Set());
      blocked.get(socket.id).add(other);
      const otherSocket = io.sockets.sockets.get(other);
      if (ACCOUNTS_ON && socket.data.userId && otherSocket && otherSocket.data.userId) {
        socket.data.blockedAccounts.add(otherSocket.data.userId);
        store.addBlock(socket.data.userId, otherSocket.data.userId).catch(() => {});
      }
    }
    endPair(socket.id);
    if (profiles.has(socket.id)) tryMatch(socket);
  });
  socket.on('disconnect', () => {
    socket.broadcast.emit('online', io.engine.clientsCount);
    /* Grace window: a phone network blip should not kill the pair. If the
       socket recovers (same id) within 20s, pair/profile stay intact and the
       clients renegotiate video. Otherwise clean up and notify partner. */
    const other = partner.get(socket.id);
    if (other) io.to(other).emit('partner-reconnecting');
    const timer = setTimeout(() => {
      disconnectTimers.delete(socket.id);
      if (io.sockets.sockets.has(socket.id)) return;
      leaveGroup(socket);
      endPair(socket.id);
      profiles.delete(socket.id);
      blocked.delete(socket.id);
      if (socket.data.userId) {
        const set = onlineUsers.get(socket.data.userId);
        if (set) {
          set.delete(socket.id);
          if (set.size === 0) { onlineUsers.delete(socket.data.userId); notifyPresence(socket.data.userId, false); }
        }
      }
    }, 20000);
    if (timer.unref) timer.unref();
    disconnectTimers.set(socket.id, timer);
  });
});

/* Clean JSON errors instead of Express' default HTML error page. */
app.use('/api', (req, res) => res.status(404).json({ error: 'not-found' }));
app.use((err, req, res, next) => {
  if (err && (err.type === 'entity.parse.failed' || err.type === 'entity.too.large')) {
    return res.status(err.status || 400).json({ error: 'bad-request' });
  }
  console.error(err);
  res.status(500).json({ error: 'server' });
});

dbReady.finally(() => server.listen(PORT, () => console.log(`Adda Setu running on port ${PORT} (accounts: ${ACCOUNTS_ON ? 'on' : 'guest mode'})`)));
