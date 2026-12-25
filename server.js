const express = require('express');
const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const bcrypt = require('bcryptjs');

let Pool = null;
try { Pool = require('pg').Pool; } catch (_) { /* pg chưa cài: chạy chế độ bộ nhớ */ }

const app = express();
app.disable('x-powered-by');
app.set('trust proxy', 1); // Railway đứng trước máy chủ: lấy đúng IP người dùng và biết đang chạy https
// Lỗi lẻ ở 1 yêu cầu không được làm sập cả máy chủ
process.on('unhandledRejection', (e) => console.error('Lỗi chưa xử lý:', e && e.stack || e));
const PORT = process.env.PORT || 3000;

// Khóa cục dữ liệu ứng dụng (phải trùng với DB_KEY trong index.html)
const DB_KEY = process.env.APP_DB_KEY || 'QLCP_HANDOVER_BETA_03_DB';
const SESSION_TTL_MS = 7 * 24 * 60 * 60 * 1000; // 7 ngày
const COOKIE = 'gnhs_sid';

// ====================================================================
// 0. TẦNG LƯU TRỮ: có DATABASE_URL -> PostgreSQL; không có -> bộ nhớ (chỉ để chạy thử cục bộ)
// ====================================================================
function makePgStore(url) {
  const pool = new Pool({
    connectionString: url,
    ssl: url.includes('railway.internal') ? false : { rejectUnauthorized: false }
  });
  let ready = null;
  function init() {
    if (!ready) {
      ready = (async () => {
        await pool.query(`CREATE TABLE IF NOT EXISTS app_storage (key TEXT PRIMARY KEY, value TEXT, updated_at TIMESTAMPTZ DEFAULT NOW());`);
        await pool.query(`CREATE TABLE IF NOT EXISTS app_files (key TEXT PRIMARY KEY, name TEXT, mime_type TEXT, size INTEGER, data BYTEA, updated_at TIMESTAMPTZ DEFAULT NOW());`);
        await pool.query(`CREATE TABLE IF NOT EXISTS app_sessions (token TEXT PRIMARY KEY, actor TEXT, expires_at TIMESTAMPTZ);`);
      })().catch((e) => { ready = null; throw e; });
    }
    return ready;
  }
  return {
    kind: 'pg',
    init,
    async getKV(key) {
      const r = await pool.query('SELECT value, updated_at FROM app_storage WHERE key=$1', [key]);
      return r.rows[0] ? { value: r.rows[0].value, updated_at: r.rows[0].updated_at.toISOString() } : null;
    },
    async setKV(key, value) {
      const r = await pool.query(
        `INSERT INTO app_storage (key,value,updated_at) VALUES ($1,$2,NOW())
         ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=NOW() RETURNING updated_at`,
        [key, value]);
      return r.rows[0].updated_at.toISOString();
    },
    async setKV2(k1, v1, k2, v2) {
      const r = await pool.query(
        `INSERT INTO app_storage (key,value,updated_at) VALUES ($1,$2,NOW()),($3,$4,NOW())
         ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=NOW() RETURNING updated_at`, [k1, v1, k2, v2]);
      return r.rows[0].updated_at.toISOString();
    },
    async getFile(key) {
      const r = await pool.query('SELECT name,mime_type,data FROM app_files WHERE key=$1', [key]);
      return r.rows[0] || null;
    },
    async setFile(key, name, mime, size, data) {
      await pool.query(
        `INSERT INTO app_files (key,name,mime_type,size,data,updated_at) VALUES ($1,$2,$3,$4,$5,NOW())
         ON CONFLICT (key) DO UPDATE SET name=EXCLUDED.name,mime_type=EXCLUDED.mime_type,size=EXCLUDED.size,data=EXCLUDED.data,updated_at=NOW()`,
        [key, name, mime, size, data]);
    },
    async delFile(key) { await pool.query('DELETE FROM app_files WHERE key=$1', [key]); },
    async delChatFile(key) { await pool.query("DELETE FROM app_files WHERE key=$1 OR key LIKE $1 || '.%'", [key]); }, // cả các khúc sau
    async fileOwner(key) { const r = await pool.query('SELECT name FROM app_files WHERE key=$1', [key]); return r.rows[0] ? r.rows[0].name : null; },
    async listFiles() { return (await pool.query("SELECT key, octet_length(data) AS size FROM app_files WHERE key NOT LIKE 'chat.%' ORDER BY key")).rows.map((r) => ({ key: r.key, size: Number(r.size) || 0 })); }, // không gồm ảnh trong tin nhắn (không sao lưu)
    async listChatFiles() { return (await pool.query("SELECT key, name AS owner FROM app_files WHERE key LIKE 'chat.%'")).rows; },
    async getSession(token) {
      const r = await pool.query('SELECT actor,expires_at FROM app_sessions WHERE token=$1', [token]);
      if (!r.rows[0]) return null;
      if (new Date(r.rows[0].expires_at).getTime() < Date.now()) { await this.delSession(token); return null; }
      try { return JSON.parse(r.rows[0].actor); } catch (_) { return null; }
    },
    async setSession(token, actor, expires) {
      await pool.query(
        `INSERT INTO app_sessions (token,actor,expires_at) VALUES ($1,$2,$3)
         ON CONFLICT (token) DO UPDATE SET actor=EXCLUDED.actor, expires_at=EXCLUDED.expires_at`,
        [token, JSON.stringify(actor), new Date(expires)]);
    },
    async delSession(token) { await pool.query('DELETE FROM app_sessions WHERE token=$1', [token]); }
  };
}

function makeMemStore() {
  const kv = new Map(), files = new Map(), sess = new Map();
  return {
    kind: 'mem',
    async init() {},
    async getKV(k) { return kv.has(k) ? { value: kv.get(k).value, updated_at: kv.get(k).t } : null; },
    async setKV(k, v) { const t = new Date().toISOString(); kv.set(k, { value: v, t }); return t; },
    async setKV2(k1, v1, k2, v2) { await this.setKV(k1, v1); return this.setKV(k2, v2); },
    async getFile(k) { return files.get(k) || null; },
    async setFile(k, name, mime, size, data) { files.set(k, { name, mime_type: mime, size, data }); },
    async delFile(k) { files.delete(k); },
    async delChatFile(k) { for (const x of [...files.keys()]) if (x === k || x.startsWith(k + '.')) files.delete(x); },
    async fileOwner(k) { const f = files.get(k); return f ? f.name : null; },
    async listFiles() { return [...files].filter(([k]) => !k.startsWith('chat.')).map(([key, f]) => ({ key, size: f.size })); },
    async listChatFiles() { return [...files].filter(([k]) => k.startsWith('chat.')).map(([key, f]) => ({ key, owner: f.name })); },
    async getSession(t) { const s = sess.get(t); if (!s) return null; if (s.exp < Date.now()) { sess.delete(t); return null; } return s.actor; },
    async setSession(t, actor, exp) { sess.set(t, { actor, exp: new Date(exp).getTime() }); },
    async delSession(t) { sess.delete(t); }
  };
}

const DATABASE_URL = process.env.DATABASE_URL;
const store = (DATABASE_URL && Pool) ? makePgStore(DATABASE_URL) : makeMemStore();
if (store.kind === 'mem') console.warn('CẢNH BÁO: Không có DATABASE_URL (hoặc chưa cài pg) — đang dùng bộ nhớ tạm, dữ liệu mất khi khởi động lại. Chỉ dùng để chạy thử.');

// ====================================================================
// 1. TIỆN ÍCH CHUNG
// ====================================================================
const clone = (o) => JSON.parse(JSON.stringify(o));
const lc = (s) => String(s || '').trim().toLowerCase();
const isHashed = (s) => typeof s === 'string' && /^\$2[aby]\$/.test(s);
function parseCookies(req) {
  const out = {};
  (req.headers.cookie || '').split(';').forEach((p) => {
    const i = p.indexOf('='); if (i < 0) return;
    const v = p.slice(i + 1).trim();
    try { out[p.slice(0, i).trim()] = decodeURIComponent(v); } catch (_) { out[p.slice(0, i).trim()] = v; } // cookie hỏng: bỏ qua, không báo lỗi
  });
  return out;
}

function normDB(db) {
  if (!db || typeof db !== 'object') db = { boards: [], users: [], contractors: [], records: [], chats: { msgs: [], reads: {}, groups: [] }, logs: [], nextId: 1000 };
  if (!db.chats || typeof db.chats !== 'object') db.chats = { msgs: [], reads: {}, groups: [] };
  if (!Array.isArray(db.chats.msgs)) db.chats.msgs = [];
  if (!db.chats.reads || typeof db.chats.reads !== 'object') db.chats.reads = {};
  if (!Array.isArray(db.chats.groups)) db.chats.groups = [];
  // packages = Đấu thầu, settlements = Thanh quyết toán, gencons = Tổng thầu (thêm ở bản 0.8.10)
  // drawings = Bản vẽ phát hành (Sổ tiếp nhận + nhật ký phát hành, Hành chính nhập từ Excel)
  ['users', 'contractors', 'records', 'boards', 'archives', 'audit', 'packages', 'settlements', 'gencons', 'investors', 'drawings'].forEach((k) => { if (!Array.isArray(db[k])) db[k] = []; });
  if (!Number.isFinite(Number(db.seq))) db.seq = 0;
  // Hồ sơ cũ chưa ghi người nộp phía Nhà thầu: lấy theo dòng lịch sử đầu tiên "Họ tên [@tên đăng nhập]"
  for (const r of db.records) if (r && r.person_id === undefined) {
    const un = /\[@([^\]\s]+)\]$/.exec(String((Array.isArray(r.history) && r.history[0] && r.history[0].actor) || ''));
    const c = un && db.contractors.find((x) => x && x.company === r.contractor && Number(x.board_id) === Number(r.board_id)), p = c && (c.people || []).find((x) => x && lc(x.username) === lc(un[1]));
    r.person_id = p ? Number(p.id) : null;
  }
  return db;
}
async function loadDB() {
  const row = await store.getKV(DB_KEY);
  let db;
  if (row && row.value) { try { db = JSON.parse(row.value); } catch (_) { db = null; } }
  db = normDB(db);
  indexDB(db);
  return db;
}

// Chỉ mục nhẹ trong bộ nhớ: tài khoản (còn / khóa / vai trò / Ban / dấu mật khẩu) và file đính kèm thuộc tài liệu nào
const IDX = { at: 0, acct: new Map(), files: new Map(), own: new Map(), rec: new Map() }; // rec: mã file của Hồ sơ → các Hồ sơ đang dùng
// // own: Hồ sơ → cá nhân Nhà thầu đã nộp
const pwMark = (h) => crypto.createHash('sha256').update(String(h || '')).digest('hex').slice(0, 16);
function indexDB(db) {
  const acct = new Map(), files = new Map();
  for (const u of db.users) if (u && u.id != null) acct.set('u:' + u.id, { role: u.role, board: u.board_id == null ? null : Number(u.board_id), locked: u.status === 'locked', pv: pwMark(u.password), name: u.name || u.username || '', hidden: !!u.hidden });
  for (const c of db.contractors) if (c && c.id != null) {
    acct.set('c:' + c.id, { role: 'contractor', board: Number(c.board_id), locked: c.status === 'locked', pv: pwMark(c.password), name: c.company || c.name || '', company: c.company });
    for (const p of Array.isArray(c.people) ? c.people : []) if (p && p.id != null) acct.set('p:' + p.id, { role: 'contractor', cid: Number(c.id), board: Number(c.board_id), locked: c.status === 'locked' || !personOn(p), pv: p.password ? pwMark(p.password) : '', name: p.name || '', username: p.username || '', company: c.company });
  }
  for (const d of db.archives) {
    if (!d) continue;
    const ref = { board: Number(d.board_id), contractor: d.contractor, internal: d.scope === 'internal', rec: Number(d.record_id) || 0 };
    const add = (k) => { if (k) { const key = String(k); if (!files.has(key)) files.set(key, []); files.get(key).push(ref); } };
    if (d.pdf) add(d.pdf.key);
    if (Array.isArray(d.images)) d.images.forEach((i) => i && add(i.key));
  }
  const rec = new Map();
  for (const r of db.records) for (const k of recKeys(r)) { if (!rec.has(k)) rec.set(k, []); rec.get(k).push({ board_id: r.board_id, contractor: r.contractor, scope: r.scope, person_id: r.person_id }); }
  IDX.rec = rec; IDX.acct = acct; IDX.files = files; IDX.own = new Map(db.records.filter((r) => r && r.person_id).map((r) => [Number(r.id), Number(r.person_id)])); IDX.at = Date.now();
}
async function freshIndex() { if (Date.now() - IDX.at > 10 * 1000) await loadDB(); }

// Khóa ghi: các lệnh ghi chạy lần lượt (2 người lưu cùng lúc không đè mất dữ liệu của nhau)
let lockChain = Promise.resolve();
function withLock(fn) { const run = lockChain.then(fn, fn); lockChain = run.catch(() => {}); return run; }

// Cấp mã (id) theo khối riêng cho từng lần tải → 2 người tạo mục mới cùng lúc không bị trùng mã
const ID_KEY = DB_KEY + ':next_id';
const ID_BLOCK = 100000;
function maxIdOf(db) {
  let m = 0;
  Object.keys(db).forEach((k) => { if (Array.isArray(db[k])) db[k].forEach((x) => { const n = x && Number(x.id); if (Number.isFinite(n) && n > m && n < 1e14) m = n; }); });
  return m;
}
async function reserveIds(db, n) { // gọi bên trong withLock
  const row = await store.getKV(ID_KEY);
  const cur = row ? Number(row.value) || 0 : 0;
  const start = Math.max(cur, Number(db.nextId) || 0, maxIdOf(db) + 1, 1000);
  await store.setKV(ID_KEY, String(start + n));
  return start;
}
async function saveDB(db, e2e) { // e2e: lưu kèm khóa tin nhắn trong cùng một lệnh
  const v = JSON.stringify(db), t = e2e ? await store.setKV2(DB_KEY, v, E2E_KEY, JSON.stringify(e2e)) : await store.setKV(DB_KEY, v);
  indexDB(db); return t;
}

// Băm mọi mật khẩu đang để trần (chạy 1 lần lúc khởi động, và sau mọi lần ghi có mật khẩu mới)
async function hashPlainPasswords(db) {
  let changed = false;
  for (const u of db.users) if (u && u.password && !isHashed(u.password)) { u.password = await bcrypt.hash(String(u.password), 10); changed = true; }
  for (const c of db.contractors) for (const p of (c && Array.isArray(c.people) ? c.people : [])) if (p && p.password && !isHashed(p.password)) { p.password = await bcrypt.hash(String(p.password), 10); changed = true; }
  for (const c of db.contractors) if (c && c.password && !isHashed(c.password)) { c.password = await bcrypt.hash(String(c.password), 10); changed = true; }
  return changed;
}

// ====================================================================
// 2. PHIÊN ĐĂNG NHẬP
// ====================================================================
const isHttps = (req) => !!(req && req.secure) || process.env.NODE_ENV === 'production';
// Chỉ lưu các trường cần thiết của phiên. pv = dấu của mật khẩu lúc đăng nhập: đổi mật khẩu → mọi phiên cũ hết hiệu lực
const sessOf = (a) => (a.type === 'contractor'
  ? { type: 'contractor', contractorId: a.contractorId, boardId: a.boardId, actorId: a.actorId != null ? a.actorId : null, pv: a.pv, mc: !!a.mc }
  : { type: 'staff', userId: a.userId, role: a.role, boardId: a.boardId, pv: a.pv, mc: !!a.mc });
async function newSession(req, res, actor) {
  const token = crypto.randomBytes(32).toString('hex');
  await store.setSession(token, sessOf(actor), Date.now() + SESSION_TTL_MS);
  res.setHeader('Set-Cookie', `${COOKIE}=${token}; HttpOnly; Path=/; Max-Age=${SESSION_TTL_MS / 1000}; SameSite=Lax${isHttps(req) ? '; Secure' : ''}`);
  return token;
}
const sidOf = (req) => { const t = parseCookies(req)[COOKIE]; return /^[0-9a-f]{64}$/.test(String(t || '')) ? t : null; };
// Mỗi yêu cầu đều đối chiếu lại tài khoản thật: đã xóa / khóa / đổi mật khẩu → phiên hết hiệu lực ngay; đổi vai trò, đổi Ban → áp dụng ngay
async function getActor(req) {
  const t = sidOf(req);
  if (!t) return null;
  const s = await store.getSession(t);
  if (!s) return null;
  await freshIndex();
  const a = IDX.acct.get(actorKey(s));
  if (!a || a.locked || !s.pv || s.pv !== a.pv) { await store.delSession(t); return null; }
  if (s.type === 'contractor') {
    if (s.actorId && a.cid !== Number(s.contractorId)) { await store.delSession(t); return null; }
    return Object.assign(sessOf(s), { boardId: a.board });
  }
  const free = a.role === 'admin' || (a.role === 'admin_sub' && !(Number(a.board) > 0)); // được tự chọn Ban làm việc
  return Object.assign(sessOf(s), { role: a.role, boardId: free ? s.boardId : a.board });
}
// Tên người thao tác do máy chủ tự điền (nhật ký, lịch sử Hồ sơ) – không tin tên client gửi lên
function actorLabel(actor) {
  const a = IDX.acct.get(actorKey(actor));
  if (!a) return '';
  return actor.actorId && a.username ? `${a.name} [@${a.username}]` : a.name;
}

// Mật khẩu mặc định / quá dễ đoán: đăng nhập được nhưng bắt buộc đổi ngay
const EASY_PW = new Set(['111111', '111112', '123456', '1234567', '12345678', '123456789', '1234567890', 'password', 'matkhau', 'admin123', 'abc123', 'abc12345', 'qwerty', 'qwerty123', '123123', '123123123', '654321', '87654321']);
function isEasyPw(p, username) {
  const x = String(p || '').toLowerCase();
  return EASY_PW.has(x) || /^(.)\1*$/.test(x) || x === lc(username);
}

// Chống dò mật khẩu: đếm số lần sai trong 15 phút (tính ngay trước khi kiểm tra, gửi dồn dập cùng lúc cũng bị đếm)
const FAIL_WIN = 15 * 60 * 1000;
const fails = new Map(); // khóa → [thời điểm…]
const knownIp = new Map(); // tài khoản|IP từng đăng nhập đúng → không bị khóa lây khi người khác dò tài khoản này
const failCount = (k) => { const now = Date.now(), a = (fails.get(k) || []).filter((t) => now - t < FAIL_WIN); if (a.length) fails.set(k, a); else fails.delete(k); return a.length; };
const failAdd = (k) => { const a = fails.get(k) || []; a.push(Date.now()); fails.set(k, a); };
const failPop = (k) => { const a = fails.get(k); if (a) { a.pop(); if (!a.length) fails.delete(k); } };
function loginGate(req, uname) {
  // Railway ghi IP thật của người dùng vào X-Real-IP (ghi đè giá trị người dùng tự gửi); nơi khác dùng IP theo proxy
  const ip = String((process.env.RAILWAY_ENVIRONMENT_ID && req.headers['x-real-ip']) || req.ip || ''), u = uname.slice(0, 60);
  const kPair = 'p:' + u + '|' + ip, kUser = 'u:' + u, kIp = 'i:' + ip;
  const blocked = failCount(kPair) >= 8 || failCount(kIp) >= 100 || (failCount(kUser) >= 40 && !knownIp.has(u + '|' + ip));
  if (blocked) return null;
  [kPair, kUser, kIp].forEach(failAdd);
  return { ok() { fails.delete(kPair); failPop(kUser); failPop(kIp); knownIp.set(u + '|' + ip, Date.now()); if (knownIp.size > 5000) knownIp.delete(knownIp.keys().next().value); } };
}
setInterval(() => { for (const k of [...fails.keys()]) failCount(k); }, 10 * 60 * 1000).unref();
const TOO_MANY = { error: 'too_many', message: 'Nhập sai quá nhiều lần. Vui lòng thử lại sau 15 phút.' };
const DUMMY_HASH = bcrypt.hashSync(crypto.randomBytes(12).toString('hex'), 10);

// u: cán bộ Ban · c: tài khoản tổng Nhà thầu · p: tài khoản cá nhân thuộc Nhà thầu
function actorKey(actor) { return actor.type === 'contractor' ? (actor.actorId ? 'p:' + actor.actorId : 'c:' + actor.contractorId) : 'u:' + actor.userId; }
const personOf = (c, id) => (c && Array.isArray(c.people) ? c.people : []).find((p) => p && Number(p.id) === Number(id));
const personOn = (p) => !!p && (!p.status || p.status === 'active');
// Tài khoản đang đăng nhập (đúng chỗ giữ mật khẩu của người đó)
const accOf = (db, a) => { if (a.type !== 'contractor') return db.users.find((u) => Number(u.id) === Number(a.userId)); const c = db.contractors.find((x) => Number(x.id) === Number(a.contractorId)); return a.actorId ? personOf(c, a.actorId) : c; };

// ====================================================================
// 2B. TRẠNG THÁI HOẠT ĐỘNG TÀI KHOẢN — trình duyệt báo về ~30 giây/lần khi đang mở app
//     Khóa: u:<id nhân sự> · c:<id tài khoản tổng Nhà thầu> · p:<id người đăng ký Nhà thầu>
//     Giữ trong bộ nhớ, lưu xuống kho tối đa 5 phút/lần để giữ "hoạt động lần cuối" khi khởi động lại
// ====================================================================
const PRES_KEY = DB_KEY + '_PRESENCE';
const presence = new Map();
const presOff = new Set(); // đã đăng xuất → không còn "đang hoạt động"
let presLoaded = false, presSavedAt = 0;
async function presLoad() {
  if (presLoaded) return;
  presLoaded = true;
  try { const r = await store.getKV(PRES_KEY); if (r && r.value) Object.entries(JSON.parse(r.value)).forEach(([k, v]) => { if (!presence.has(k)) presence.set(k, Number(v) || 0); }); } catch (_) { /* bỏ qua */ }
}
function presKeys(actor) {
  if (!actor) return [];
  return [actorKey(actor)];
}
async function presSave(force) {
  const now = Date.now();
  if (!force && now - presSavedAt < 5 * 60 * 1000) return;
  presSavedAt = now;
  try { await store.setKV(PRES_KEY, JSON.stringify(Object.fromEntries(presence))); } catch (_) { /* bỏ qua */ }
}
async function presTouch(actor, force) {
  await presLoad();
  const now = Date.now();
  presKeys(actor).forEach((k) => { presence.set(k, now); presOff.delete(k); });
  await presSave(force);
}
async function presLeave(actor) {
  await presLoad();
  presKeys(actor).forEach((k) => presOff.add(k));
  await presSave(true);
}
// Chỉ trả trạng thái của tài khoản người này được xem: Admin chính – tất cả; nhân sự – Ban mình; Nhà thầu – nhân sự Ban mình
const bidOf = (actor) => (actor.boardId == null || actor.boardId === '' ? NaN : Number(actor.boardId)); // chưa chọn Ban → không khớp Ban nào
function presFor(db, actor) {
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';
  const bid = bidOf(actor);
  const ok = new Set();
  (db.users || []).forEach((u) => { if (isAdmin || Number(u.board_id) === bid || !u.board_id) ok.add('u:' + u.id); });
  (db.contractors || []).forEach((c) => {
    if (actor.type === 'staff' ? !isAdmin && Number(c.board_id) !== bid : Number(c.id) !== Number(actor.contractorId)) return;
    ok.add('c:' + c.id);
    (c.people || []).forEach((p) => ok.add('p:' + p.id));
  });
  const out = {};
  presence.forEach((t, k) => { if (ok.has(k)) out[k] = t; });
  return { presence: out, off: [...presOff].filter((k) => ok.has(k)) };
}
let presDbCache = null, presDbAt = 0;
async function presDB() {
  if (!presDbCache || Date.now() - presDbAt > 60 * 1000) { presDbCache = await loadDB(); presDbAt = Date.now(); }
  return presDbCache;
}

// ====================================================================
// 3. LỌC DỮ LIỆU KHI ĐỌC — mỗi vai chỉ nhận đúng phần được xem, không có mật khẩu
// ====================================================================
// pw_new = mật khẩu do người tạo tài khoản đặt, chủ tài khoản chưa tự đổi; pw_at = lần đổi gần nhất; pw_ask = lần gần nhất bấm "Để sau"
const stripPw = ({ password, pw_new, pw_at, pw_ask, pw_set, ...rest }) => rest;
const stripPerson = (p) => (p.password ? Object.assign(stripPw(p), { pw_set: true }) : stripPw(p)); // pw_set: đã có mật khẩu riêng
function stripPwUser(u) { const r = stripPw(u); if (Array.isArray(r.people)) r.people = r.people.filter(Boolean).map(stripPerson); return r; }
// Phần của công ty gửi cho một tài khoản: tài khoản tổng nhận đủ; cá nhân chỉ nhận thông tin của mình + tên đồng nghiệp
function ctrFor(c, personId) {
  const o = stripPwUser(c); if (!personId) return o;
  o.people = (o.people || []).map((p) => (Number(p.id) === Number(personId) ? p : { id: p.id, name: p.name, username: p.username, title: p.title, dept: p.dept, status: p.status, pw_set: p.pw_set }));
  return o;
}
// So sánh 2 bản của một Nhà thầu: bỏ qua mật khẩu và lần đăng nhập gần nhất của từng người
const ctrView = (c) => (Array.isArray(c.people) ? Object.assign({}, c, { people: c.people.filter(Boolean).map((p) => { const { last_at, ...r } = stripPw(p); return r; }) }) : c);
const PW_REMIND_MS = 60 * 864e5; // nhắc đổi mật khẩu 60 ngày 1 lần
const pwDue = (a) => !!a.pw_at && Date.now() - Math.max(Number(a.pw_at) || 0, Number(a.pw_ask) || 0) >= PW_REMIND_MS;
function threadHasKey(tid, key) {
  // DM dạng 'dm:a|b' chứa 2 khóa; nhóm 'grp:...' không theo dạng này
  return String(tid).startsWith('dm:') && String(tid).slice(3).split('|').includes(key);
}
// ---- TIN NHẮN MÃ HÓA ĐẦU CUỐI ----
// Mỗi tài khoản có 1 cặp khóa tạo trên trình duyệt. Máy chủ chỉ giữ khóa công khai và khóa riêng ĐÃ BỌC bằng mật khẩu.
// Tin nhắn: { e: khóa tạm, n: iv, c: nội dung mã hóa, to: người tham gia lúc gửi, k: { tài khoản: [mã khóa, khóa tin đã bọc, khóa tạm riêng?] } }
const E2E_KEY = DB_KEY + ':e2e';
const B64 = /^[A-Za-z0-9+/]+={0,2}$/;
const isB64 = (v, max) => typeof v === 'string' && v.length > 0 && v.length <= max && B64.test(v);
const okEnv = (a) => Array.isArray(a) && /^[a-f0-9]{16}$/.test(String(a[0])) && isB64(a[1], 80) && (a[2] === undefined || a[2] === null || isB64(a[2], 100));
const cleanCipher = (s) => (isB64(s.e, 100) && isB64(s.n, 24) && isB64(s.c, 16000) && s.k && typeof s.k === 'object' ? { e: s.e, n: s.n, c: s.c } : null);
const cleanWrap = (w) => (w && isB64(w.s, 64) && isB64(w.n, 24) && isB64(w.c, 600) && Number(w.i) >= 100000 && Number(w.i) <= 5000000 ? { s: w.s, n: w.n, c: w.c, i: Number(w.i) } : null);
async function e2eAll() { const r = await store.getKV(E2E_KEY); try { return (r && r.value && JSON.parse(r.value)) || {}; } catch (_) { return {}; } }
const inBoardChat = (u, bid) => u.role === 'admin' || Number(u.board_id) === bid || (u.role === 'admin_sub' && !(Number(u.board_id) > 0));
// Người tham gia một cuộc trò chuyện (tài khoản còn tồn tại, không bị khóa)
function chatParts(db, tid, from) {
  const live = (k) => { const id = Number(k.slice(2)); if (k[0] === 'p') { const c = db.contractors.find((x) => x && personOf(x, id)); return !!c && c.status !== 'locked' && personOn(personOf(c, id)); } const a = (k[0] === 'c' ? db.contractors : db.users).find((x) => x && Number(x.id) === id); return !!a && a.status !== 'locked'; };
  let ks = [];
  if (tid.startsWith('dm:')) ks = tid.slice(3).split('|');
  else if (tid.startsWith('g:')) { const g = (db.chats.groups || []).find((x) => String(x.id) === tid.slice(2)); ks = (g && Array.isArray(g.members) && g.members) || []; }
  else if (tid.startsWith('grp:')) ks = db.users.filter((u) => u && inBoardChat(u, Number(tid.slice(4)))).map((u) => 'u:' + u.id);
  return [...new Set(ks.map(String).concat(from ? [from] : []))].filter((k) => /^[ucp]:\d+$/.test(k) && live(k));
}
// Khóa công khai của những người mà tài khoản này có thể nhắn
async function pubKeys(db, actor) {
  const E = await e2eAll(), me = actorKey(actor), bid = bidOf(actor), adm = actor.type === 'staff' && actor.role === 'admin', out = {};
  const mates = new Set([me]); (db.chats.groups || []).forEach((g) => { if (Array.isArray(g.members) && g.members.includes(me)) g.members.forEach((k) => mates.add(k)); });
  (db.chats.msgs || []).forEach((m) => { if (threadHasKey(m.tid, me)) String(m.tid).slice(3).split('|').forEach((k) => mates.add(k)); });
  const pub = (e) => (e.rst && Date.now() - e.rst < 30 * 864e5 ? [e.kid, e.pub, e.rst] : [e.kid, e.pub]); // rst: lúc khóa bị tạo lại vì mật khẩu do người khác đặt lại
  for (const u of db.users) { const k = 'u:' + u.id; if (E[k] && (adm || inBoardChat(u, bid) || mates.has(k))) out[k] = pub(E[k]); }
  for (const c of db.contractors) { const near = adm || (actor.type === 'staff' ? Number(c.board_id) === bid : Number(c.id) === Number(actor.contractorId)); for (const k of ['c:' + c.id].concat((c.people || []).filter(Boolean).map((p) => 'p:' + p.id))) if (E[k] && (near || mates.has(k))) out[k] = pub(E[k]); }
  return out;
}
// Cuộc trò chuyện tài khoản này đang tham gia
function threadTest(db, actor) {
  const me = actorKey(actor), bid = Number(actor.boardId), adm = actor.type === 'staff' && actor.role === 'admin';
  const g = new Set((db.chats.groups || []).filter((x) => Array.isArray(x.members) && x.members.includes(me)).map((x) => 'g:' + x.id));
  return (t) => (t.startsWith('dm:') ? threadHasKey(t, me) : t.startsWith('grp:') ? actor.type === 'staff' && (adm || Number(t.slice(4)) === bid) : g.has(t));
}
const okPub = async (kid, pub) => { // khóa công khai phải đúng là điểm P-256, mã khóa phải khớp
  if (!/^[a-f0-9]{16}$/.test(String(kid)) || !isB64(pub, 100)) return false;
  try { await crypto.webcrypto.subtle.importKey('raw', Buffer.from(pub, 'base64'), { name: 'ECDH', namedCurve: 'P-256' }, false, []); } catch (_) { return false; }
  return sha256(Buffer.from(pub, 'base64')).slice(0, 16) === kid;
};
// Tài khoản đang dùng mật khẩu do người khác đặt (chỉ báo cho chính chủ)
const ownPw = (db, a) => { const x = accOf(db, a); return !!(x && x.pw_new); };
function scopeChats(db, actor) {
  const me = actorKey(actor), bid = Number(actor.boardId), adm = actor.type === 'staff' && actor.role === 'admin';
  const groups = (db.chats.groups || []).filter((g) => Array.isArray(g.members) && g.members.includes(me)), inThread = threadTest(db, actor);
  const msgs = [];
  for (const m of db.chats.msgs || []) {
    if (!inThread(String(m.tid))) continue;
    if (!m.c) { const { to: who, ...o } = m; if (!who || who.includes(me)) msgs.push(o); continue; }
    if (!m.to.includes(me)) continue; // vào nhóm sau khi tin đã gửi: không nhận tin cũ
    const { to, k, ...o } = m;
    if (k[me]) { o.k = { [me]: k[me] }; const need = to.filter((w) => !k[w]); if (need.length) o.need = need; } // need: người tham gia chưa có khóa lúc gửi
    msgs.push(o);
  }
  // Mốc đã đọc: gửi của mình + của người khác trong cùng cuộc trò chuyện (để hiện "Đã xem")
  const tids = new Set(msgs.map((m) => String(m.tid)));
  const reads = {};
  for (const [k, o] of Object.entries(db.chats.reads || {})) {
    if (!o || typeof o !== 'object') continue;
    if (k === me) { reads[k] = o; continue; }
    const part = {};
    for (const t of Object.keys(o)) if (tids.has(t)) part[t] = o[t];
    if (Object.keys(part).length) reads[k] = part;
  }
  const hidden = {}; if (db.chats.hidden && db.chats.hidden[me]) hidden[me] = db.chats.hidden[me];
  const pins = {}; if (db.chats.pins && db.chats.pins[me]) pins[me] = db.chats.pins[me];
  const parts = {}; // người trong Nhóm chung của Ban (chỉ mã tài khoản, để trình duyệt biết mã hóa cho ai)
  if (actor.type === 'staff') for (const b of db.boards) if (b && (adm || Number(b.id) === bid)) parts['grp:' + b.id] = chatParts(db, 'grp:' + b.id);
  return { msgs, reads, groups, hidden, pins, parts };
}
// Mã hóa phía máy chủ: CHỈ dùng 1 lần cho tin chữ thường có từ bản cũ, xong thì bỏ hẳn chữ thường
async function sealText(m, to, E) {
  const S = crypto.webcrypto.subtle, b = (x) => Buffer.from(x).toString('base64'), te = new TextEncoder();
  const eph = await S.generateKey({ name: 'ECDH', namedCurve: 'P-256' }, true, ['deriveBits']);
  const ePub = Buffer.from(await S.exportKey('raw', eph.publicKey)), cek = crypto.randomBytes(32), iv = crypto.randomBytes(12);
  const ck = await S.importKey('raw', cek, 'AES-GCM', false, ['encrypt']);
  const c = await S.encrypt({ name: 'AES-GCM', iv, additionalData: te.encode(m.tid + '|' + m.from + '|' + m.id) }, ck, te.encode(String(m.text)));
  const k = {};
  for (const w of to) if (E[w]) {
    const pub = await S.importKey('raw', Buffer.from(E[w].pub, 'base64'), { name: 'ECDH', namedCurve: 'P-256' }, false, []);
    const hk = await S.importKey('raw', await S.deriveBits({ name: 'ECDH', public: pub }, eph.privateKey, 256), 'HKDF', false, ['deriveKey']);
    const kek = await S.deriveKey({ name: 'HKDF', hash: 'SHA-256', salt: ePub, info: te.encode('gnhs1|' + m.id + '|' + w) }, hk, { name: 'AES-GCM', length: 256 }, false, ['encrypt']);
    k[w] = [E[w].kid, b(await S.encrypt({ name: 'AES-GCM', iv: new Uint8Array(12) }, kek, cek))];
  }
  return { e: b(ePub), n: b(iv), c: b(c), to, k };
}
// Tin cũ: mã hóa khi mọi người tham gia đã có khóa, hoặc sau 7 ngày thì chỉ cần 1 người có khóa (người đó mở khóa giúp những người còn lại)
async function sealOld(db) {
  const old = (db.chats.msgs || []).filter((m) => m && !m.sys && !m.c && !m.recalled);
  if (!old.length) return false;
  const E = await e2eAll(), late = db.e2e_at && Date.now() - db.e2e_at > 7 * 864e5; let ch = false;
  for (const m of old) {
    const all = chatParts(db, String(m.tid)), to = Array.isArray(m.to) ? all.filter((w) => m.to.includes(w)) : all; // m.to: những người có mặt lúc tin được gửi
    if (!to.length) { m.recalled = true; m.text = ''; ch = true; continue; }
    if (!(late ? to.some((w) => E[w]) : to.every((w) => E[w]))) continue;
    const x = await sealText(m, to, E); delete m.text; Object.assign(m, x); ch = true;
  }
  return ch;
}
const CHAT_FILE = /^chat\.\d{13}\.[a-f0-9]{24}$/; // ảnh, file trong tin nhắn: chat.<lúc tải lên>.<ngẫu nhiên>
const chatFilesOf = (db) => { const r = new Set(); for (const m of db.chats.msgs || []) if (m && m.f) m.f.forEach((x) => r.add(x)); return r; };
// Xóa hẳn ảnh của những tin không còn (gọi sau khi đã lưu dữ liệu)
async function dropChatFiles(before, db) { const now = chatFilesOf(db); for (const k of before) if (!now.has(k)) await store.delChatFile(k); }
// Ảnh tải lên mà không gửi: dọn sau 1 ngày
async function sweepChatFiles(db) { const used = chatFilesOf(db); for (const f of await store.listChatFiles()) if (!used.has(f.key.split('.').slice(0, 3).join('.')) && Date.now() - Number(f.key.split('.')[1]) > 864e5) await store.delFile(f.key); }
// Thu hồi tin của chính mình: gửi trong vòng 2 ngày → mất hẳn, không để lại dấu; gửi quá 2 ngày → xóa nội dung, ô tin nhắn ghi "đã được thu hồi"
const RECALL_MS = 2 * 864e5;
function chatRecall(db, me, ids) {
  const mine = (m) => m.from === me && !m.sys && !m.recalled && ids.has(Number(m.id)), now = Date.now(); let n = 0;
  db.chats.msgs = db.chats.msgs.map((m) => { if (!mine(m) || now - m.ts <= RECALL_MS) return m; n++; return { id: m.id, tid: m.tid, from: m.from, by: m.by, ts: m.ts, to: m.to, recalled: true }; });
  return n + chatDrop(db, mine);
}
function chatDrop(db, test) {
  const gone = db.chats.gone = db.chats.gone || {}, now = Date.now(); let n = 0;
  db.chats.msgs = db.chats.msgs.filter((m) => { if (!test(m)) return true; gone[m.id] = [now, m.from]; n++; return false; });
  for (const id of Object.keys(gone)) if (now - gone[id][0] > 60 * 864e5) delete gone[id]; // chỉ nhớ mã số để máy còn bản cũ không gửi lại
  return n;
}

const BID_ROLES = ['admin', 'admin_sub', 'qs_staff', 'qs_mgr', 'mgmt', 'mgmt_deputy']; // trùng với BID_ROLES trong index.html
function filterDB(db, actor) {
  const out = clone(Object.assign({}, db, { chats: null }));
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';

  if (isAdmin) {
    out.users = db.users.map(stripPwUser);
    out.contractors = db.contractors.map(stripPwUser);
    out.chats = scopeChats(db, actor); // tin nhắn: Admin cũng chỉ nhận cuộc trò chuyện mình tham gia
    // admin thấy mọi thứ còn lại (đã bỏ mật khẩu)
    return out;
  }

  const bid = bidOf(actor);

  if (actor.type === 'staff') {
    out.boards = db.boards; // tên Ban, cơ cấu — không bí mật
    // Tài khoản ẩn (Admin phụ…) không hiện cho người khác, nhưng luôn gửi về cho chính người đó để đăng nhập được
    out.users = db.users.filter((u) => Number(u.id) === Number(actor.userId) || (!u.hidden && Number(u.board_id) === bid)).map(stripPwUser);
    out.contractors = db.contractors.filter((c) => Number(c.board_id) === bid).map(stripPwUser);
    out.records = db.records.filter((r) => Number(r.board_id) === bid);
    out.archives = (db.archives || []).filter((d) => Number(d.board_id) === bid);
    out.audit = (db.audit || []).filter((l) => Number(l.board_id) === bid && !l.hidden);
    // Đấu thầu / Thanh quyết toán: chỉ vai trò được xem mục Nội nghiệp mới nhận dữ liệu; vai trò khác chỉ nhận số lượng theo Dự án
    const canBid = BID_ROLES.includes(actor.role);
    out.packages = canBid ? (db.packages || []).filter((x) => Number(x.board_id) === bid) : [];
    out.settlements = canBid ? (db.settlements || []).filter((x) => Number(x.board_id) === bid) : [];
    if (!canBid) {
      const m = new Map();
      for (const [k, arr] of [['pk', db.packages], ['st', db.settlements]]) for (const x of (arr || [])) {
        if (!x || Number(x.board_id) !== bid || !x.project_name) continue;
        const o = m.get(x.project_name) || { board_id: bid, project_name: x.project_name, pk: 0, st: 0 };
        o[k]++; m.set(x.project_name, o);
      }
      out.bid_counts = [...m.values()];
    }
    out.gencons = (db.gencons || []).filter((x) => Number(x.board_id) === bid);
    out.investors = (db.investors || []).filter((x) => Number(x.board_id) === bid);
    out.drawings = (db.drawings || []).filter((x) => Number(x.board_id) === bid);
    out.chats = scopeChats(db, actor);
    return out;
  }

  // Nhà thầu: chỉ thấy công ty mình + hồ sơ của mình (không thấy hồ sơ nội bộ)
  const self = db.contractors.find((c) => Number(c.id) === Number(actor.contractorId));
  const company = self ? self.company : '__none__';
  out.boards = db.boards.filter((b) => Number(b.id) === bid).map((b) => { const { sug_del, dwg_imp, ...rest } = b; return rest; }); // không gửi tên đơn vị / dự án đã xóa cho Nhà thầu
  out.users = db.users.filter((u) => !u.hidden && Number(u.board_id) === bid)
    .map((u) => ({ id: u.id, name: u.name, role: u.role, board_id: u.board_id, dept: u.dept, title: u.title, phone: u.phone, email: u.email })); // chỉ thông tin liên hệ
  out.contractors = self ? [ctrFor(self, actor.actorId)] : [];
  out.records = db.records.filter((r) => canWriteRecord(r, actor, false, company)); // tài khoản tổng: mọi Hồ sơ của công ty; cá nhân: chỉ Hồ sơ mình nộp
  const seeRec = new Set(out.records.map((r) => Number(r.id)));
  out.archives = (db.archives || []).filter((d) => d.contractor === company && Number(d.board_id) === bid && d.scope !== 'internal' && (!actor.actorId || seeRec.has(Number(d.record_id))));
  Object.keys(out).forEach((k) => { if (out[k] && typeof out[k] === 'object' && !['boards', 'users', 'contractors', 'records', 'archives', 'chats'].includes(k)) delete out[k]; }); // mục khác: không gửi
  out.audit = [];
  out.packages = []; out.settlements = []; out.drawings = [];
  // Tổng thầu: chỉ gửi cho Nhà thầu khi Hành chính / Admin đã Mở khóa mục này cho Ban (mặc định chỉ nội bộ xem)
  const brd = db.boards.find((b) => Number(b.id) === bid);
  out.gencons = (brd && brd.gc_public && brd.gc_public.on) ? (db.gencons || []).filter((x) => Number(x.board_id) === bid) : [];
  out.investors = (brd && brd.inv_public && brd.inv_public.on) ? (db.investors || []).filter((x) => Number(x.board_id) === bid) : []; // Chủ đầu tư: khóa riêng (mặc định chỉ nội bộ xem)
  out.chats = scopeChats(db, actor);
  return out;
}

// ====================================================================
// 4. KIỂM QUYỀN KHI GHI — gộp phần hợp lệ của client vào cục dữ liệu thật
//    Nguyên tắc: bắt đầu từ cục THẬT, chỉ cho ghi đè phần người đó được phép.
// ====================================================================
function canWriteRecord(r, actor, isAdmin, company) {
  if (!r) return false;
  if (isAdmin) return true;
  if (actor.type === 'staff') return Number(r.board_id) === bidOf(actor);
  // nhà thầu: chỉ Hồ sơ của công ty mình, không phải Hồ sơ Nội bộ (Nhà thầu không xem được nên cũng không được sửa/xóa)
  // tài khoản cá nhân: chỉ Hồ sơ do chính người đó nộp
  return r.contractor === company && Number(r.board_id) === bidOf(actor) && r.scope !== 'internal' && (!actor.actorId || Number(r.person_id) === Number(actor.actorId));
}

// ---- Quy trình Hồ sơ: ai đang giữ khâu nào (trùng với isWaitingMe trong index.html) ----
const STAGE_HOLDERS = {
  hc_pending: ['admin_office'], hc_received: ['admin_office'], hc_return_result: ['admin_office'],
  infra_mgr_assign: ['infra_mgr'], infra_mgr_confirm: ['infra_mgr'], site_infra: ['site_infra'],
  mep_mgr_assign: ['mep_mgr'], mep_mgr_confirm: ['mep_mgr'], mep_staff: ['mep_staff'],
  site_mgr_assign: ['site_mgr'], site_mgr_confirm: ['site_mgr'], site_staff: ['site_staff'],
  survey_mgr_assign: ['survey_mgr'], survey_mgr_confirm: ['survey_mgr'], survey_staff: ['survey_staff'],
  qs_mgr_assign: ['qs_mgr'], qs_mgr_confirm: ['qs_mgr'], qs_staff: ['qs_staff'],
  admin_dept_confirm: ['mgmt', 'admin_sub'], mgmt_deputy_confirm: ['mgmt_deputy', 'admin_sub'],
  returned: [], done: []
};
const holdsStage = (role, st) => (STAGE_HOLDERS[st] || []).includes(role);
const MGMT_STAGES = ['admin_dept_confirm', 'mgmt_deputy_confirm'];
const plainVi = (v) => String(v || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd');
// "HS khác" (Hành chính được xác nhận Hoàn thành trực tiếp) – cùng cách nhận dạng với normalizeDocType
const isOtherDoc = (v) => !/trac dac|hien truong|nghiem thu|thanh toan|quyet toan|tam ung/.test(plainVi(v));
// Trường Nhà thầu được sửa khi Hồ sơ bị Trả lại bổ sung
const CTR_REC_FIELDS = ['doc_no', 'contract', 'contract_name', 'project', 'bb_code', 'pay_round', 'doc_type', 'category', 'file_name', 'file_key', 'file_size', 'items', 'amount', 'note', 'edits'];
// Danh sách hồ sơ trong 1 thông tin Hồ sơ: chỉ giữ phân loại, tên, mã biên bản, ghi chú, đơn vị tính, số lượng, tên file, mã file (dạng chữ, có giới hạn)
function cleanItems(m) {
  if (m && m.items !== undefined) m.items = (Array.isArray(m.items) ? m.items : []).filter((x) => x && typeof x === 'object').slice(0, 200).map((x) => ({ type: txt(x.type, 80), name: txt([x.code, x.name].filter((v) => typeof v === 'string' && v.trim()).join(' '), 300), bb: txt(x.bb, 80), note: txt(x.note, 500), unit: txt(x.unit, 40), qty: Math.min(99999, Math.max(1, Math.floor(Number(x.qty)) || 1)), file: txt(x.file, 200), ...(x.file && REC_FILE.test(x.key) ? { key: x.key, size: recSize(x.size) } : {}), ...(x.back ? { back: 1 } : {}) })).filter((x) => x.name || x.file || x.bb || x.note);
  return m;
}
// ---- File thật của Hồ sơ: hs.<dấu người tải>.<lúc tải lên>.<ngẫu nhiên>.<đuôi>; khúc sau (mỗi khúc 8 MB): thêm .<số> ----
const REC_FILE = /^hs\.[a-f0-9]{12}\.\d{13}\.[a-f0-9]{24}\.[a-z0-9]{1,5}$/;
const recSize = (v) => Math.min(300 * 1048576, Math.max(0, Math.floor(Number(v)) || 0));
const recMark = (actor) => crypto.createHash('sha256').update('hs|' + actorKey(actor)).digest('hex').slice(0, 12);
function recKeys(r) { // mọi mã file một Hồ sơ đang dùng (kể cả file cũ giữ lại để Hoàn nguyên)
  const e = r && r.edits && r.edits.file_name;
  return r ? [r.file_key, e && e.okey, ...(Array.isArray(r.items) ? r.items : []).map((x) => x && x.key)].filter((k) => REC_FILE.test(k)) : [];
}
// Chỉ gắn được file do chính mình tải lên, hoặc file đã có sẵn trong đúng Hồ sơ đó: không mượn mã file để xem Hồ sơ của người khác
function cleanFiles(m, r, actor) {
  const old = new Set(recKeys(r)), mine = 'hs.' + recMark(actor) + '.', adm = actor.type === 'staff' && actor.role === 'admin';
  const ok = (k) => REC_FILE.test(k) && (adm || old.has(k) || k.startsWith(mine));
  if (m.file_key !== undefined || m.file_size !== undefined) { if (m.file_name && ok(m.file_key)) m.file_size = recSize(m.file_size); else { m.file_key = ''; m.file_size = 0; } }
  if (Array.isArray(m.items)) m.items.forEach((x) => { if (x.key && !ok(x.key)) { delete x.key; delete x.size; } });
  const e = m.edits && m.edits.file_name; if (e && e.okey !== undefined && !ok(e.okey)) { delete e.okey; delete e.osize; }
  return m;
}

// Lịch sử Hồ sơ: chỉ được nối thêm; dòng cũ giữ nguyên, dòng mới ghi đúng tên người đang đăng nhập
function mergeHistory(oldH, newH, label) {
  const old = Array.isArray(oldH) ? oldH : [];
  const ids = new Set(old.filter((h) => h && h.id != null).map((h) => String(h.id)));
  const add = (Array.isArray(newH) ? newH : []).filter((h) => h && typeof h === 'object' && h.id != null && !ids.has(String(h.id))).slice(0, 30);
  return old.concat(add.map((h) => Object.assign({}, h, { actor: label || h.actor })));
}
// Bộ phận đã yêu cầu trả Hồ sơ: máy chủ tự ghi theo khâu đang giữ lúc trả (không tin bản gửi lên). Nhà thầu nộp lại được chọn về đúng khâu này.
// Trả từ Hành chính thì không ghi: nộp lại luôn về Hành chính
// Kèm dấu "Đã nhận Hồ sơ" (recv): chỉ máy chủ ghi; Hồ sơ sang khâu khác thì xóa để bên nhận mới xác nhận lại
function setRetFrom(m, r, actor) {
  cleanItems(m); cleanFiles(m, r, actor);
  const rv = m.stage === r.stage ? r.recv : (r.stage === 'hc_pending' && m.stage === 'hc_received' ? { by: actorLabel(actor), time: vnTime() } : null);
  if (rv) m.recv = clone(rv); else delete m.recv;
  if (m.stage !== 'returned') return m;
  const ok = STAGE_HOLDERS[r.stage] && STAGE_HOLDERS[r.stage].length && !r.stage.startsWith('hc_');
  const from = r.stage === 'returned' ? (r.ret && r.ret.from) || null : (ok ? { stage: r.stage, dept: r.dept || '', holder: r.holder || '' } : null);
  if (m.ret && typeof m.ret === 'object' && m.ret.sla !== undefined) { const v = Number(m.ret.sla); m.ret = Object.assign({}, m.ret); if (m.ret.part && v > 0 && v < 62) m.ret.sla = v; else delete m.ret.sla; } // hạn bổ sung (số ngày)
  if (from || m.ret) { m.ret = Object.assign({}, m.ret); if (from) m.ret.from = clone(from); else delete m.ret.from; }
  return m;
}
// Bản Hồ sơ được nhận khi người KHÔNG phải Admin chính sửa; null = không có quyền → giữ bản trên máy chủ
function allowedRecord(s, r, actor, company) {
  const label = actorLabel(actor);
  if (actor.type === 'contractor') {
    if (r.stage !== 'returned') return null; // chỉ sửa / nộp lại khi bị trả lại
    const m = clone(r);
    CTR_REC_FIELDS.forEach((k) => { if (s[k] !== undefined) m[k] = clone(s[k]); });
    if (s.stage === 'hc_pending') { m.stage = 'hc_pending'; m.dept = 'Bộ phận Hành chính'; if (s.holder) m.holder = String(s.holder).slice(0, 120); }
    else { const f = r.ret && r.ret.from; if (f && s.stage === f.stage) { m.stage = f.stage; m.dept = f.dept; m.holder = f.holder; } } // nộp thẳng bộ phận đã yêu cầu trả
    m.contractor = company;
    m.history = mergeHistory(r.history, s.history, label);
    return m;
  }
  const role = actor.role, hc = role === 'admin_office';
  const m = clone(s);
  m.board_id = r.board_id; m.person_id = r.person_id || null; // người nộp phía Nhà thầu: không đổi được
  m.history = mergeHistory(r.history, s.history, label);
  if (s.stage !== r.stage) {
    if (!holdsStage(role, r.stage) || !STAGE_HOLDERS[s.stage]) return null;
    if (s.stage === 'done' && !(hc && (r.stage === 'hc_return_result' || isOtherDoc(r.doc_type)))) return null;
    if (s.stage === 'hc_return_result' && !MGMT_STAGES.includes(r.stage)) return null; // phải qua Ban lãnh đạo xác nhận
    return m;
  }
  if (r.stage === 'done') {
    const keep = clone(r);
    if (['qs_staff', 'qs_mgr'].includes(role) && r.passed_qs) { keep.qsPost = m.qsPost; keep.history = m.history; return keep; } // 5. Hậu kiểm
    if (hc && m.contractor && m.contractor !== r.contractor) { keep.contractor = m.contractor; return keep; } // đổi tên công ty Nhà thầu
    return null;
  }
  if (hc || holdsStage(role, r.stage)) { m.completed_at = r.completed_at; m.qsPost = r.qsPost; return m; }
  return null;
}
// Hồ sơ mới do người không phải Admin chính nộp: luôn bắt đầu từ "Chờ HC tiếp nhận"
function newRecordClean(m, actor) {
  const hc = actor.type === 'staff' && actor.role === 'admin_office';
  const okStage = hc && STAGE_HOLDERS[m.stage] && m.stage !== 'hc_return_result' && (m.stage !== 'done' || isOtherDoc(m.doc_type));
  if (!okStage) {
    m.stage = 'hc_pending'; m.dept = 'Bộ phận Hành chính'; m.completed_at = ''; m.passed_qs = false; m.qsPost = null;
  }
  if (!hc) m.urgent = false;
  delete m.ret; delete m.recv;
  m.history = mergeHistory([], m.history, actorLabel(actor));
  return m;
}

// So sánh nội dung 2 mục (bỏ qua thứ tự khóa, dấu phiên bản và các khóa trong "ignore")
function sameItem(a, b, ignore) {
  const ig = new Set(['_v', '_by', ...(ignore || [])]);
  const norm = (o, top) => {
    if (Array.isArray(o)) return o.map((x) => norm(x, false));
    if (o && typeof o === 'object') { const r = {}; Object.keys(o).sort().forEach((k) => { if (!(top && ig.has(k))) r[k] = norm(o[k], false); }); return r; }
    return o;
  };
  return JSON.stringify(norm(a, true)) === JSON.stringify(norm(b, true));
}

/*
 * Gộp 1 danh sách theo phiên bản – chống mất dữ liệu khi nhiều người cùng làm:
 *  - Mỗi mục được ghi có _v (số lần lưu) và _by (người ghi cuối). ctx.base = phiên bản dữ liệu client đang có.
 *  - Mục vắng trong bản client: chỉ xóa nếu client ĐÃ thấy mục đó (_v <= base) hoặc chính người này ghi cuối;
 *    mục người khác vừa thêm/sửa sau khi client tải → GIỮ (bản cũ xóa nhầm).
 *  - Mục bị sửa: nhận nếu client sửa trên bản mới nhất (hoặc chính người này ghi cuối);
 *    client đang cầm bản cũ hơn → giữ bản mới của người khác, báo "xung đột" để client tải lại.
 *  - Mục mới trùng mã với mục của người khác → cấp mã mới, không đè.
 */
async function mergeList(fullArr, subArr, ctx, o) {
  const subById = new Map((subArr || []).filter((x) => x && x.id != null).map((x) => [String(x.id), x]));
  const keep = [];
  const news = [];
  const view = o.view || ((x) => x), same = (a, b) => sameItem(view(a), view(b), o.ignore);
  const stamp = (m) => { m._v = ctx.seq; m._by = ctx.me; return m; };
  for (const f of (fullArr || [])) {
    const id = String(f && f.id);
    const sItem = subById.get(id);
    if (!o.canWrite(f)) {
      keep.push(f);
      if (sItem) { subById.delete(id); if (sItem._v == null && !same(sItem, f)) news.push(sItem); }
      continue;
    }
    subById.delete(id);
    const fv = Number(f._v) || 0;
    const mine = f._by === ctx.me;
    if (!sItem) {
      if ((fv <= ctx.base || mine) && !(o.canDelete && !o.canDelete(f))) continue; // người này xóa (trong quyền)
      keep.push(f);                        // mục người khác vừa thêm/sửa → giữ
      continue;
    }
    if (sItem._v == null && f._v != null && sItem.created_at && f.created_at && sItem.created_at !== f.created_at) {
      keep.push(f); news.push(sItem); continue; // trùng mã với mục khác → thêm như mục mới
    }
    const forced = o.force ? await o.force(sItem, f) : false; // vd: Admin đặt lại mật khẩu (trường mật khẩu không tính khi so sánh)
    if (!forced && same(sItem, f)) { keep.push(f); continue; }
    if ((Number(sItem._v) || 0) >= fv || mine || (forced && o.staleOk)) { // staleOk: onUpdate tự gộp khi client cầm bản cũ
      const m = await o.onUpdate(sItem, f);
      keep.push(m ? stamp(m) : f);
    } else {
      keep.push(f); ctx.conflicts++;
    }
  }
  const used = new Set(keep.map((x) => String(x && x.id)));
  const fullIds = new Set((fullArr || []).map((x) => String(x && x.id)));
  for (const sItem of [...subById.values(), ...news]) {
    if (o.noRevive && sItem._v != null && !fullIds.has(String(sItem.id))) continue; // từng lưu ở máy chủ, nay không còn = đã bị xóa → máy cầm bản cũ không được đưa lại
    const cand = await o.onNew(sItem);
    if (!cand || !o.canWrite(cand)) continue;
    if (!(Number.isSafeInteger(Number(cand.id)) && Number(cand.id) > 0 && Number(cand.id) < ctx.idMax)) cand.id = null; // mã lạ (ngoài khối đã cấp) → cấp mã mới
    if (cand.id == null || used.has(String(cand.id))) cand.id = ctx.newId();
    used.add(String(cand.id));
    keep.push(stamp(cand));
  }
  return keep;
}

// Admin / Hành chính đặt lại mật khẩu cho tài khoản: client gửi mật khẩu mới dạng chữ thường (chưa băm)
const isNewPlainPw = async (s, f) => !!(s && s.password && !isHashed(s.password) && String(s.password).length >= 6
  && !(await bcrypt.compare(String(s.password), String((f && f.password) || ''))));
// self: người tự đặt lại mật khẩu của chính mình thì không cần đề xuất đổi
async function setPw(m, s, f, self) {
  const fresh = await isNewPlainPw(s, f);
  m.password = fresh ? await bcrypt.hash(String(s.password), 10) : f.password;
  ['pw_new', 'pw_at', 'pw_ask'].forEach((k) => { if (f[k] !== undefined) m[k] = f[k]; else delete m[k]; });
  if (fresh) { m.pw_at = Date.now(); delete m.pw_ask; if (self) delete m.pw_new; else m.pw_new = true; }
}

// Dòng nhật ký do người không phải Admin chính gửi: ghi đúng tên người đang đăng nhập; dữ liệu "khôi phục" chỉ nhận loại người đó được xóa
function cleanAudit(l, actor, label, bid) {
  const t = (v, n) => String(v == null ? '' : v).slice(0, n);
  const a = IDX.acct.get(actorKey(actor)) || {};
  const row = { id: l.id, time: t(l.time, 20), board_id: l.board_id, userName: label || t(l.userName, 120), mod: t(l.mod, 80), act: t(l.act, 120), detail: t(l.detail, 2000), restore: null, restored: false, hidden: !!a.hidden };
  const r = l.restore;
  if (r && typeof r === 'object' && r.item && typeof r.item === 'object') {
    const mng = actor.type === 'staff' && ['admin_sub', 'admin_office'].includes(actor.role);
    const inB = Number(r.item.board_id) === bid;
    if (mng && r.store === 'user') { if (inB && !['admin', 'admin_sub'].includes(r.item.role)) row.restore = r; }
    else if (mng && ['contractor', 'archive_doc', 'archive'].includes(r.store)) { if (inB || r.store === 'archive') row.restore = r; }
    else if (r.store === 'contractor_person' && !actor.actorId && (mng || Number(r.contractor_id) === Number(actor.contractorId))) row.restore = { store: r.store, contractor_id: r.contractor_id, item: Object.assign({}, r.item, mng ? {} : { status: 'pending' }) };
  }
  return row;
}

// Nhà thầu tự cập nhật danh sách người đăng ký (mọi thông tin khác của công ty giữ nguyên bản máy chủ)
const PERSON_FIELDS = ['name', 'title', 'dept', 'phone', 'email', 'cccd', 'note'];
const okPersonName = (u) => /^[a-z0-9._-]{3,40}$/.test(u);
const txt = (v, n) => String(v == null ? '' : v).slice(0, n || 300);
// Tên đăng nhập dùng chung toàn hệ thống (cán bộ, tài khoản tổng, cá nhân) → không trùng nhau
const nameFree = (ctx, un, key) => !ctx.names.has(un) || ctx.names.get(un) === key;
const newPersonId = (ctx, id) => { id = Number(id); if (!(Number.isSafeInteger(id) && id > 0 && id < ctx.idMax && !ctx.personIds.has(id))) id = ctx.newId(); ctx.personIds.add(id); return id; };
// Hành chính / Admin sửa danh sách: mật khẩu từng người lấy từ bản máy chủ, trừ khi được đặt mật khẩu mới
//   mayAdd: Hành chính / Admin chính tạo người mới (bắt buộc kèm mật khẩu), hoặc khôi phục người đã xóa từ Nhật ký
//   fresh = false: trang gửi lên đang cầm bản cũ → chỉ nhận mật khẩu mới và người mới, còn lại giữ bản máy chủ
async function mergePeople(sub, old, ctx, mayAdd, fresh = true) {
  const by = new Map((Array.isArray(old) ? old : []).filter(Boolean).map((p) => [String(p.id), p])), out = [];
  for (const s of sub) {
    if (!s || typeof s !== 'object') continue;
    const o = by.get(String(s.id)), m = stripPw(clone(o && !fresh ? o : s)); let un = lc(m.username);
    if (o) { by.delete(String(s.id)); if (un !== lc(o.username) && !(okPersonName(un) && nameFree(ctx, un, 'p:' + o.id))) un = lc(o.username); m.last_at = o.last_at || ''; }
    else { if (!(await mayAdd(s)) || !okPersonName(un) || !nameFree(ctx, un, '')) continue; m.id = newPersonId(ctx, s.id); }
    m.username = un; ctx.names.set(un, 'p:' + m.id);
    await setPw(m, s, o || {}, false); if (!m.password) delete m.password;
    out.push(m);
  }
  return fresh ? out : out.concat([...by.values()]);
}
const anyPersonPw = async (s, f) => { for (const p of Array.isArray(s.people) ? s.people : []) if (p && p.password && await isNewPlainPw(p, personOf(f, p.id))) return true; return false; };
// Tài khoản tổng tự quản lý người của mình (mọi thông tin khác của công ty giữ nguyên bản máy chủ)
async function mergeOwnContractor(s, c, ctx) {
  const old = Array.isArray(c.people) ? c.people : [];
  const sub = (Array.isArray(s.people) ? s.people : []).filter((p) => p && typeof p === 'object');
  const fresh = (Number(s._v) || 0) >= (Number(c._v) || 0) || c._by === ctx.me;
  const byId = new Map(sub.map((p) => [String(p.id), p]));
  let changed = false;
  const people = [];
  for (const p of old) {
    const q = byId.get(String(p.id));
    byId.delete(String(p.id));
    if (!q) { if (Array.isArray(s.people) && ctx.hasBase && fresh) { changed = true; continue; } people.push(p); continue; }
    const m = Object.assign({}, p);
    if (await isNewPlainPw(q, p)) { await setPw(m, q, p, false); changed = true; } // đặt lại mật khẩu: luôn nhận
    if (!fresh) { people.push(m); continue; }
    PERSON_FIELDS.forEach((k) => { if (q[k] !== undefined) m[k] = txt(q[k]); });
    const un = lc(q.username);
    if (un !== lc(p.username) && okPersonName(un) && nameFree(ctx, un, 'p:' + p.id)) { ctx.names.set(un, 'p:' + p.id); m.username = un; }
    if (p.status !== 'pending' && ['active', 'locked'].includes(q.status)) m.status = q.status; // đang chờ duyệt: chỉ Hành chính duyệt được
    if (!sameItem(m, p)) changed = true;
    people.push(m);
  }
  for (const q of byId.values()) {
    const un = lc(q.username);
    if (!okPersonName(un) || !nameFree(ctx, un, '') || people.length >= 300) continue;
    const m = { id: newPersonId(ctx, q.id), username: un };
    ctx.names.set(un, 'p:' + m.id);
    PERSON_FIELDS.forEach((k) => { m[k] = txt(q[k]); });
    m.status = 'pending'; m.created_at = txt(q.created_at, 30); m.last_at = '';
    if (await isNewPlainPw(q, null)) await setPw(m, q, {}, false);
    people.unshift(m); changed = true;
  }
  const out = Object.assign({}, c, { people });
  if (changed) { out._v = ctx.seq; out._by = ctx.me; }
  return out;
}

async function mergeDB(full, sub, actor, ctx) {
  const out = clone(full);
  if (!sub || typeof sub !== 'object') return out;
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';
  const bid = bidOf(actor);
  const self = full.contractors.find((c) => Number(c.id) === Number(actor.contractorId));
  const company = self ? self.company : '__none__';
  const canManageUsers = actor.type === 'staff' && ['admin', 'admin_sub', 'admin_office'].includes(actor.role);
  const canManageCtr = actor.type === 'staff' && ['admin', 'admin_sub', 'admin_office'].includes(actor.role);
  const nextId = () => Math.max(Number(full.nextId) || 1000, Number(out.nextId) || 0); // không nhận số client gửi (mã được cấp theo khối)
  const isHC = actor.type === 'staff' && ['admin', 'admin_office'].includes(actor.role);
  const canBid = actor.type === 'staff' && BID_ROLES.includes(actor.role);
  const canGc = canBid || isHC;
  const label = actorLabel(actor);
  ctx.base = Number(sub.seq) || 0;
  ctx.hasBase = sub.seq != null;
  ctx.personIds = new Set(); full.contractors.forEach((c) => (c.people || []).forEach((p) => p && ctx.personIds.add(Number(p.id))));
  ctx.names = new Map(); // tên đăng nhập → tài khoản
  full.contractors.forEach((c) => (c.people || []).forEach((p) => p && ctx.names.set(lc(p.username), 'p:' + p.id)));
  full.contractors.forEach((c) => c && ctx.names.set(lc(c.username), 'c:' + c.id)); full.users.forEach((u) => u && ctx.names.set(lc(u.username), 'u:' + u.id));
  ctx.seq = (Number(full.seq) || 0) + 1;
  ctx.me = actorKey(actor);
  ctx.conflicts = 0;
  out.seq = ctx.seq;

  // ---- 4.1 RECORDS ----
  if (Array.isArray(sub.records)) {
    out.records = await mergeList(full.records, sub.records, ctx, {
      canWrite: (r) => canWriteRecord(r, actor, isAdmin, company),
      canDelete: () => isAdmin, // xóa Hồ sơ: chỉ Admin chính
      noRevive: !isAdmin,
      ignore: ['person_id'],
      onUpdate: (s, r) => {
        if (!isAdmin) { const m = allowedRecord(s, r, actor, company); return m && setRetFrom(m, r, actor); }
        const merged = clone(s);
        merged.person_id = r.person_id || null;
        merged.board_id = r.board_id; // không "đẩy" Hồ sơ sang Ban khác
        return setRetFrom(merged, r, actor);
      },
      onNew: (s) => {
        const cand = cleanFiles(cleanItems(clone(s)), null, actor);
        if (isAdmin) { // Admin chính: lưu đúng Ban đã chọn trên Hồ sơ (không phải Ban của phiên)
          const bs = (Array.isArray(sub.boards) ? sub.boards : full.boards);
          if (!bs.some((b) => b && Number(b.id) === Number(cand.board_id))) cand.board_id = bid;
          return cand;
        }
        cand.board_id = bid; cand.person_id = actor.type === 'contractor' && actor.actorId ? Number(actor.actorId) : null;
        if (actor.type === 'contractor') { cand.contractor = company; if (cand.scope === 'internal') cand.scope = 'ctr'; }
        return newRecordClean(cand, actor);
      }
    });
  }

  // ---- 4.1b KHO LƯU TRỮ (chỉ admin & nhân sự trong Ban được ghi; nhà thầu không) ----
  const canWriteBoardItem = (d) => !!d && (isAdmin || (actor.type === 'staff' && Number(d.board_id) === bid));
  const boardItemOpts = {
    noRevive: !isAdmin,
    canWrite: canWriteBoardItem,
    onUpdate: (s, d) => { const m = clone(s); if (!isAdmin) m.board_id = d.board_id; return m; },
    onNew: (s) => { const m = clone(s); if (!isAdmin) m.board_id = bid; return m; }
  };
  if (Array.isArray(sub.archives) && isHC) { // chỉ Hành chính (Ban mình) và Admin chính
    out.archives = await mergeList(full.archives || [], sub.archives, ctx, boardItemOpts);
  }

  // ---- 4.1c ĐẤU THẦU / THANH QUYẾT TOÁN / TỔNG THẦU (nhân sự trong Ban; nhà thầu không ghi) ----
  if (actor.type === 'staff') {
    for (const k of ['packages', 'settlements', 'gencons', 'investors']) {
      if (!(k === 'packages' || k === 'settlements' ? canBid : canGc)) continue; // vai trò không có quyền mục này: bỏ qua
      if (Array.isArray(sub[k])) out[k] = await mergeList(full[k] || [], sub[k], ctx, boardItemOpts);
    }
  }

  // ---- 4.1d BẢN VẼ PHÁT HÀNH: chỉ Bộ phận Hành chính (Ban mình) và Admin được thêm / sửa / xóa; người khác chỉ xem ----
  if (actor.type === 'staff' && ['admin', 'admin_office'].includes(actor.role) && Array.isArray(sub.drawings)) {
    out.drawings = await mergeList(full.drawings || [], sub.drawings, ctx, boardItemOpts);
  }

  // ---- 4.2 USERS (mật khẩu luôn giữ từ bản thật trừ khi đổi qua /api/change-password) ----
  if (canManageUsers && Array.isArray(sub.users)) {
    const inScope = (u) => !!u && (isAdmin || Number(u.board_id) === bid);
    out.users = await mergeList(full.users, sub.users, ctx, {
      ignore: ['password', 'pw_new', 'pw_at', 'pw_ask'],
      force: isNewPlainPw,
      noRevive: !isAdmin,
      // Tài khoản ẩn không gửi xuống client (trừ chính mình) → không cho client sửa/xóa, tránh xóa nhầm khi lưu
      canWrite: (u) => inScope(u) && !(u.role === 'admin' && !isAdmin) && (isAdmin || !u.hidden || Number(u.id) === Number(actor.userId)),
      onUpdate: async (s, u) => {
        const m = clone(s);
        m.username = u.username; // không đổi tên đăng nhập
        if (!isAdmin) { m.role = u.role; m.board_id = u.board_id; }
        if (['admin', 'admin_sub'].includes(m.role)) m.hidden = true;
        await setPw(m, s, u, Number(u.id) === Number(actor.userId)); // giữ hash cũ, trừ khi được đặt mật khẩu mới
        return m;
      },
      onNew: async (s) => {
        if (isSeedAdmin(s)) return null; // máy cầm bản cũ tự chèn tài khoản quản trị mẫu với mật khẩu mặc định → không nhận
        if (full.acct_seed_v1 && isDemoAcct(s)) return null; // tài khoản mẫu cũ đã gỡ: máy còn bản cũ không thêm lại
        const un = lc(s.username);
        if (!un || full.users.some((x) => lc(x.username) === un && Number(x.id) !== Number(s.id)) || full.contractors.some((x) => lc(x.username) === un) || String(ctx.names.get(un)).startsWith('p:')) return null; // trùng tên đăng nhập
        const m = clone(s);
        if (!isAdmin) { m.board_id = bid; if (['admin', 'admin_sub'].includes(m.role)) return null; } // Hành chính không tạo được tài khoản Admin
        if (['admin', 'admin_sub'].includes(m.role)) m.hidden = true; // tài khoản Admin luôn ẩn
        m.password = (s.password && !isHashed(s.password)) ? await bcrypt.hash(String(s.password), 10) : (s.password || await bcrypt.hash(DEF_PW, 10));
        m.pw_new = true; m.pw_at = Date.now(); delete m.pw_ask;
        return m;
      }
    });
  } else if (Array.isArray(sub.users)) {
    // Không có quyền quản trị: chỉ cho tự sửa thông tin của chính mình (không đổi vai/Ban/mật khẩu)
    out.users = full.users.map((u) => {
      if (actor.type === 'staff' && Number(u.id) === Number(actor.userId)) {
        const s = sub.users.find((x) => Number(x.id) === Number(u.id));
        if (s) return { ...u, name: s.name ?? u.name, phone: s.phone ?? u.phone, email: s.email ?? u.email };
      }
      return u;
    });
  }

  // ---- 4.3 CONTRACTORS ----
  const wasDel = (store, f) => full.audit.some((l) => l && l.restore && l.restore.store === store && l.restore.item && f(l.restore)); // có dòng xóa trong Nhật ký
  if (canManageCtr && Array.isArray(sub.contractors)) {
    const inScope = (c) => !!c && (isAdmin || Number(c.board_id) === bid);
    out.contractors = await mergeList(full.contractors, sub.contractors, ctx, {
      ignore: ['password', 'pw_new', 'pw_at', 'pw_ask'],
      view: ctrView,
      force: async (s, f) => await isNewPlainPw(s, f) || anyPersonPw(s, f),
      staleOk: true,
      noRevive: !isAdmin,
      canWrite: inScope,
      onUpdate: async (s, c) => {
        const fresh = (Number(s._v) || 0) >= (Number(c._v) || 0) || c._by === ctx.me, m = clone(fresh ? s : c);
        const mayAdd = async (p) => ((isAdmin || actor.role === 'admin_office') && await isNewPlainPw(p, null)) || (fresh && wasDel('contractor_person', (r) => Number(r.contractor_id) === Number(c.id) && Number(r.item.id) === Number(p.id)));
        m.people = Array.isArray(s.people) ? await mergePeople(s.people, c.people, ctx, mayAdd, fresh) : c.people || []; if (!isAdmin) m.board_id = c.board_id; await setPw(m, s, c, false); return m;
      },
      onNew: async (s) => {
        const un = lc(s.username);
        if (!un || full.users.some((x) => lc(x.username) === un) || full.contractors.some((x) => lc(x.username) === un && Number(x.id) !== Number(s.id)) || String(ctx.names.get(un)).startsWith('p:')) return null; // trùng tên đăng nhập
        ctx.names.set(un, 'c:'); const m = clone(s); if (!isAdmin) m.board_id = bid;
        m.people = await mergePeople(Array.isArray(s.people) ? s.people : [], [], ctx, () => wasDel('contractor', (r) => lc(r.item.username) === un));
        m.password = (s.password && !isHashed(s.password)) ? await bcrypt.hash(String(s.password), 10) : (s.password || await bcrypt.hash(DEF_PW, 10));
        m.pw_new = true; m.pw_at = Date.now(); delete m.pw_ask;
        return m;
      }
    });
  } else if (actor.type === 'contractor' && !actor.actorId && Array.isArray(sub.contractors)) {
    // Tài khoản tổng chỉ sửa được danh sách người của mình; tên công ty, tài khoản, trạng thái, Ban do Hành chính quản lý. Tài khoản cá nhân: không sửa gì ở đây
    const i = full.contractors.findIndex((c) => Number(c.id) === Number(actor.contractorId)), s = i < 0 ? null : sub.contractors.find((x) => x && Number(x.id) === Number(actor.contractorId));
    if (s) { out.contractors = full.contractors.slice(); out.contractors[i] = await mergeOwnContractor(s, full.contractors[i], ctx); }
  }

  // ---- 4.4 CHAT (chỉ được gửi/thu hồi tin của chính mình) ----
  if (sub.chats && typeof sub.chats === 'object') {
    const me = actorKey(actor);
    const fullMsgById = new Map((full.chats.msgs || []).map((m) => [String(m.id), m]));
    const subMsgById = new Map((Array.isArray(sub.chats.msgs) ? sub.chats.msgs : []).filter((m) => m && m.id != null).map((m) => [String(m.id), m]));
    const myGroups = new Set((full.chats.groups || []).filter((g) => g && Array.isArray(g.members) && g.members.includes(me)).map((g) => 'g:' + g.id));
    (Array.isArray(sub.chats.groups) ? sub.chats.groups : []).forEach((g) => { if (g && g.created_by === me && Array.isArray(g.members) && !(full.chats.groups || []).some((x) => String(x.id) === String(g.id))) myGroups.add('g:' + g.id); });
    // Chỉ gửi được vào cuộc trò chuyện mình tham gia: tin riêng của mình, nhóm mình là thành viên, nhóm chung của Ban (chỉ cán bộ)
    const canPost = (t) => {
      if (/^dm:[ucp]:\d+\|[ucp]:\d+$/.test(t)) return threadHasKey(t, me);
      if (t.startsWith('g:')) return myGroups.has(t);
      if (t.startsWith('grp:')) return actor.type === 'staff' && (isAdmin || Number(t.slice(4)) === bid);
      return false;
    };
    // Tin đã gửi không sửa được. Tin mới: phải là bản mã hóa (máy chủ không nhận chữ thường), trừ dòng thông báo của nhóm
    const E = await e2eAll(), result = (full.chats.msgs || []).slice(), gone = full.chats.gone || {}, sysIds = new Map();
    for (const s of subMsgById.values()) {
      const had = fullMsgById.get(String(s.id));
      if (s.from === me && had && had.from !== me && canPost(String(s.tid))) { (ctx.dup = ctx.dup || []).push(Number(s.id)); continue; } // mã tin đã bị người khác dùng: báo để trình duyệt gửi lại bằng mã mới
      if (s.from !== me || had || (gone[s.id] && gone[s.id].slice(1).includes(me)) || !canPost(String(s.tid))) continue;
      const id = Number(s.id); if (!Number.isSafeInteger(id) || id <= 0 || id >= ctx.idMax) continue;
      const base = { id, tid: String(s.tid), from: me, by: String(s.by || '').slice(0, 120), ts: Math.min(Number(s.ts) || Date.now(), Date.now() + 60000) };
      if (s.sys) { const l = sysIds.get(base.tid) || []; l.push(base); sysIds.set(base.tid, l); continue; } // dòng thông báo nhóm: máy chủ tự ghi theo thay đổi thật ở dưới, không nhận nội dung gửi lên
      const c = cleanCipher(s);
      if (!c) { ctx.oldPage = true; continue; }
      if (s.reply && Number.isSafeInteger(Number(s.reply))) base.reply = Number(s.reply);
      const to = chatParts(Object.assign({}, full, { chats: Object.assign({}, full.chats, { groups: (full.chats.groups || []).concat((Array.isArray(sub.chats.groups) ? sub.chats.groups : []).filter((g) => g && g.created_by === me && !(full.chats.groups || []).some((x) => String(x.id) === String(g.id)))) }) }), base.tid, me);
      const k = {}; for (const w of to) if (okEnv(s.k[w]) && E[w] && E[w].kid === s.k[w][0]) k[w] = s.k[w].slice(0, 3);
      if (!k[me]) { ctx.badKey = true; continue; }
      // Ảnh kèm theo (đã mã hóa, tải lên trước): chỉ nhận file do chính mình tải và chưa thuộc tin nào
      const fs = (Array.isArray(s.f) ? s.f : []).slice(0, 20).map(String).filter((x) => CHAT_FILE.test(x));
      if (fs.length) {
        if (!ctx.chatFiles) { ctx.chatFiles = new Map((await store.listChatFiles()).map((x) => [x.key, x.owner])); for (const m of full.chats.msgs) if (m.f) m.f.forEach((x) => ctx.chatFiles.delete(x)); }
        const f = [...new Set(fs)].filter((x) => ctx.chatFiles.get(x) === me); f.forEach((x) => ctx.chatFiles.delete(x));
        if (f.length) base.f = f;
      }
      result.push(Object.assign(base, c, { to, k }));
    }
    out.chats.msgs = result;
    out.chats.reads = clone(full.chats.reads || {});
    if (sub.chats.reads && sub.chats.reads[me] && typeof sub.chats.reads[me] === 'object') out.chats.reads[me] = sub.chats.reads[me];
    // Ẩn / ghim cuộc trò chuyện: riêng từng người
    for (const f of ['hidden', 'pins']) {
      out.chats[f] = clone(full.chats[f] || {});
      if (sub.chats[f] && sub.chats[f][me] !== undefined && typeof sub.chats[f][me] === 'object') out.chats[f][me] = sub.chats[f][me];
    }
    // Nhóm: người lập nhóm đổi tên / thêm bớt thành viên / xóa nhóm; thành viên chỉ tự rời nhóm
    const okMembers = (a) => [...new Set((Array.isArray(a) ? a : []).map(String).filter((k) => /^[ucp]:\d+$/.test(k)))].slice(0, 500);
    const subGroups = new Map((Array.isArray(sub.chats.groups) ? sub.chats.groups : []).filter((g) => g && g.id != null).map((g) => [String(g.id), g]));
    const goneTids = new Set();
    out.chats.groups = [];
    const sysSay = (g, act, more) => { const b = (sysIds.get('g:' + g.id) || []).shift(); if (b) result.push(Object.assign(b, { sys: true, act, text: 'Thông tin nhóm đã thay đổi' }, more)); };
    for (const g of clone(full.chats.groups || [])) {
      const q = subGroups.get(String(g.id)), mem = Array.isArray(g.members) ? g.members : [];
      subGroups.delete(String(g.id));
      if (!q) {
        if (g.created_by === me && Array.isArray(sub.chats.groups) && g._v != null && ctx.hasBase && g._v <= ctx.base) { goneTids.add('g:' + g.id); continue; }
        out.chats.groups.push(g); continue;
      }
      if (g.created_by === me && (Number(q._v) || 0) >= (Number(g._v) || 0)) {
        const members = okMembers(q.members), name = String(q.name || g.name || '').slice(0, 80);
        if (name !== g.name) sysSay(g, 'name', { nm: name });
        const add = members.filter((k) => !mem.includes(k)), del = mem.filter((k) => !members.includes(k)); if (add.length) sysSay(g, 'add', { ks: add }); if (del.length) sysSay(g, 'del', { ks: del });
        if (name !== g.name || JSON.stringify(members) !== JSON.stringify(mem)) { g.name = name; g.members = members; g._v = ctx.seq; }
      } else if (mem.includes(me) && Array.isArray(q.members) && !q.members.includes(me)) { sysSay(g, 'left', {}); g.members = mem.filter((k) => k !== me); g._v = ctx.seq; }
      if (g._v == null) g._v = ctx.seq;
      if (g.members && !g.members.length) { goneTids.add('g:' + g.id); continue; }
      out.chats.groups.push(g);
    }
    for (const g of subGroups.values()) {
      if (g._v != null || g.created_by !== me || !Number.isSafeInteger(Number(g.id)) || Number(g.id) >= ctx.idMax) continue;
      const ng = { id: g.id, name: String(g.name || '').slice(0, 80), members: okMembers([me].concat(g.members || [])), created_by: me, created_at: Number(g.created_at) || Date.now(), _v: ctx.seq };
      out.chats.groups.push(ng); sysSay(ng, 'new', { nm: ng.name, ks: ng.members.filter((k) => k !== me) });
    }
    if (goneTids.size) out.chats.msgs = out.chats.msgs.filter((m) => !goneTids.has(String(m.tid)));
  }

  // ---- 4.5 NHẬT KÝ (trong Ban: chỉ nối thêm; Admin chính: xóa từng dòng / xóa sạch / đánh dấu đã khôi phục) ----
  if (Array.isArray(sub.audit)) {
    const fullIds = new Set((full.audit || []).map((l) => String(l.id)));
    const del = new Set(isAdmin && Array.isArray(sub.audit_del) ? sub.audit_del.map(String) : []);
    out.audit = clone(full.audit || []).filter((l) => l && !del.has(String(l.id)));
    if (isAdmin) {
      const done = new Set(sub.audit.filter((l) => l && l.restored).map((l) => String(l.id)));
      out.audit.forEach((l) => { if (done.has(String(l.id))) l.restored = true; });
    }
    let added = 0;
    for (const l of sub.audit) {
      // Dòng đã có _v tức là từng lưu ở máy chủ: nay không còn = đã bị xóa → bản cũ của máy khác không được đưa lại
      if (l && l.id != null && l._v == null && !fullIds.has(String(l.id)) && !del.has(String(l.id)) && (isAdmin || Number(l.board_id) === bid)) {
        const row = isAdmin ? l : cleanAudit(l, actor, label, bid);
        if (!isAdmin && ++added > 100) break;
        out.audit.push(row); fullIds.add(String(l.id));
      }
    }
    // admin có thể xóa sạch nhật ký
    if (isAdmin && sub.audit.length === 0) out.audit = [];
    // Đánh dấu đã lưu + xếp mới nhất lên đầu
    const tk = (l) => { const m = /^(\d{2})\/(\d{2})\/(\d{4})\s+(\d{2}):(\d{2})/.exec(String(l.time || '')); return m ? Number(m[3] + m[2] + m[1] + m[4] + m[5]) : 0; };
    out.audit.forEach((l) => { if (l._v == null) l._v = ctx.seq; });
    out.audit.sort((a, b) => (tk(b) - tk(a)) || ((Number(b.id) || 0) - (Number(a.id) || 0)));
  }

  // ---- 4.6 CẤU HÌNH BAN / CƠ CẤU / QUY TRÌNH: admin (mọi Ban); admin_sub & Bộ phận Hành chính (Ban của mình) ----
  if (Array.isArray(sub.boards)) {
    if (isAdmin) out.boards = sub.boards;
    else if (actor.type === 'staff' && ['admin_sub', 'admin_office'].includes(actor.role)) {
      out.boards = full.boards.map((b) => { const s = sub.boards.find((x) => Number(x.id) === Number(b.id)); return (s && Number(b.id) === bid) ? s : b; });
    }
  }

  out.nextId = nextId();
  return out;
}

// ====================================================================
// 5. API
// ====================================================================
const fail500 = (res, e) => { console.error('Lỗi API:', e && e.stack || e); if (!res.headersSent) res.status(500).json({ error: 'server', message: 'Máy chủ gặp lỗi khi xử lý. Vui lòng thử lại.' }); };
// Bọc lỗi chung: mọi lỗi trong hàm xử lý đều trả 500, không làm sập máy chủ
const h = (fn) => (req, res, next) => Promise.resolve().then(() => fn(req, res, next)).catch((e) => fail500(res, e));

// Lớp bảo vệ của trình duyệt cho mọi phản hồi
const CSP = ["default-src 'self'", "script-src 'self' 'unsafe-inline' blob: https://cdn.jsdelivr.net https://cdnjs.cloudflare.com", "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com",
  "font-src 'self' data: https://fonts.gstatic.com", "img-src 'self' data: blob: https:", "connect-src 'self' data: blob:", "frame-src 'self' blob: data:", "worker-src 'self' blob:", "media-src 'self' blob: data:",
  "object-src 'none'", "base-uri 'none'", "form-action 'self'", "frame-ancestors 'self'"].join('; ');
app.use((req, res, next) => {
  res.set({ 'X-Content-Type-Options': 'nosniff', 'X-Frame-Options': 'SAMEORIGIN', 'Referrer-Policy': 'strict-origin-when-cross-origin', 'Content-Security-Policy': CSP });
  if (req.secure) res.set('Strict-Transport-Security', 'max-age=15552000');
  next();
});
// Lệnh ghi chỉ nhận từ chính trang này (chặn trang web khác mượn phiên đăng nhập)
app.use('/api', (req, res, next) => {
  const o = req.headers.origin;
  if (!['GET', 'HEAD', 'OPTIONS'].includes(req.method) && o) {
    let host = ''; try { host = new URL(o).host; } catch (_) { host = ''; }
    if (host !== req.headers.host && host !== String(req.headers['x-forwarded-host'] || '').split(',')[0].trim()) return res.status(403).json({ error: 'origin', message: 'Yêu cầu không đến từ trang này.' });
  }
  res.set('Cache-Control', 'no-store');
  next();
});
app.use('/api', async (req, res, next) => { try { await store.init(); next(); } catch (e) { console.error('Lỗi kết nối cơ sở dữ liệu:', e.message); res.status(503).json({ error: 'db', message: 'Chưa kết nối được cơ sở dữ liệu.' }); } });
const smallJson = express.json({ limit: '32kb' });  // đăng nhập, đổi mật khẩu…
const midJson = express.json({ limit: '400kb' });
const jsonBody = express.json({ limit: '50mb' });   // chỉ dùng SAU khi đã kiểm tra đăng nhập
// Kiểm tra đăng nhập TRƯỚC khi nhận nội dung lớn
const needAuth = h(async (req, res, next) => {
  const a = await getActor(req);
  if (!a) return res.status(401).json({ error: 'auth', message: 'Phiên đăng nhập đã hết hiệu lực. Vui lòng đăng nhập lại.' });
  if (a.mc) return res.status(403).json({ error: 'must_change', message: 'Cần đổi mật khẩu mặc định trước khi sử dụng. Nếu không thấy ô đổi mật khẩu: trang đang là bản cũ, hãy nhấn Ctrl + F5 rồi đăng nhập lại (trên Railway cần thay cả file index.html).' });
  req.actor = a; next();
});

// --- Công khai: chỉ để trình duyệt nhận biết có máy chủ API. Danh sách Ban chỉ hiện SAU khi đăng nhập ---
app.get('/api/public/boards', (req, res) => { res.json({ boards: [] }); });

// --- Đăng nhập ---
app.post('/api/login', smallJson, h(async (req, res) => {
  const { boardId, tab, username, password } = req.body || {};
  const uname = lc(username);
  const gate = loginGate(req, uname);
  if (!gate) return res.status(429).json(TOO_MANY);
  const db = await loadDB();
  const wantCtr = tab === 'contractor';
  // Nhà thầu: tài khoản tổng hoặc tài khoản cá nhân thuộc tài khoản tổng
  const u0 = db.users.find((x) => lc(x.username) === uname), c0 = db.contractors.find((x) => lc(x.username) === uname), us = u0 ? [{ a: u0 }] : [];
  const cs = c0 ? [{ a: c0, c: c0 }] : db.contractors.flatMap((c) => (c.people || []).filter((p) => p && p.password && lc(p.username) === uname).map((p) => ({ a: p, c, p }))).slice(0, 5);
  const list = !uname ? [] : wantCtr ? (cs.length ? cs : us) : (us.length ? us : cs);
  // Luôn so mật khẩu ít nhất 1 lần, câu báo lỗi như nhau → không dò được tên đăng nhập nào có thật
  let hit = null;
  for (const x of list.length ? list : [{}]) if (await bcrypt.compare(String(password || '').slice(0, 200), String((x.a && x.a.password) || DUMMY_HASH)) && x.a) { hit = x; break; }
  if (!hit) return res.status(401).json({ error: 'bad', message: wantCtr ? 'Tên đăng nhập hoặc mật khẩu Nhà thầu không đúng. Nếu tài khoản cá nhân chưa có mật khẩu, hãy nhờ tài khoản tổng hoặc Hành chính đặt giúp.' : 'Tên đăng nhập hoặc mật khẩu không đúng.' });
  gate.ok();
  const acc = hit.a, person = hit.p || null;
  if (!!hit.c !== wantCtr) { // đúng mật khẩu nhưng chọn nhầm tab
    return res.status(401).json(wantCtr ? { error: 'staff_tab', message: 'Đây là tài khoản nội bộ Ban QLDA. Vui lòng chuyển sang tab "Nhân sự Ban".' } : { error: 'ctr_tab', message: 'Đây là tài khoản Nhà thầu. Vui lòng chuyển sang tab "Nhà thầu".' });
  }
  if ((hit.c || acc).status === 'locked') return res.status(403).json({ error: 'locked', message: wantCtr ? 'Tài khoản tổng của Nhà thầu này đang bị tạm khóa.' : 'Tài khoản đang bị tạm khóa.' });
  if (person && !personOn(person)) return res.status(403).json(person.status === 'pending' ? { error: 'pending', message: 'Tài khoản cá nhân đang chờ Hành chính phê duyệt.' } : { error: 'locked', message: 'Tài khoản cá nhân đang bị tạm khóa.' });
  const mc = isEasyPw(password, acc.username), sg = mc ? '' : (acc.pw_new ? 'new' : (pwDue(acc) ? 'old' : '')), days = acc.pw_at ? Math.floor((Date.now() - acc.pw_at) / 864e5) : 0, pv = pwMark(acc.password);
  if (wantCtr) {
    const c = hit.c, actor = { type: 'contractor', contractorId: c.id, boardId: Number(c.board_id), actorId: person ? Number(person.id) : null, pv, mc };
    if (boardId != null && boardId !== '' && Number(c.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${acc.username}" không thuộc Ban QLDA đã chọn.` });
    await newSession(req, res, actor);
    await presTouch(actor, true);
    if (person) await withLock(async () => { const d = await loadDB(), p = accOf(d, actor); if (p) { p.last_at = vnTime(); await saveDB(d); } });
    const cb = db.boards.find((b) => Number(b.id) === Number(c.board_id));
    return res.json({ ok: true, e2e: (await e2eAll())[actorKey(actor)] || null, mustChange: mc, suggestChange: sg, pwDays: days, epoch: db.epoch, contractor: ctrFor(c, actor.actorId), person: person ? stripPerson(person) : null, board: cb ? { id: cb.id, name: cb.name } : null });
  }
  const u = acc;
  const freeBoard = u.role === 'admin_sub' && !(Number(u.board_id) > 0); // Admin phụ chưa gán Ban: chọn Ban sau khi đăng nhập
  if (u.role !== 'admin' && !freeBoard && boardId != null && boardId !== '' && Number(u.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${u.username}" không thuộc Ban QLDA đã chọn.` });
  // Đăng nhập trước, chọn Ban sau: Admin chính xem được mọi Ban; tài khoản khác gắn với Ban của mình
  const boardScope = u.role === 'admin' ? (Number(boardId) || Number((db.boards[0] || {}).id) || null) : (freeBoard ? (Number(boardId) || null) : Number(u.board_id));
  await newSession(req, res, { type: 'staff', userId: u.id, role: u.role, boardId: boardScope, pv, mc });
  await presTouch({ type: 'staff', userId: u.id }, true);
  return res.json({ ok: true, e2e: (await e2eAll())['u:' + u.id] || null, mustChange: mc, suggestChange: sg, pwDays: days, user: stripPwUser(u) });
}));

// --- Đổi Ban làm việc của phiên: Admin chính, hoặc Admin phụ chưa được gán Ban ---
app.post('/api/board-scope', needAuth, smallJson, h(async (req, res) => {
  const actor = req.actor;
  if (actor.type !== 'staff') return res.status(403).json({ error: 'forbidden' });
  const db = await loadDB();
  const u = db.users.find((x) => Number(x.id) === Number(actor.userId));
  const bd = db.boards.find((b) => Number(b.id) === Number((req.body || {}).boardId));
  if (!u || !bd) return res.status(400).json({ error: 'board', message: 'Ban QLDA không tồn tại.' });
  if (!(u.role === 'admin' || (u.role === 'admin_sub' && !(Number(u.board_id) > 0)))) return res.status(403).json({ error: 'forbidden', message: 'Tài khoản chỉ làm việc trong Ban được gán.' });
  await store.setSession(sidOf(req), sessOf(Object.assign({}, actor, { role: u.role, boardId: Number(bd.id) })), Date.now() + SESSION_TTL_MS);
  return res.json({ ok: true, boardId: Number(bd.id) });
}));

app.get('/api/me', h(async (req, res) => {
  const a = await getActor(req);
  if (!a) return res.json({ authed: false, actor: null });
  const { pv, mc, ...pub } = a;
  res.json({ authed: true, mustChange: !!mc, actor: pub });
}));

app.post('/api/logout', h(async (req, res) => {
  const t = sidOf(req);
  try { const a = await getActor(req); if (a) await presLeave(a); } catch (_) { /* bỏ qua */ }
  if (t) await store.delSession(t);
  res.setHeader('Set-Cookie', `${COOKIE}=; HttpOnly; Path=/; Max-Age=0; SameSite=Lax${isHttps(req) ? '; Secure' : ''}`);
  res.json({ ok: true });
}));

// --- Trạng thái hoạt động: trình duyệt báo "đang mở app", nhận lại trạng thái các tài khoản được xem ---
app.post('/api/ping', needAuth, smallJson, h(async (req, res) => {
  const actor = req.actor;
  if (req.body && req.body.leave) { await presLeave(actor); return res.json({ ok: true }); }
  await presTouch(actor);
  res.json({ now: Date.now(), ...presFor(await presDB(), actor) });
}));

// --- Tùy chỉnh giao diện riêng của từng tài khoản (cột ẩn/hiện, độ rộng cột, bộ lọc, giao diện tối…) ---
const PREF_PREFIX = DB_KEY + '_PREF:';
app.get('/api/prefs', needAuth, h(async (req, res) => {
  const r = await store.getKV(PREF_PREFIX + actorKey(req.actor));
  let prefs = null;
  try { prefs = r && r.value ? JSON.parse(r.value) : null; } catch (_) { prefs = null; }
  res.json({ prefs });
}));
app.post('/api/prefs', needAuth, midJson, h(async (req, res) => {
  const p = req.body && req.body.prefs;
  if (!p || typeof p !== 'object' || Array.isArray(p)) return res.status(400).json({ error: 'bad_prefs' });
  const str = JSON.stringify(p);
  if (str.length > 256 * 1024) return res.status(413).json({ error: 'too_large' });
  await store.setKV(PREF_PREFIX + actorKey(req.actor), str);
  res.json({ ok: true });
}));

// --- Kiểm tra tên đăng nhập còn trống (Admin / Hành chính tạo tài khoản: so trên toàn hệ thống, kể cả tài khoản ẩn) ---
app.get('/api/username-free', needAuth, h(async (req, res) => {
  const actor = req.actor;
  if (actor.type === 'staff' ? !['admin', 'admin_sub', 'admin_office'].includes(actor.role) : !!actor.actorId) return res.status(403).json({ error: 'forbidden' });
  const k = lc(req.query.u);
  if (!k) return res.json({ free: false });
  const db = await loadDB();
  res.json({ free: !db.users.some((x) => lc(x.username) === k) && !db.contractors.some((x) => lc(x.username) === k || (x.people || []).some((p) => p && lc(p.username) === k)) });
}));

// --- Đọc dữ liệu đã lọc theo người ---
app.get('/api/db', needAuth, h(async (req, res) => {
  const out = await withLock(async () => {
    const db = await loadDB();
    const row = await store.getKV(DB_KEY);
    const f = filterDB(db, req.actor);
    f.nextId = await reserveIds(db, ID_BLOCK); f.chats.keys = await pubKeys(db, req.actor); f.chats.pwNew = ownPw(db, req.actor);
    return { db: f, updated_at: row ? row.updated_at : null };
  });
  res.json(out);
}));

// --- Ghi dữ liệu: máy chủ kiểm quyền rồi gộp ---
app.post('/api/save', needAuth, jsonBody, h(async (req, res) => {
  const out = await withLock(async () => {
    const full = await loadDB();
    if (String((req.body && req.body.db && req.body.db.epoch) || '') !== String(full.epoch || '')) return null; // trang mở từ trước lần khôi phục dữ liệu
    const idStart = await reserveIds(full, 1000);
    let k = 0;
    const ctx = { newId: () => idStart + (k++), idMax: idStart + 1000 };
    const merged = await mergeDB(full, req.body && req.body.db, req.actor, ctx);
    if (ctx.oldPage || ctx.badKey) return { old: ctx.oldPage ? 1 : 2 };
    await hashPlainPasswords(merged);
    const updated_at = await saveDB(merged);
    await dropChatFiles(chatFilesOf(full), merged); // xóa nhóm → xóa cả ảnh
    const f = filterDB(merged, req.actor);
    f.nextId = await reserveIds(merged, ID_BLOCK); f.chats.keys = await pubKeys(merged, req.actor); f.chats.pwNew = ownPw(merged, req.actor);
    return { ok: true, db: f, updated_at, conflicts: ctx.conflicts || 0, dup: ctx.dup };
  });
  if (out && out.old === 2) return res.status(409).json({ error: 'e2e_key', message: 'Khóa tin nhắn của tài khoản đã đổi ở thiết bị khác. Vui lòng đăng xuất rồi đăng nhập lại.' });
  if (out && out.old) return res.status(409).json({ error: 'old_page', message: 'Trang đang mở là bản cũ, chưa mã hóa được tin nhắn. Hãy nhấn Ctrl + F5 để tải bản mới.' });
  if (!out) return res.status(409).json({ error: 'restored', message: 'Dữ liệu vừa được Admin khôi phục. Trang sẽ tải lại.' });
  res.json(out);
}));

// --- Tài khoản tổng Nhà thầu phân lại cá nhân phụ trách Hồ sơ (personId rỗng = chỉ tài khoản tổng xem) ---
app.post('/api/record-person', needAuth, smallJson, h(async (req, res) => {
  const a = req.actor, b = req.body || {};
  if (a.type !== 'contractor' || a.actorId) return res.status(403).json({ error: 'forbidden', message: 'Chỉ tài khoản tổng được phân lại người phụ trách.' });
  const r = await withLock(async () => {
    const db = await loadDB();
    const c = db.contractors.find((x) => Number(x.id) === Number(a.contractorId));
    const rec = c && db.records.find((x) => x && Number(x.id) === Number(b.id));
    if (!rec || !canWriteRecord(rec, a, false, c.company || c.name)) return { code: 404, body: { error: 'notfound', message: 'Không tìm thấy Hồ sơ.' } };
    const people = c.people || [], to = b.personId ? people.find((p) => p && Number(p.id) === Number(b.personId)) : null;
    if (b.personId && !(to && to.status === 'active')) return { code: 400, body: { error: 'person', message: 'Người này chưa hoạt động hoặc đã bị xóa.' } };
    const old = people.find((p) => p && Number(p.id) === Number(rec.person_id)), nid = to ? Number(to.id) : null;
    if ((Number(rec.person_id) || null) !== nid || (rec.person_id && !old)) {
      const id = await reserveIds(db, 2), nm = (p) => (p ? `${p.name} [@${p.username}]` : 'Tài khoản tổng'), time = vnTime();
      const text = `Phụ trách: ${nm(old)} → ${nm(to)}`;
      rec.person_id = nid;
      rec.history = (Array.isArray(rec.history) ? rec.history : []).concat([{ id, time, zone: (rec.history && rec.history.length && rec.history[rec.history.length - 1].zone) || 1, step: 'Phân lại phụ trách', actor: actorLabel(a), text }]);
      db.seq = (Number(db.seq) || 0) + 1; rec._v = db.seq; rec._by = actorKey(a);
      db.audit.unshift({ id: id + 1, time, board_id: rec.board_id, userName: actorLabel(a), mod: 'Giao nhận Hồ sơ', act: 'Phân lại phụ trách', detail: `${rec.doc_no} · ${text}`, restore: null, restored: false, hidden: false, _v: db.seq, _by: actorKey(a) });
      await saveDB(db);
    }
    return { code: 200, body: { ok: true, person_id: rec.person_id || null, history: rec.history, _v: rec._v, _by: rec._by } };
  });
  res.status(r.code).json(r.body);
}));

// --- Bên đang giữ xác nhận đã nhận Hồ sơ: bộ phận ở khâu đó, hoặc Nhà thầu khi được trả lại / trả kết quả ---
app.post('/api/record-received', needAuth, smallJson, h(async (req, res) => {
  const a = req.actor, id = Number((req.body || {}).id), isAdmin = a.type === 'staff' && a.role === 'admin';
  const r = await withLock(async () => {
    const db = await loadDB();
    const c = a.type === 'contractor' ? db.contractors.find((x) => Number(x.id) === Number(a.contractorId)) : null;
    const rec = db.records.find((x) => x && Number(x.id) === id);
    if (!rec || (a.type === 'contractor' && !c) || !canWriteRecord(rec, a, isAdmin, c && (c.company || c.name))) return { code: 404, body: { error: 'notfound', message: 'Không tìm thấy Hồ sơ.' } };
    const back = rec.stage === 'returned' || rec.stage === 'done';
    const may = a.type === 'contractor' ? back : (!back && rec.stage !== 'hc_pending' && (isAdmin || holdsStage(a.role, rec.stage)));
    if (!may) return { code: 403, body: { error: 'forbidden', message: 'Hồ sơ không ở chỗ bạn nên không xác nhận được.' } };
    if (!rec.recv) {
      const hid = await reserveIds(db, 2), time = vnTime(), by = actorLabel(a), hs = Array.isArray(rec.history) ? rec.history : [];
      const text = rec.stage === 'done' ? 'Nhà thầu xác nhận đã nhận kết quả' : `${rec.stage === 'returned' ? 'Nhà thầu' : rec.dept || 'Bộ phận'} xác nhận đã nhận Hồ sơ`;
      rec.recv = { by, time };
      rec.history = hs.concat([{ id: hid, time, zone: (hs.length && hs[hs.length - 1].zone) || 1, step: 'Đã nhận Hồ sơ', actor: by, text }]);
      db.seq = (Number(db.seq) || 0) + 1; rec._v = db.seq; rec._by = actorKey(a);
      db.audit.unshift({ id: hid + 1, time, board_id: rec.board_id, userName: by, mod: 'Giao nhận Hồ sơ', act: 'Đã nhận Hồ sơ', detail: `${rec.doc_no} · ${text}`, restore: null, restored: false, hidden: isAdmin, _v: db.seq, _by: actorKey(a) });
      await saveDB(db);
    }
    return { code: 200, body: { ok: true, recv: rec.recv, history: rec.history, _v: rec._v, _by: rec._by } };
  });
  res.status(r.code).json(r.body);
}));

// --- Đổi mật khẩu (kiểm mật khẩu cũ ở máy chủ). Đổi xong: mọi thiết bị khác đang đăng nhập tài khoản này bị đăng xuất ---
app.post('/api/change-password', smallJson, h(async (req, res) => {
  const actor = await getActor(req);
  if (!actor) return res.status(401).json({ error: 'auth', message: 'Phiên đăng nhập đã hết hiệu lực. Vui lòng đăng nhập lại.' });
  const { oldp, newp, e2e, e2eReset } = req.body || {};
  const gate = loginGate(req, 'chg:' + actorKey(actor));
  if (!gate) return res.status(429).json(TOO_MANY);
  const r = await withLock(async () => {
    const db = await loadDB();
    const acc = accOf(db, actor);
    if (!acc) return { code: 404, body: { error: 'notfound' } };
    if (!(await bcrypt.compare(String(oldp || '').slice(0, 200), String(acc.password || '')))) return { code: 400, body: { error: 'oldwrong', message: 'Mật khẩu hiện tại không đúng.' } };
    gate.ok();
    const np = String(newp || '');
    if (np.length < 8 || np.length > 72) return { code: 400, body: { error: 'weak', message: 'Mật khẩu mới tối thiểu 8 ký tự.' } };
    if (isEasyPw(np, acc.username) || np === String(oldp)) return { code: 400, body: { error: 'weak', message: 'Mật khẩu mới quá dễ đoán hoặc trùng mật khẩu cũ. Vui lòng chọn mật khẩu khác.' } };
    // Khóa đọc tin nhắn được bọc bằng mật khẩu → phải bọc lại bằng mật khẩu mới trong cùng lần đổi
    const E = await e2eAll(), mk = E[actorKey(actor)];
    if (mk && !e2eReset) {
      const w = cleanWrap(e2e && e2e.wrap);
      if (!w || String(e2e.kid) !== String(mk.kid)) return { code: 409, body: { error: 'old_page', message: 'Trang đang mở là bản cũ. Hãy nhấn Ctrl + F5 rồi đổi mật khẩu lại.' } };
      const pv = (Array.isArray(e2e.prev) ? e2e.prev : []).slice(0, 5).map((p) => ({ kid: String((p && p.kid) || ''), wrap: cleanWrap(p && p.wrap) }));
      if ((mk.prev || []).some((p) => !pv.some((q) => q.kid === p.kid && q.wrap))) return { code: 409, body: { error: 'old_page', message: 'Trang đang mở là bản cũ. Hãy nhấn Ctrl + F5 rồi đổi mật khẩu lại.' } };
      const keepPrev = pv.filter((q) => q.wrap && (mk.prev || []).some((p) => p.kid === q.kid)), nx = e2e.next, nw = nx && cleanWrap(nx.wrap);
      if (nx) { // khóa mới: ai biết mật khẩu cũ (người đặt mật khẩu ban đầu) cũng không đọc được tin về sau. Khóa cũ giữ tạm tới khi tin cũ được bọc lại xong
        if (!nw || nx.kid === mk.kid || !(await okPub(nx.kid, nx.pub))) return { code: 400, body: { error: 'key', message: 'Khóa tin nhắn không hợp lệ.' } };
        E[actorKey(actor)] = Object.assign({ kid: nx.kid, pub: nx.pub, wrap: nw, at: Date.now(), prev: [{ kid: mk.kid, wrap: w }].concat(keepPrev) }, mk.rst ? { rst: mk.rst } : {});
      } else { mk.wrap = w; if (mk.prev) mk.prev = keepPrev; }
    }
    acc.password = await bcrypt.hash(np, 10); acc.pw_at = Date.now(); delete acc.pw_new; delete acc.pw_ask;
    await saveDB(db, mk && !e2eReset ? E : null);
    await store.setSession(sidOf(req), sessOf(Object.assign({}, actor, { pv: pwMark(acc.password), mc: false })), Date.now() + SESSION_TTL_MS);
    return { code: 200, body: { ok: true } };
  });
  res.status(r.code).json(r.body);
}));

// --- Khóa tin nhắn của chính tài khoản. Phải nhập đúng mật khẩu đang dùng ---
async function e2eOwner(req, res) {
  const actor = await getActor(req);
  if (!actor) { res.status(401).json({ error: 'auth', message: 'Phiên đăng nhập đã hết hiệu lực. Vui lòng đăng nhập lại.' }); return null; }
  if (actor.mc) { res.status(403).json({ error: 'must_change', message: 'Cần đổi mật khẩu trước.' }); return null; }
  const gate = loginGate(req, 'chg:' + actorKey(actor));
  if (!gate) { res.status(429).json(TOO_MANY); return null; }
  const db = await loadDB();
  const acc = accOf(db, actor);
  if (!acc || !(await bcrypt.compare(String((req.body || {}).password || '').slice(0, 200), String(acc.password || '')))) { res.status(400).json({ error: 'pw', message: 'Mật khẩu không đúng.' }); return null; }
  gate.ok();
  return actorKey(actor);
}
app.post('/api/e2e/open', smallJson, h(async (req, res) => { const k = await e2eOwner(req, res); if (k) res.json({ e2e: (await e2eAll())[k] || null }); }));
app.post('/api/e2e', smallJson, h(async (req, res) => {
  const k = await e2eOwner(req, res); if (!k) return;
  const { kid, pub, wrap, old } = req.body || {}, w = cleanWrap(wrap);
  if (!w || !(await okPub(kid, pub))) return res.status(400).json({ error: 'key', message: 'Khóa tin nhắn không hợp lệ.' });
  const r = await withLock(async () => {
    const E = await e2eAll();
    if (E[k] && E[k].kid !== old) return { e2e: E[k] }; // thiết bị khác vừa tạo khóa trước → dùng khóa đó
    E[k] = Object.assign({ kid, pub, wrap: w, at: Date.now() }, E[k] ? { rst: Date.now() } : {}); // đang có khóa mà phải tạo lại = mật khẩu đã bị người khác đặt lại → báo cho người nhắn cùng
    const db = await loadDB();
    await store.setKV(E2E_KEY, JSON.stringify(E));
    if (await sealOld(db)) await saveDB(db);
    return { e2e: E[k] };
  });
  res.json(r);
}));
// --- Mở khóa giúp người tham gia chưa có khóa lúc tin được gửi (trình duyệt của người đọc được tin làm việc này) ---
// --- Sau khi đổi mật khẩu: bọc lại tin cũ của chính mình bằng khóa mới, xong thì xóa hẳn khóa cũ ---
app.post('/api/chat/rekey', needAuth, midJson, h(async (req, res) => {
  const me = actorKey(req.actor), items = Array.isArray(req.body && req.body.items) ? req.body.items.slice(0, 500) : [];
  res.json(await withLock(async () => {
    const db = await loadDB(), E = await e2eAll(), mk = E[me]; if (!mk) return { ok: false, done: true };
    const by = new Map(db.chats.msgs.map((m) => [Number(m.id), m])), see = threadTest(db, req.actor); let c = 0;
    for (const it of items) { const m = it && by.get(Number(it.id)); if (m && m.c && m.k[me] && m.k[me][0] !== mk.kid && okEnv(it.k) && it.k[0] === mk.kid && it.k[2]) { m.k[me] = it.k.slice(0, 3); c++; } }
    const old = new Set((mk.prev || []).map((p) => p.kid)), done = !db.chats.msgs.some((m) => m.c && m.k[me] && old.has(m.k[me][0]) && see(String(m.tid))), drop = done && mk.prev;
    if (drop) delete mk.prev;
    if (c) await saveDB(db, drop ? E : null); else if (drop) await store.setKV(E2E_KEY, JSON.stringify(E));
    return { ok: true, n: c, done };
  }));
}));
app.post('/api/chat/keys', needAuth, midJson, h(async (req, res) => {
  const me = actorKey(req.actor), items = Array.isArray(req.body && req.body.items) ? req.body.items.slice(0, 500) : [];
  const n = await withLock(async () => {
    const db = await loadDB(), E = await e2eAll(), by = new Map(db.chats.msgs.map((m) => [Number(m.id), m])), see = threadTest(db, req.actor); let c = 0;
    for (const it of items) {
      const m = it && by.get(Number(it.id));
      if (!m || !m.c || !m.k[me] || !see(String(m.tid)) || !it.k || typeof it.k !== 'object') continue;
      for (const w of m.to) if (!m.k[w] && E[w] && okEnv(it.k[w]) && it.k[w][0] === E[w].kid && it.k[w][2]) { m.k[w] = it.k[w].slice(0, 3); c++; }
    }
    if (c) await saveDB(db);
    return c;
  });
  res.json({ ok: true, added: n });
}));
// --- Ảnh, file (PDF, Word, Excel…) trong tin nhắn: trình duyệt mã hóa trước khi tải lên, máy chủ chỉ giữ dãy byte không đọc được ---
// Không giới hạn dung lượng: file lớn được chia khúc 8 MB, khúc đầu mang mã file, các khúc sau là <mã>.<số>. Nhờ vậy máy chủ không bao giờ giữ cả file trong bộ nhớ
const CHAT_PART = 8 * 1048576 + 64, chatRaw = express.raw({ type: '*/*', limit: CHAT_PART }), chatUps = new Map();
const chatUpOk = (req, res, next) => { // chỉ chặn vòng lặp hỏng: 20000 khúc / giờ mỗi tài khoản
  const me = actorKey(req.actor), now = Date.now(); let u = chatUps.get(me); if (!u || now - u.t > 36e5) chatUps.set(me, u = { t: now, n: 0 });
  if (++u.n > 20000) return res.status(429).json({ error: 'many', message: 'Gửi quá nhiều file trong một giờ. Vui lòng thử lại sau.' });
  next();
};
const chatPut = async (req, res, key) => {
  const buf = Buffer.isBuffer(req.body) ? req.body : null;
  if (!buf || buf.length < 17) return res.status(400).json({ error: 'empty', message: 'File trống.' });
  await store.setFile(key, actorKey(req.actor), 'application/octet-stream', buf.length, buf);
  res.json({ ok: true, key });
};
app.post('/api/chat/file', needAuth, chatUpOk, chatRaw, h((req, res) => chatPut(req, res, 'chat.' + Date.now() + '.' + crypto.randomBytes(12).toString('hex'))));
app.post('/api/chat/file/:key/:n', needAuth, h(async (req, res, next) => { // khúc tiếp theo: chỉ người đã tải khúc đầu
  if (!CHAT_FILE.test(req.params.key) || !/^[1-9]\d{0,5}$/.test(req.params.n) || (await store.fileOwner(req.params.key)) !== actorKey(req.actor)) return res.status(404).json({ error: 'notfound', message: 'Không tìm thấy file.' });
  next();
}), chatUpOk, chatRaw, h((req, res) => chatPut(req, res, req.params.key + '.' + req.params.n)));
app.get('/api/chat/file/:key/:n?', needAuth, h(async (req, res) => {
  const none = () => res.status(404).json({ error: 'notfound', message: 'Không tìm thấy file.' });
  const k = String(req.params.key), me = actorKey(req.actor);
  if (!CHAT_FILE.test(k) || (req.params.n != null && !/^[1-9]\d{0,5}$/.test(req.params.n))) return none();
  const db = await loadDB(), m = db.chats.msgs.find((x) => x && x.f && x.f.includes(k));
  if (!m || !m.to.includes(me) || !threadTest(db, req.actor)(String(m.tid))) return none(); // đã rời / bị đưa ra khỏi nhóm: không tải được nữa
  const row = await store.getFile(req.params.n ? k + '.' + req.params.n : k); if (!row || !row.data) return none();
  res.set({ 'Content-Type': 'application/octet-stream', 'Content-Disposition': 'attachment', 'Cache-Control': 'private, no-store' }).send(row.data);
}));
// --- Xóa / thu hồi tin nhắn: nội dung mất hẳn với mọi người, không giữ bản sao ---
//     gid: cả nhóm (người lập) · ids: thu hồi tin của chính mình · tid: cả cuộc trò chuyện riêng (một trong hai người)
app.post('/api/chat/delete', needAuth, midJson, h(async (req, res) => {
  const me = actorKey(req.actor), b = req.body || {};
  const ids = new Set((Array.isArray(b.ids) ? b.ids : []).slice(0, 2000).map(Number)), tid = String(b.tid || '');
  if (tid && !(tid.startsWith('dm:') && threadHasKey(tid, me))) return res.status(403).json({ error: 'forbidden', message: 'Chỉ xóa được cuộc trò chuyện riêng của mình.' });
  const n = await withLock(async () => {
    const db = await loadDB(), had = chatFilesOf(db);
    if (b.gid != null) { // xóa nhóm: chỉ người lập
      const g = db.chats.groups.find((x) => String(x.id) === String(b.gid)); if (!g || g.created_by !== me) return -1;
      db.chats.groups = db.chats.groups.filter((x) => x !== g);
      const n = chatDrop(db, (m) => m.tid === 'g:' + g.id);
      await saveDB(db); await dropChatFiles(had, db);
      return n;
    }
    const c = tid ? chatDrop(db, (m) => m.tid === tid) : chatRecall(db, me, ids);
    // Tin vừa bấm gửi rồi xóa ngay, chưa kịp tới máy chủ → nhớ mã để không nhận nữa
    if (!tid) { const have = new Set(db.chats.msgs.map((m) => Number(m.id))); ids.forEach((id) => { if (!Number.isSafeInteger(id) || id <= 0 || have.has(id)) return; const g = db.chats.gone[id]; if (!g) db.chats.gone[id] = [Date.now(), me]; else if (!g.slice(1).includes(me)) g.push(me); }); } // không ghi đè dấu của người khác
    if (tid) for (const f of ['reads', 'hidden']) for (const o of Object.values(db.chats[f] || {})) if (o) delete o[tid];
    await saveDB(db); await dropChatFiles(had, db);
    return c;
  });
  if (n < 0) return res.status(403).json({ error: 'forbidden', message: 'Chỉ người lập nhóm mới xóa được nhóm.' });
  res.json({ ok: true, deleted: n });
}));

// --- Bấm "Để sau" ở thông báo đổi mật khẩu định kỳ → 60 ngày nữa mới nhắc lại ---
app.post('/api/pw-later', needAuth, smallJson, h(async (req, res) => {
  const a = req.actor;
  await withLock(async () => {
    const db = await loadDB();
    const acc = accOf(db, a);
    if (acc && pwDue(acc)) { acc.pw_ask = Date.now(); await saveDB(db); }
  });
  res.json({ ok: true });
}));

// --- File của Hồ sơ giao nhận: ai xem được Hồ sơ thì xem được file. Tối đa 200 MB / file, chia khúc 8 MB ---
const REC_EXT = new Set('pdf doc docx xls xlsx xlsm csv ppt pptx txt rtf odt ods odp dwg dxf zip rar 7z jpg jpeg png webp gif bmp heic heif'.split(' '));
const recUps = new Map(), recRaw = express.raw({ type: '*/*', limit: 8 * 1048576 });
const recUpOk = (req, res, next) => { // chặn đổ đầy ổ đĩa: 1000 khúc / giờ mỗi tài khoản
  const me = actorKey(req.actor), now = Date.now(); let u = recUps.get(me); if (!u || now - u.t > 36e5) recUps.set(me, u = { t: now, n: 0 });
  if (++u.n > 1000) return res.status(429).json({ error: 'many', message: 'Tải lên quá nhiều file trong một giờ. Vui lòng thử lại sau.' });
  next();
};
const recPut = async (req, res, key, base) => {
  const buf = Buffer.isBuffer(req.body) ? req.body : null;
  if (!buf || !buf.length) return res.status(400).json({ error: 'empty', message: 'File trống.' });
  await store.setFile(key, key, 'application/octet-stream', buf.length, buf);
  res.json({ ok: true, key: base });
};
const recNone = (res) => res.status(404).json({ error: 'notfound', message: 'Không tìm thấy file.' });
const REC_N = /^([1-9]|1\d|2[0-4])$/;
app.post('/api/rec-file', needAuth, (req, res, next) => (REC_EXT.has(String(req.query.ext)) ? next() : res.status(415).json({ error: 'type', message: 'Loại file này không được nhận.' })), recUpOk, recRaw, h((req, res) => {
  const key = `hs.${recMark(req.actor)}.${Date.now()}.${crypto.randomBytes(12).toString('hex')}.${req.query.ext}`; return recPut(req, res, key, key);
}));
app.post('/api/rec-file/:key/:n', needAuth, h(async (req, res, next) => { // khúc tiếp theo: chỉ người tải khúc đầu, và Hồ sơ chưa dùng file này (đã nộp thì không sửa ruột file được)
  const k = String(req.params.key); if (!REC_FILE.test(k) || !REC_N.test(req.params.n) || !k.startsWith('hs.' + recMark(req.actor) + '.')) return recNone(res);
  await loadDB(); if (IDX.rec.has(k)) return res.status(409).json({ error: 'used', message: 'File đã được nộp, không ghi đè.' });
  next();
}), recUpOk, recRaw, h((req, res) => recPut(req, res, req.params.key + '.' + req.params.n, req.params.key)));
app.get('/api/rec-file/:key/:n?', needAuth, h(async (req, res) => {
  const k = String(req.params.key), a = req.actor; if (!REC_FILE.test(k) || (req.params.n != null && !REC_N.test(req.params.n))) return recNone(res);
  const me = IDX.acct.get(actorKey(a)), can = () => isAdminActor(a) || (IDX.rec.get(k) || []).some((r) => canWriteRecord(r, a, false, (me && me.company) || '__none__'));
  if (!can()) { await loadDB(); if (!can() && (IDX.rec.has(k) || !k.startsWith('hs.' + recMark(a) + '.'))) return recNone(res); } // chưa nộp: chỉ người tải lên xem được
  const row = await store.getFile(req.params.n ? k + '.' + req.params.n : k); if (!row || !row.data) return recNone(res);
  res.set({ 'Content-Type': 'application/octet-stream', 'Content-Disposition': 'attachment', 'Cache-Control': 'private, no-store' }).send(row.data);
}));
// Không còn Hồ sơ nào dùng: giữ thêm 7 ngày (lỡ xóa nhầm còn khôi phục được) rồi mới xóa hẳn
async function sweepRecFiles(db) {
  const used = new Set((db.records || []).flatMap(recKeys)), row = await store.getKV('rec_files_gone'), now = Date.now(); let old = {}; try { old = JSON.parse(row.value) || {}; } catch (_) { /* chưa có */ }
  const gone = {}; for (const f of await store.listFiles()) { if (!f.key.startsWith('hs.')) continue; const k = f.key.split('.').slice(0, 5).join('.'); if (used.has(k)) continue; gone[k] = old[k] || now; if (now - gone[k] > REC_KEEP) await store.delFile(f.key); }
  if (JSON.stringify(gone) !== JSON.stringify(old)) await store.setKV('rec_files_gone', JSON.stringify(gone));
}
const REC_KEEP = 7 * 864e5;

// --- File đính kèm của Kho lưu trữ ---
//     Xem: người được xem tài liệu chứa file đó. Tải lên / xóa: Hành chính của Ban và Admin chính.
const rawFile = express.raw({ type: '*/*', limit: '35mb' });
const FILE_MIME = /^(application\/pdf|image\/(png|jpe?g|gif|webp|bmp|heic|heif|avif))$/i;
const isAdminActor = (a) => a.type === 'staff' && a.role === 'admin';
const canPutFiles = (a) => a.type === 'staff' && ['admin', 'admin_office'].includes(a.role);
const fileKey = (req, res, next) => (/^(?!chat\.|hs\.)[\w.-]{6,160}$/.test(req.params.key) ? next() : res.status(400).json({ error: 'key', message: 'Mã file không hợp lệ.' }));
async function fileRefs(key) { let r = IDX.files.get(key); if (!r) { await loadDB(); r = IDX.files.get(key); } return r || []; }
function canReadFile(a, refs) {
  if (isAdminActor(a)) return true;
  const bid = bidOf(a);
  if (a.type === 'staff') return refs.length ? refs.some((d) => d.board === bid) : canPutFiles(a);
  const me = IDX.acct.get(actorKey(a));
  return !!me && refs.some((d) => d.board === bid && !d.internal && d.contractor === me.company && (!a.actorId || IDX.own.get(d.rec) === Number(a.actorId)));
}
// Ghi đè / xóa: file chưa gắn tài liệu nào, hoặc mọi tài liệu chứa file đều thuộc Ban mình
const canChangeFile = (a, refs) => canPutFiles(a) && (isAdminActor(a) || refs.every((d) => d.board === bidOf(a)));
app.put('/api/files/:key', needAuth, fileKey, h(async (req, res, next) => {
  if (!canPutFiles(req.actor)) return res.status(403).json({ error: 'forbidden', message: 'Tài khoản không có quyền tải file lên Kho lưu trữ.' });
  if ((await fileRefs(req.params.key)).length) return res.status(409).json({ error: 'exists', message: 'File này đã được dùng trong Kho, không ghi đè.' });
  next();
}), rawFile, h(async (req, res) => {
  const buf = Buffer.isBuffer(req.body) ? req.body : Buffer.from([]);
  if (!buf.length) return res.status(400).json({ error: 'empty', message: 'Nội dung file trống.' });
  let name = req.params.key;
  if (req.headers['x-file-name']) { try { name = decodeURIComponent(String(req.headers['x-file-name'])); } catch (_) { name = String(req.headers['x-file-name']); } }
  const mime = String(req.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
  if (!FILE_MIME.test(mime)) return res.status(415).json({ error: 'type', message: 'Chỉ nhận file PDF hoặc ảnh.' });
  await store.setFile(req.params.key, name.slice(0, 300), mime, buf.length, buf);
  res.json({ ok: true, key: req.params.key, size: buf.length });
}));
app.get('/api/files/:key', needAuth, fileKey, h(async (req, res) => {
  const none = () => res.status(404).json({ error: 'notfound', message: 'Không tìm thấy file.' });
  if (!canReadFile(req.actor, await fileRefs(req.params.key))) return none();
  const row = await store.getFile(req.params.key);
  if (!row || !row.data) return none();
  const name = row.name || req.params.key, safe = FILE_MIME.test(String(row.mime_type || ''));
  res.set('Content-Type', safe ? row.mime_type : 'application/octet-stream'); // file lạ: chỉ tải về, trình duyệt không chạy
  res.set('X-File-Name', encodeURIComponent(name));
  res.set('Content-Disposition', `${safe ? 'inline' : 'attachment'}; filename*=UTF-8''${encodeURIComponent(name)}`);
  res.set('Content-Security-Policy', "default-src 'none'; frame-ancestors 'self'");
  res.set('Cache-Control', 'private, no-store');
  res.send(row.data);
}));
app.delete('/api/files/:key', needAuth, fileKey, h(async (req, res) => {
  if (!canChangeFile(req.actor, await fileRefs(req.params.key))) return res.status(403).json({ error: 'forbidden', message: 'Tài khoản không có quyền xóa file này.' });
  await store.delFile(req.params.key);
  res.json({ ok: true });
}));

// ====================================================================
// 5B. SAO LƯU TỰ ĐỘNG vào kho chứa file (Railway Storage Bucket, chuẩn S3)
//     backup/2026-12/2026-12-22_020000_tu-dong.json.gz  = toàn bộ dữ liệu ứng dụng
//     files/<mã file>                                   = PDF, ảnh của Kho lưu trữ (mỗi file chỉ tải lên 1 lần)
// ====================================================================
const envOf = (...names) => { for (const n of names) { const v = String(process.env[n] || '').trim(); if (v) return v; } return ''; };
const S3 = {
  endpoint: envOf('AWS_ENDPOINT_URL_S3', 'AWS_ENDPOINT_URL', 'AWS_S3_ENDPOINT', 'S3_ENDPOINT', 'BUCKET_ENDPOINT', 'ENDPOINT'),
  bucket: envOf('AWS_S3_BUCKET_NAME', 'AWS_BUCKET_NAME', 'AWS_S3_BUCKET', 'AWS_BUCKET', 'S3_BUCKET_NAME', 'S3_BUCKET', 'BUCKET_NAME', 'BUCKET'),
  region: envOf('AWS_DEFAULT_REGION', 'AWS_REGION', 'S3_REGION', 'BUCKET_REGION', 'REGION') || 'auto',
  id: envOf('AWS_ACCESS_KEY_ID', 'S3_ACCESS_KEY_ID', 'BUCKET_ACCESS_KEY_ID', 'ACCESS_KEY_ID'),
  secret: envOf('AWS_SECRET_ACCESS_KEY', 'S3_SECRET_ACCESS_KEY', 'BUCKET_SECRET_ACCESS_KEY', 'SECRET_ACCESS_KEY'),
  style: /^(path|virtual)/i.test(envOf('AWS_S3_URL_STYLE', 'S3_URL_STYLE', 'URL_STYLE')) ? envOf('AWS_S3_URL_STYLE', 'S3_URL_STYLE', 'URL_STYLE').toLowerCase().slice(0, 4) : '' // '' = tự dò
};
const s3Missing = () => [['AWS_ENDPOINT_URL', S3.endpoint], ['AWS_S3_BUCKET_NAME', S3.bucket], ['AWS_ACCESS_KEY_ID', S3.id], ['AWS_SECRET_ACCESS_KEY', S3.secret]].filter((x) => !x[1]).map((x) => x[0]);
const sha256 = (b) => crypto.createHash('sha256').update(b).digest('hex');
const hmac = (k, s) => crypto.createHmac('sha256', k).update(s).digest();
const enc3986 = (s) => encodeURIComponent(s).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());
// Một yêu cầu S3 đã ký (AWS Signature V4)
async function s3Send(style, method, key, { query = {}, body = null, headers = {}, ms = 180000 } = {}) {
  const base = new URL(/^https?:\/\//i.test(S3.endpoint) ? S3.endpoint : 'https://' + S3.endpoint);
  const host = style === 'virt' ? S3.bucket + '.' + base.host : base.host;
  const uri = (base.pathname.replace(/\/+$/, '') + (style === 'virt' ? '' : '/' + enc3986(S3.bucket)) + '/' + key.split('/').map(enc3986).join('/')) || '/';
  const qs = Object.keys(query).sort().map((k) => enc3986(k) + '=' + enc3986(query[k])).join('&');
  const amz = new Date().toISOString().replace(/[:-]|\.\d{3}/g, ''), day = amz.slice(0, 8), hash = sha256(body || '');
  const hs = Object.assign({}, headers, { host, 'x-amz-content-sha256': hash, 'x-amz-date': amz });
  const names = Object.keys(hs).sort(), signed = names.join(';'), scope = `${day}/${S3.region}/s3/aws4_request`;
  const canon = [method, uri, qs, names.map((n) => n + ':' + String(hs[n]).trim() + '\n').join(''), signed, hash].join('\n');
  const k = hmac(hmac(hmac(hmac('AWS4' + S3.secret, day), S3.region), 's3'), 'aws4_request');
  const sig = crypto.createHmac('sha256', k).update(['AWS4-HMAC-SHA256', amz, scope, sha256(canon)].join('\n')).digest('hex');
  const { host: _h, ...out } = hs;
  out.authorization = `AWS4-HMAC-SHA256 Credential=${S3.id}/${scope}, SignedHeaders=${signed}, Signature=${sig}`;
  return fetch(`${base.protocol}//${host}${uri}${qs ? '?' + qs : ''}`, { method, headers: out, body: body || undefined, signal: AbortSignal.timeout(ms), redirect: 'error' });
}
const s3Err = async (r) => { const t = await r.text().catch(() => ''); const c = (/<Code>([^<]+)/.exec(t) || [])[1] || ''; return Object.assign(new Error(`Kho trả lỗi ${r.status}${c ? ' ' + c : ''}`), { status: r.status, s3code: c }); };
const s3NetErr = (e) => Object.assign(new Error(e && e.name === 'TimeoutError' ? 'Kho không phản hồi (quá thời gian chờ)' : 'Không kết nối được tới kho' + (e && e.cause && e.cause.code ? ` (${e.cause.code})` : '')), { net: true });
async function s3Call(method, key, opt) {
  let last;
  for (let i = 0; i < 3; i++) {
    if (i) await new Promise((r) => setTimeout(r, 700 * i * i));
    let r;
    try { r = await s3Send(S3.style, method, key, opt); } catch (e) { last = s3NetErr(e); continue; }
    if (r.ok) return r;
    last = await s3Err(r);
    if (r.status < 500 && r.status !== 429) break;
  }
  throw last;
}
// Kho mới dùng địa chỉ dạng <kho>.<máy chủ>, kho cũ dùng <máy chủ>/<kho> → thử lần lượt, nhớ kiểu dùng được
async function s3Ready() {
  const miss = s3Missing();
  if (miss.length) throw new Error('Chưa nối kho sao lưu: thiếu biến ' + miss.join(', '));
  if (S3.style) return;
  let first;
  for (const st of ['virt', 'path']) {
    try { const r = await s3Send(st, 'GET', '', { query: { 'list-type': '2', 'max-keys': '1' }, ms: 15000 }); if (r.ok) { await r.text(); S3.style = st; return; } const e = await s3Err(r); if (!first || first.net) first = e; } catch (e) { first = first || s3NetErr(e); }
  }
  throw first;
}
const unXml = (s) => s.replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');
async function s3List(prefix) {
  const out = []; let token = '';
  for (let p = 0; p < 500; p++) {
    const q = { 'list-type': '2', prefix }; if (token) q['continuation-token'] = token;
    const t = await (await s3Call('GET', '', { query: q })).text();
    for (const m of t.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) out.push({ key: unXml((/<Key>([\s\S]*?)<\/Key>/.exec(m[1]) || [])[1] || ''), size: Number((/<Size>(\d+)/.exec(m[1]) || [])[1]) || 0 });
    token = unXml((/<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/.exec(t) || [])[1] || '');
    if (!token) break;
  }
  return out;
}
const s3Get = async (key) => Buffer.from(await (await s3Call('GET', key)).arrayBuffer());

const zlib = require('zlib');
const gzip = require('util').promisify(zlib.gzip), gunzip = require('util').promisify(zlib.gunzip);
const BK_KEY = DB_KEY + ':backup';
const BK_KINDS = { 'tu-dong': 30, 'thu-cong': 30, 'truoc-khoi-phuc': 10 }; // loại → số bản giữ lại
const BK_RE = /^backup\/\d{4}-\d{2}\/(\d{4}-\d{2}-\d{2})_(\d{2})(\d{2})(\d{2})_(tu-dong|thu-cong|truoc-khoi-phuc)\.json\.gz$/;
const BK_HOUR = 2; // giờ Việt Nam
const vnIso = (t) => new Date((t || Date.now()) + 7 * 3600 * 1000).toISOString();
const vnTime = (t) => { const s = vnIso(t); return `${s.slice(8, 10)}/${s.slice(5, 7)}/${s.slice(0, 4)} ${s.slice(11, 16)}`; };
const BK = { busy: false, files: null, filesRun: false }; // busy: đang ghi dữ liệu / khôi phục; files: tiến độ chép PDF, ảnh
async function bkState() { const r = await store.getKV(BK_KEY); try { return (r && JSON.parse(r.value)) || {}; } catch (_) { return {}; } }
async function bkMark(o) { await store.setKV(BK_KEY, JSON.stringify(Object.assign(await bkState(), o))); }
async function bkList() {
  return (await s3List('backup/')).map((o) => { const m = BK_RE.exec(o.key); return m && { key: o.key, size: o.size, kind: m[5], at: `${m[1].split('-').reverse().join('/')} ${m[2]}:${m[3]}`, sort: m[1] + m[2] + m[3] + m[4] }; })
    .filter(Boolean).sort((a, b) => (a.sort < b.sort ? 1 : -1));
}
// Ghi 1 bản dữ liệu, đọc lại để chắc chắn dùng được, rồi mới dọn bản cũ
async function bkWrite(kind) {
  await s3Ready();
  const row = await store.getKV(DB_KEY);
  let db = null; try { db = JSON.parse(row.value); } catch (_) { /* kiểm tra ở dưới */ }
  if (!db || !Array.isArray(db.users) || !db.users.length) throw new Error('Dữ liệu ứng dụng trống hoặc hỏng, không ghi đè bản sao lưu');
  delete db.chats; // tin nhắn không sao lưu
  const now = vnIso();
  const buf = await gzip(JSON.stringify({ format: 1, app: 'giao-nhan-ho-so', created_at: new Date().toISOString(), kind, files: await store.listFiles(), db }));
  const key = `backup/${now.slice(0, 7)}/${now.slice(0, 10)}_${now.slice(11, 19).replace(/:/g, '')}_${kind}.json.gz`;
  await s3Call('PUT', key, { body: buf, headers: { 'content-type': 'application/gzip' } });
  if (sha256(await s3Get(key)) !== sha256(buf)) throw new Error('Bản sao lưu vừa ghi đọc lại không khớp');
  await bkMark({ okAt: Date.now(), okKey: key, err: '', errAt: 0 });
  try { for (const o of (await bkList()).filter((x) => x.kind === kind).slice(BK_KINDS[kind])) await s3Call('DELETE', o.key); } catch (e) { console.error('Dọn bản sao lưu cũ:', e.message); }
  return { key, size: buf.length };
}
// Chép PDF / ảnh chưa có trong kho. File đã xóa trong ứng dụng vẫn giữ trong kho để khôi phục được
async function bkFiles() {
  if (BK.filesRun) return;
  BK.filesRun = true;
  try {
    const have = new Map((await s3List('files/')).map((o) => [o.key.slice(6), o.size]));
    const todo = (await store.listFiles()).filter((f) => have.get(f.key) !== f.size);
    BK.files = { done: 0, total: todo.length };
    for (const f of todo) {
      const r = await store.getFile(f.key);
      if (r && r.data) await s3Call('PUT', 'files/' + f.key, { body: Buffer.from(r.data), headers: { 'content-type': r.mime_type || 'application/octet-stream', 'x-amz-meta-name': encodeURIComponent(String(r.name || f.key)).slice(0, 1500) } });
      BK.files.done++;
    }
    await bkMark({ filesAt: Date.now(), filesErr: '' });
  } catch (e) { console.error('Sao lưu file:', e.message); await bkMark({ filesErr: e.message }).catch(() => {}); } finally { BK.filesRun = false; BK.files = null; }
}
async function bkRun(kind) {
  if (BK.busy) throw Object.assign(new Error('Đang có một lần sao lưu / khôi phục khác chạy. Vui lòng chờ xong.'), { status: 409 });
  BK.busy = true;
  try { const r = await bkWrite(kind); console.log('Đã sao lưu:', r.key); return r; } catch (e) { await bkMark({ err: e.message, errAt: Date.now() }).catch(() => {}); throw e; } finally { BK.busy = false; }
}
// 2 giờ sáng mỗi ngày (giờ Việt Nam). Máy chủ tắt đúng lúc đó → chạy bù khi bật lại. Lỗi → thử lại sau 30 phút
let bkTryAt = 0;
async function bkTick() {
  try {
    if (store.kind !== 'pg' || s3Missing().length || BK.busy || Date.now() - bkTryAt < 30 * 60 * 1000) return;
    const now = vnIso(), day = now.slice(0, 10);
    if (Number(now.slice(11, 13)) < BK_HOUR || (await bkState()).autoDay === day) return;
    bkTryAt = Date.now();
    await bkRun('tu-dong');
    await bkMark({ autoDay: day }); bkTryAt = 0;
    await bkFiles();
  } catch (e) { console.error('Sao lưu tự động lỗi:', e.message); }
}
async function bkOpen(key) {
  if (!BK_RE.test(String(key || ''))) throw Object.assign(new Error('Mã bản sao lưu không hợp lệ.'), { status: 400 });
  await s3Ready();
  const o = JSON.parse(String(await gunzip(await s3Get(key))));
  if (!o || o.format !== 1 || !o.db || !Array.isArray(o.db.users) || !o.db.users.length || !Array.isArray(o.db.boards)) throw Object.assign(new Error('Bản sao lưu này hỏng hoặc không đúng định dạng.'), { status: 400 });
  return o;
}
function serverAudit(db, actor, act, detail, id) {
  const a = IDX.acct.get(actorKey(actor)) || {};
  db.seq = (Number(db.seq) || 0) + 1;
  db.audit.unshift({ id, time: vnTime(), board_id: null, userName: a.name || '', mod: 'Sao lưu dữ liệu', act, detail, restore: null, restored: false, hidden: true, _v: db.seq, _by: 'system' });
}
// Dữ liệu cũ + những thứ KHÔNG được lùi lại: mật khẩu và trạng thái khóa hiện tại, tài khoản người đang khôi phục, nhật ký
function bkBuild(cur, old, actor) {
  const nd = normDB(clone(old));
  // Bản sao lưu tạo trước khi nâng cấp: nâng cấp lại ngay, tài khoản được thêm lúc nâng cấp giữ đúng như hiện tại (ai đã bị xóa thì không thêm lại)
  if (cur.acct_seed_v2 && !nd.acct_seed_v2) {
    const had = new Set(nd.users.map((u) => u && u.id)); applyAcctSeedV2(nd);
    nd.users = nd.users.map((u) => { if (!u || had.has(u.id)) return u; const c = cur.users.find((x) => x && lc(x.username) === lc(u.username)); return c ? clone(c) : null; }).filter(Boolean);
  }
  if (cur.org_v1 && !nd.org_v1) applyOrgV1(nd);
  for (const k of Object.keys(cur)) if (nd[k] === undefined && (typeof cur[k] !== 'object' || cur[k] === null)) nd[k] = cur[k]; // cờ nâng cấp đã chạy
  const revived = [];
  for (const coll of ['users', 'contractors']) for (const u of nd[coll]) {
    if (!u) continue;
    const c = cur[coll].find((x) => x && lc(x.username) === lc(u.username));
    if (!c) { revived.push(u.username); continue; }
    u.password = c.password;
    ['pw_new', 'pw_at', 'pw_ask'].forEach((k) => { if (c[k] !== undefined) u[k] = c[k]; else delete u[k]; });
    if (c.status === 'locked') u.status = 'locked';
    for (const p of Array.isArray(u.people) ? u.people : []) { // tài khoản cá nhân của Nhà thầu: cũng giữ mật khẩu, trạng thái khóa hiện tại
      const q = p && personOf(c, p.id); if (!q) continue;
      ['password', 'pw_new', 'pw_at', 'pw_ask'].forEach((k) => { if (q[k] !== undefined) p[k] = q[k]; else delete p[k]; });
      if (q.status === 'locked') p.status = 'locked';
    }
  }
  const me = cur.users.find((u) => Number(u.id) === Number(actor.userId));
  const mine = nd.users.find((u) => lc(u.username) === lc(me.username));
  if (mine) Object.assign(mine, { id: me.id, role: 'admin', status: me.status, board_id: me.board_id }); else nd.users.unshift(clone(me));
  const ids = new Set(nd.audit.map((l) => l && String(l.id)));
  nd.audit = cur.audit.filter((l) => l && !ids.has(String(l.id))).map((l) => Object.assign({}, l, { restore: null })).concat(nd.audit);
  nd.seq = Math.max(Number(cur.seq) || 0, Number(nd.seq) || 0) + 1;
  nd.nextId = Math.max(Number(cur.nextId) || 0, Number(nd.nextId) || 0);
  nd.chats = clone(cur.chats); // tin nhắn không nằm trong bản sao lưu: giữ nguyên như hiện tại
  nd.epoch = crypto.randomBytes(8).toString('hex'); // trang đang mở với dữ liệu trước khôi phục sẽ không lưu đè được
  return { nd, revived };
}
const counts = (db) => ({ records: db.records.length, archives: db.archives.length, packages: db.packages.length, settlements: db.settlements.length, users: db.users.length, contractors: db.contractors.length });

const needAdmin = (req, res, next) => (isAdminActor(req.actor) ? next() : res.status(403).json({ error: 'forbidden', message: 'Chỉ Admin chính dùng được mục Sao lưu.' }));
const bkFail = (res, e) => { console.error('Sao lưu:', e.message); if (!res.headersSent) res.status(e.status === 400 || e.status === 409 ? e.status : 502).json({ error: 'backup', message: e.message }); };
app.get('/api/backup', needAuth, needAdmin, h(async (req, res) => {
  const st = await bkState(), out = { missing: s3Missing(), mem: store.kind !== 'pg', busy: BK.busy, files: BK.files, filesRun: BK.filesRun, okAt: st.okAt ? vnTime(st.okAt) : '', old: !st.okAt || Date.now() - st.okAt > 2 * 864e5, err: st.err || '', errAt: st.errAt ? vnTime(st.errAt) : '', filesErr: st.filesErr || '', list: [] };
  if (!out.missing.length && !out.mem) { try { await s3Ready(); out.list = await bkList(); } catch (e) { out.err = e.message; out.errAt = vnTime(); } }
  res.json(out);
}));
app.post('/api/backup/run', needAuth, needAdmin, smallJson, h(async (req, res) => {
  if (store.kind !== 'pg') return res.status(400).json({ error: 'mem', message: 'Máy chủ đang chạy thử, chưa có cơ sở dữ liệu để sao lưu.' });
  try { const r = await bkRun('thu-cong'); res.json({ ok: true, key: r.key, size: r.size }); bkFiles(); } catch (e) { bkFail(res, e); }
}));
app.get('/api/backup/info', needAuth, needAdmin, h(async (req, res) => {
  try { const o = await bkOpen(req.query.k); res.json({ old: Object.assign(counts(normDB(o.db)), { files: (o.files || []).length }), cur: Object.assign(counts(await loadDB()), { files: (await store.listFiles()).length }) }); } catch (e) { bkFail(res, e); }
}));
app.get('/api/backup/file', needAuth, needAdmin, h(async (req, res) => {
  try {
    const m = BK_RE.exec(String(req.query.k || ''));
    if (!m) return res.status(400).json({ error: 'key', message: 'Mã bản sao lưu không hợp lệ.' });
    await s3Ready();
    const buf = await s3Get(m[0]);
    await withLock(async () => { const db = await loadDB(); serverAudit(db, req.actor, 'Tải về máy', m[0].split('/').pop(), await reserveIds(db, 1)); await saveDB(db); });
    res.set({ 'Content-Type': 'application/gzip', 'Content-Disposition': `attachment; filename="${m[0].split('/').pop()}"` });
    res.send(buf);
  } catch (e) { bkFail(res, e); }
}));
app.post('/api/backup/restore', needAuth, needAdmin, smallJson, h(async (req, res) => {
  const { key, password } = req.body || {};
  if (store.kind !== 'pg') return res.status(400).json({ error: 'mem', message: 'Máy chủ đang chạy thử, không khôi phục được.' });
  const gate = loginGate(req, 'chg:' + actorKey(req.actor));
  if (!gate) return res.status(429).json(TOO_MANY);
  const me = (await loadDB()).users.find((u) => Number(u.id) === Number(req.actor.userId));
  if (!me || !(await bcrypt.compare(String(password || '').slice(0, 200), String(me.password || '')))) return res.status(400).json({ error: 'pw', message: 'Mật khẩu không đúng.' });
  gate.ok();
  if (BK.busy) return res.status(409).json({ error: 'busy', message: 'Đang có một lần sao lưu / khôi phục khác chạy. Vui lòng chờ xong.' });
  BK.busy = true;
  try {
    const o = await bkOpen(key);
    const revived = await withLock(async () => {
      await bkWrite('truoc-khoi-phuc'); // không giữ được bản hiện tại thì không khôi phục
      const cur = await loadDB(), id = await reserveIds(cur, 1);
      const { nd, revived: rv } = bkBuild(cur, o.db, req.actor);
      serverAudit(nd, req.actor, 'Khôi phục', 'Đưa dữ liệu về bản ' + String(key).split('/').pop(), id);
      await hashPlainPasswords(nd);
      await saveDB(nd);
      return rv;
    });
    // Đưa lại PDF / ảnh đã bị xóa sau thời điểm sao lưu
    const have = new Set((await store.listFiles()).map((f) => f.key)); let back = 0, lost = 0;
    for (const f of (o.files || [])) {
      if (!f || have.has(f.key) || !/^[\w.-]{6,160}$/.test(f.key)) continue;
      try {
        const r = await s3Call('GET', 'files/' + f.key), buf = Buffer.from(await r.arrayBuffer());
        let nm = f.key; try { nm = decodeURIComponent(r.headers.get('x-amz-meta-name') || f.key); } catch (_) { /* giữ mã file */ }
        await store.setFile(f.key, nm, r.headers.get('content-type') || 'application/octet-stream', buf.length, buf); back++;
      } catch (e) { lost++; console.error('Khôi phục file', f.key, e.message); }
    }
    console.log('Đã khôi phục từ', key);
    res.json({ ok: true, revived, filesBack: back, filesLost: lost });
  } catch (e) { bkFail(res, e); } finally { BK.busy = false; }
}));

// --- Mẫu Tờ trình / PYC QD Phạt ---
app.get('/api/tpl/:id', needAuth, h(async (req, res) => {
  const id = req.params.id, a = req.actor;
  if (!Object.prototype.hasOwnProperty.call(TPL_ROLES, id)) return res.status(404).json({ error: 'notfound' });
  if (a.type !== 'staff' || (TPL_ROLES[id] && !TPL_ROLES[id].includes(a.role))) return res.status(403).json({ error: 'forbidden' });
  res.type('text/plain').send(pageHtml().tpl[id] || '');
}));

// Chặn hẳn kho dữ liệu trần cũ
app.all('/api/data/:key', (req, res) => res.status(410).json({ error: 'Đã ngừng. Dùng /api/db và /api/save.' }));
app.all('/api/data/:key/meta', (req, res) => res.status(410).json({ error: 'Đã ngừng.' }));
app.use('/api', (req, res) => res.status(404).json({ error: 'Đường dẫn API không tồn tại.' }));

// Lỗi khi đọc nội dung gửi lên (quá lớn, sai định dạng)
app.use('/api', (err, req, res, next) => {
  if (err && err.type === 'entity.too.large') return res.status(413).json({ error: 'too_large', message: 'Dữ liệu gửi lên quá lớn.' });
  if (err && err.status >= 400 && err.status < 500) return res.status(err.status).json({ error: 'bad_request', message: 'Yêu cầu không hợp lệ.' });
  fail500(res, err);
});

// Trang ứng dụng: CHỈ phục vụ index.html (không cho tải server.js, package.json, node_modules…)
// Dữ liệu mẫu / tài khoản mẫu dùng khi mở file trực tiếp trên máy được gỡ khỏi bản gửi ra Internet
const INDEX_FILE = path.join(__dirname, 'index.html');
const stripSeed = (t) => t.replace(/\/\*@seed\*\/[\s\S]*?\/\*@\/seed:([\s\S]*?)@\*\//g, (m, alt) => alt);
// Mẫu có thông tin nội bộ nhúng trong index.html: gỡ khỏi trang công khai, gửi qua /api/tpl sau khi đăng nhập
const TPL_ROLES = { ttrSrc: BID_ROLES, pycTpl: null }; // null = mọi nhân sự nội bộ
let PAGE = null;
function pageHtml() {
  const mt = fs.statSync(INDEX_FILE).mtimeMs;
  if (!PAGE || PAGE.mt !== mt) {
    let t = stripSeed(fs.readFileSync(INDEX_FILE, 'utf8'));
    const tpl = {};
    for (const id of Object.keys(TPL_ROLES)) {
      const m = t.match(new RegExp('<script[^>]*\\sid="' + id + '"[^>]*>'));
      if (!m) continue;
      const a = m.index + m[0].length, b = t.indexOf('</script>', a);
      tpl[id] = t.slice(a, b).trim(); t = t.slice(0, a) + t.slice(b);
    }
    const buf = Buffer.from(t, 'utf8');
    PAGE = { mt, buf, tpl, etag: '"' + crypto.createHash('sha1').update(buf).digest('hex') + '"' };
  }
  return PAGE;
}
app.get('*', (req, res) => {
  if (/\.[a-z0-9]{1,8}$/i.test(req.path) && !/^\/index\.html$/i.test(req.path)) return res.status(404).type('text/plain').send('Không tìm thấy.');
  let p; try { p = pageHtml(); } catch (e) { console.error('Không đọc được index.html:', e.message); return res.status(500).type('text/plain').send('Chưa có file index.html.'); }
  res.set({ 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ETag: p.etag });
  if (req.headers['if-none-match'] === p.etag) return res.status(304).end();
  res.send(p.buf);
});

// Danh sách tài khoản Ban QLDA Sài Gòn (Hành chính + QS) – bổ sung 1 lần, gỡ các tài khoản mẫu cũ (@bqlsaigon.vn); giữ nguyên mọi tài khoản Admin
// Mật khẩu mặc định cho mọi tài khoản mới / tài khoản mẫu (trừ tài khoản Admin)
const DEF_PW = '111111';
const ADMIN_PW = '111112'; // mật khẩu tài khoản admin
const ACCT_SEED_V1 = [{"username": "khuongd", "name": "Đỗ Khương", "role": "admin_office", "dept": "Bộ phận Hành chính", "title": "Nhân viên Hành chính", "phone": "0918817468", "email": "khuongd@sungroup.com.vn"}, {"username": "phongnt", "name": "Nguyễn Thanh Phong", "role": "qs_mgr", "dept": "Quản lý QS", "title": "Quản lý QS", "phone": "0933555573", "email": "phongnt@sungroup.com.vn"}, {"username": "duchm01", "name": "Hoàng Minh Đức", "role": "qs_mgr", "dept": "Quản lý QS", "title": "Quản lý QS", "phone": "0329977148", "email": "duchm01@sungroup.com.vn"}, {"username": "thanglm01", "name": "Lê Minh Thắng", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0852779797", "email": "thanglm01@sungroup.com.vn"}, {"username": "bachnx02", "name": "Nguyễn Xuân Bách", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0764676389", "email": "bachnx02@sungroup.com.vn"}, {"username": "vynta", "name": "Nguyễn Thị Ái Vy", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0966908712", "email": "vynta@sungroup.com.vn"}, {"username": "phucvd", "name": "Võ Đình Phúc", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0912201751", "email": "phucvd@sungroup.com.vn"}, {"username": "tinthd", "name": "Thân Hoàng Đức Tín", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0934886545", "email": "tinthd@sungroup.com.vn"}, {"username": "khoabv", "name": "Bùi Văn Khoa", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0565311999", "email": "khoabv@sungroup.com.vn"}];
const ACCT_DEMO_OLD = ['hanh', 'dung', 'bao', 'minhc', 'lan', 'ung'];
const SEED_ADMINS = ['admin', 'admin1', 'adminphu'];
function isSeedAdmin(u) { return !!u && SEED_ADMINS.includes(lc(u.username)) && !!u.password && EASY_PW.has(String(u.password)); }
function isDemoAcct(u) { return !!u && ACCT_DEMO_OLD.includes(String(u.username || '').toLowerCase()) && /@bqlsaigon\.vn$/i.test(String(u.email || '')) && !['admin', 'admin_sub'].includes(u.role); }
function applyAcctSeedV1(db, mkPw) {
  if (!db || db.acct_seed_v1 || !Array.isArray(db.users)) return false;
  const boards = Array.isArray(db.boards) ? db.boards : [];
  const nb = (x) => String(x || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd');
  const sg = boards.find((b) => /sai gon/.test(nb(b.name))) || boards[0];
  const bid = sg ? Number(sg.id) : 1;
  db.users = db.users.filter((u) => !isDemoAcct(u));
  let maxId = 0;
  Object.keys(db).forEach((k) => { if (Array.isArray(db[k])) db[k].forEach((x) => { const n = x && Number(x.id); if (Number.isFinite(n) && n > maxId && n < 1e12) maxId = n; }); });
  let next = Math.max(Number(db.nextId) || 0, maxId + 1);
  const seq = (Number(db.seq) || 0) + 1;
  ACCT_SEED_V1.forEach((a) => {
    if (db.users.some((u) => String(u.username || '').toLowerCase() === a.username) || (db.contractors || []).some((c) => String(c.username || '').toLowerCase() === a.username)) return;
    db.users.push(Object.assign({ id: next++, password: mkPw ? mkPw() : DEF_PW, board_id: bid, hidden: false, status: 'active', _v: seq, _by: 'system' }, a));
  });
  db.nextId = next;
  if (db.seq != null || mkPw) db.seq = seq;
  db.acct_seed_v1 = true;
  return true;
}

// Bổ sung 30 tài khoản Ban QLDA (theo file danh sách nhân sự) – chạy 1 lần; tài khoản đã có (trùng tên đăng nhập hoặc email) giữ nguyên, chỉ đổi tên đăng nhập thanhnt → phongnt
const ACCT_SEED_V2 = [{"username": "linhnh10", "name": "Nguyễn Hoàng Linh", "role": "mgmt", "dept": "Trưởng Ban QLDA", "title": "Giám đốc dự án", "phone": "0918277488", "email": "linhnh10@sungroup.com.vn"}, {"username": "duongla", "name": "Lê Anh Dương", "role": "mgmt_deputy", "dept": "Phó Ban QLDA", "title": "Phó ban Quản lý dự án", "phone": "0968815457", "email": "duongla@sungroup.com.vn"}, {"username": "chaupn", "name": "Phạm Ngọc Châu", "role": "site_mgr", "dept": "Quản lý GSHT Xây dựng", "title": "Trưởng bộ phận Xây dựng", "phone": "0971689499", "email": "chaupn@sungroup.com.vn"}, {"username": "ungvh", "name": "Vũ Hữu Ưng", "role": "mgmt_deputy", "dept": "Phó Ban QLDA", "title": "Phó ban Quản lý dự án", "phone": "0969018088", "email": "ungvh@sungroup.com.vn"}, {"username": "hungnv06", "name": "Nguyễn Việt Hùng", "role": "mgmt_deputy", "dept": "Phó Ban QLDA", "title": "Phó Giám đốc dự án", "phone": "0344343938", "email": "hungnv06@sungroup.com.vn"}, {"username": "chinhbv", "name": "Bùi Văn Chính", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát chính xây dựng", "phone": "0901538379", "email": "chinhbv@sungroup.com.vn"}, {"username": "hainn02", "name": "Nguyễn Nam Hải", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát chính cơ điện", "phone": "0913075148", "email": "hainn02@sungroup.com.vn"}, {"username": "namhx01", "name": "Huỳnh Xuân Nam", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát xây dựng", "phone": "0358444334", "email": "namhx01@sungroup.com.vn"}, {"username": "tuanda11", "name": "Đào Anh Tuấn", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát chính cơ điện", "phone": "0912385148", "email": "tuanda11@sungroup.com.vn"}, {"username": "baylv02", "name": "Lê Văn Bảy", "role": "survey_staff", "dept": "Bộ phận Trắc đạc", "title": "Giám sát Trắc đạc", "phone": "0961836381", "email": "baylv02@sungroup.com.vn"}, {"username": "longnh10", "name": "Nguyễn Hoàng Long", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát chính An toàn lao động", "phone": "0388680339", "email": "longnh10@sungroup.com.vn"}, {"username": "hunghd02", "name": "Hồ Đình Hùng", "role": "site_mgr", "dept": "Quản lý GSHT Xây dựng", "title": "Trưởng bộ phận Xây dựng", "phone": "0962701510", "email": "hunghd02@sungroup.com.vn"}, {"username": "vinhtl01", "name": "Thái Lý Vinh", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát xây dựng", "phone": "0973870918", "email": "vinhtl01@sungroup.com.vn"}, {"username": "trungtt04", "name": "Thái Thành Trung", "role": "site_mgr", "dept": "Quản lý GSHT Xây dựng", "title": "Trưởng bộ phận Cơ điện", "phone": "0972888228", "email": "trungtt04@sungroup.com.vn"}, {"username": "hald", "name": "Lê Đức Hà", "role": "survey_mgr", "dept": "Quản lý Trắc đạc", "title": "Trưởng bộ phận Trắc đạc", "phone": "0988650510", "email": "hald@sungroup.com.vn"}, {"username": "toanpm01", "name": "Phan Minh Toàn", "role": "infra_mgr", "dept": "Quản lý GSHT Hạ tầng", "title": "Trưởng bộ phận Hạ tầng", "phone": "0972318538", "email": "toanpm01@sungroup.com.vn"}, {"username": "haild01", "name": "Lê Doãn Hải", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát chính xây dựng", "phone": "0904700681", "email": "haild01@sungroup.com.vn"}, {"username": "thaidk01", "name": "Đồng Khắc Thái", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát chính xây dựng", "phone": "0392721568", "email": "thaidk01@sungroup.com.vn"}, {"username": "thainh06", "name": "Nguyễn Hoàng Thái", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát xây dựng", "phone": "0379269820", "email": "thainh06@sungroup.com.vn"}, {"username": "phungb", "name": "Bùi Phụng", "role": "site_infra", "dept": "GSHT Hạ tầng", "title": "Giám sát chính hạ tầng", "phone": "0903062169", "email": "phungb@sungroup.com.vn"}, {"username": "luannt15", "name": "Nguyễn Thành Luân", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát xây dựng", "phone": "0868555700", "email": "luannt15@sungroup.com.vn"}, {"username": "tanlt", "name": "Lâm Thái Tân", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát xây dựng", "phone": "0972383938", "email": "tanlt@sungroup.com.vn"}, {"username": "thientt02", "name": "Trần Thanh Thiện", "role": "site_infra", "dept": "GSHT Hạ tầng", "title": "Giám sát hạ tầng", "phone": "0866468003", "email": "thientt02@sungroup.com.vn"}, {"username": "daivq", "name": "Võ Quốc Đại", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát cơ điện", "phone": "0905686528", "email": "daivq@sungroup.com.vn"}, {"username": "lamdc", "name": "Đặng Công Lâm", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát xây dựng", "phone": "0986730040", "email": "lamdc@sungroup.com.vn"}, {"username": "taich", "name": "Cù Hoàng Tài", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát cơ điện", "phone": "0976822282", "email": "taich@sungroup.com.vn"}, {"username": "taind05", "name": "Nguyễn Đình Tải", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Giám sát xây dựng", "phone": "0989605260", "email": "taind05@sungroup.com.vn"}, {"username": "tuanlv", "name": "Lê Văn Tuân", "role": "site_infra", "dept": "GSHT Hạ tầng", "title": "Nhân viên quản lý kho", "phone": "0983402450", "email": "tuanlv@sungroup.com.vn"}, {"username": "duynhv", "name": "Ngô Hữu Vũ Duy", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Chuyên viên điều phối thiết kế", "phone": "0947828975", "email": "duynhv@sungroup.com.vn"}, {"username": "hieung", "name": "Nguyễn Gia Hiếu", "role": "site_staff", "dept": "GSHT Xây dựng", "title": "Chuyên viên điều phối thiết kế", "phone": "0988949848", "email": "hieung@sungroup.com.vn"}];
function applyAcctSeedV2(db, mkPw) {
  if (!db || db.acct_seed_v2 || !Array.isArray(db.users)) return false;
  const low = (x) => String(x || '').trim().toLowerCase(), nb = (x) => low(x).normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd');
  const taken = new Set(), mails = new Set(db.users.map((u) => u && low(u.email)).filter(Boolean));
  db.users.forEach((u) => u && taken.add(low(u.username)));
  (db.contractors || []).forEach((c) => { if (!c) return; taken.add(low(c.username)); (Array.isArray(c.people) ? c.people : []).forEach((p) => p && taken.add(low(p.username))); });
  const seq = (Number(db.seq) || 0) + 1;
  const ph = db.users.find((u) => u && low(u.username) === 'thanhnt' && (low(u.email) === 'phongnt@sungroup.com.vn' || nb(u.name) === 'nguyen thanh phong'));
  if (ph && !taken.has('phongnt')) { ph.username = 'phongnt'; ph._v = seq; ph._by = 'system'; taken.add('phongnt'); }
  const boards = Array.isArray(db.boards) ? db.boards : [], sg = boards.find((b) => /sai gon/.test(nb(b.name))) || boards[0], bid = sg ? Number(sg.id) : 1;
  let maxId = 0;
  Object.keys(db).forEach((k) => { if (Array.isArray(db[k])) db[k].forEach((x) => { const n = x && Number(x.id); if (Number.isFinite(n) && n > maxId && n < 1e12) maxId = n; }); });
  let next = Math.max(Number(db.nextId) || 0, maxId + 1);
  ACCT_SEED_V2.forEach((a) => {
    if (taken.has(a.username) || mails.has(a.email)) return;
    db.users.push(Object.assign({ id: next++, password: mkPw ? mkPw() : DEF_PW, board_id: bid, hidden: false, status: 'active', _v: seq, _by: 'system' }, a));
  });
  db.nextId = next;
  if (db.seq != null || mkPw) db.seq = seq;
  db.acct_seed_v2 = true;
  return true;
}
// Phòng / Ban và Chức danh chuẩn theo danh sách nhân sự Ban QLDA; "Quản lý…" gọi là "Trưởng BP…"; thêm nhánh Cơ điện (B13, B14)
const ORG_DEPTS = ["Ban Lãnh đạo", "Bộ phận Hành chính", "Bộ phận Xây dựng", "Bộ phận Hạ tầng", "Bộ phận Cơ điện", "Bộ phận Trắc đạc", "Bộ phận Thanh quyết toán", "Bộ phận An toàn lao động", "Bộ phận Điều phối thiết kế"];
const ORG_TITLES = ["Giám đốc dự án", "Phó Giám đốc dự án", "Phó ban Quản lý dự án", "Trưởng BP Xây dựng", "Trưởng BP Cơ điện", "Trưởng BP Hạ tầng", "Trưởng BP Trắc đạc", "Trưởng BP Thanh quyết toán", "Giám sát chính Xây dựng", "Giám sát chính Cơ điện", "Giám sát chính Hạ tầng", "Giám sát chính An toàn lao động", "Giám sát Xây dựng", "Giám sát Cơ điện", "Giám sát Hạ tầng", "Giám sát Trắc đạc", "Chuyên viên chính Thanh quyết toán", "Chuyên viên Thanh quyết toán", "Nhân viên Thanh quyết toán", "Chuyên viên Điều phối thiết kế", "Chuyên viên Hành chính", "Nhân viên Quản lý kho"];
const orgName = (s) => String(s || '').replace(/(Quản lý|QL) (?:GSHT (Hạ tầng|Xây dựng)|(Hiện trường|Trắc đạc|QS))/g, (m, q, a, b) => 'Trưởng BP ' + (a || (b === 'Hiện trường' ? 'Xây dựng' : b)));
const MEP_NODES = () => [
  { id: 'B13', name: 'Trưởng BP Cơ điện', role: 'mep_mgr', sla: 2, color: '#be185d', approver: '', members: [], note: 'Phân công GSHT Cơ điện kiểm tra; xác nhận chuyển thẳng Quản trị hoặc chuyển qua nhánh QS' },
  { id: 'B14', name: 'GSHT Cơ điện', role: 'mep_staff', sla: 3, color: '#db2777', approver: '', members: [], note: 'Giám sát hiện trường phần Cơ điện: kiểm tra khối lượng, nghiệm thu thực tế và trình Trưởng BP Cơ điện' }
];
// Quy trình của Ban đang có: đổi tên khâu, thêm nhánh Cơ điện – chỉ 1 lần
function addMepToBoard(b) {
  if (!b || typeof b !== 'object' || b.mep_v1 || !Array.isArray(b.structure) || !b.structure.length) return false;
  for (const n of b.structure) if (n) { n.name = orgName(n.name); if (n.note) n.note = orgName(n.note); }
  for (const m of MEP_NODES()) {
    const o = b.structure.find((x) => x && x.id === m.id);
    if (o && o.role === m.role) continue;
    if (o) { let k = 15; while (b.structure.some((x) => x && x.id === 'B' + k)) k++; o.id = 'B' + k; } // khâu tự thêm đang dùng mã này: chuyển sang mã trống
    b.structure.push(m);
  }
  b.mep_v1 = true;
  return true;
}
const ORG_PPL = "linhnh10 0 0|duongla 3 2|chaupn 2 3|ungvh 2 2|hungnv06 4 1|chinhbv 2 8|hainn02 4 9 mep_staff|namhx01 2 12|thanglm01 6 17|tuanda11 4 9 mep_staff|baylv02 5 15|longnh10 7 11|hunghd02 2 3|vinhtl01 2 12|trungtt04 4 4 mep_mgr|hald 5 6|toanpm01 3 5|haild01 2 8|thaidk01 2 8|thainh06 2 12|phungb 3 10|luannt15 2 12|tanlt 2 12|thientt02 3 14|khuongd 1 20|phongnt 6 7|duchm01 6 16|phucvd 6 18|bachnx02 6 17|daivq 4 13 mep_staff|lamdc 2 12|taich 4 13 mep_staff|vynta 6 18|tinthd 6 17|taind05 2 12|tuanlv 3 21|khoabv 6 17|duynhv 8 19|hieung 2 19";
const ORG_DEPT_OLD = {"Trưởng Ban QLDA": 0, "Phó Ban QLDA": 0, "Bộ phận Quản trị": 0, "Bộ phận Hiện trường": 2, "Quản lý Hiện trường": 2, "GSHT Xây dựng": 2, "Quản lý GSHT Xây dựng": 2, "GSHT Hạ tầng": 3, "Quản lý GSHT Hạ tầng": 3, "Quản lý Trắc đạc": 5, "Bộ phận QS": 6, "Quản lý QS": 6};
const ORG_TITLE_OLD = {"Trưởng ban QLDA": 0, "Phó ban QLDA": 2, "Quản lý Hiện trường": 3, "Quản lý GSHT Xây dựng": 3, "Quản lý GSHT Hạ tầng": 5, "Quản lý Trắc đạc": 6, "Quản lý QS": 7, "Kỹ sư Hiện trường": 12, "Kỹ sư GSHT Xây dựng": 12, "Kỹ sư GSHT Hạ tầng": 14, "Kỹ sư Trắc đạc": 15, "Chuyên viên QS": 17, "Nhân viên Hành chính": 20};
// Chuẩn hóa Phòng / Ban, Chức danh của Ban QLDA Sài Gòn và chuyển người Cơ điện sang vai trò Cơ điện – chạy 1 lần; giá trị do người dùng tự đặt thì giữ nguyên
function applyOrgV1(db) {
  if (!db || db.org_v1 || !Array.isArray(db.users)) return false;
  const low = (x) => String(x || '').trim().toLowerCase(), nb = (x) => low(x).normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd');
  const seq = (Number(db.seq) || 0) + 1, mark = (o) => { o._v = seq; o._by = 'system'; };
  const boards = Array.isArray(db.boards) ? db.boards : [], sg = boards.find((b) => b && /sai gon/.test(nb(b.name))) || boards[0], bid = sg ? Number(sg.id) : 1;
  const P = new Map(ORG_PPL.split('|').map((l) => { const a = l.split(' '); return [a[0], a]; }));
  const canon = (list, v) => list.find((t) => low(t) === low(v)), was = new Map([...ACCT_SEED_V1, ...ACCT_SEED_V2].map((a) => [a.username, a]));
  for (const u of db.users) {
    if (!u || Number(u.board_id) !== bid || u.role === 'admin') continue;
    const old = [u.dept, u.title, u.role].join('|'), key = P.has(low(u.username)) ? low(u.username) : low(u.email).replace(/@sungroup\.com\.vn$/, ''), p = P.get(key), s = was.get(key) || {};
    if (p && (!u.dept || u.dept in ORG_DEPT_OLD || u.dept === s.dept)) u.dept = ORG_DEPTS[p[1]]; else if (u.dept in ORG_DEPT_OLD) u.dept = ORG_DEPTS[ORG_DEPT_OLD[u.dept]];
    if (p && (!u.title || u.title in ORG_TITLE_OLD || u.title === s.title)) u.title = ORG_TITLES[p[2]]; else if (u.title in ORG_TITLE_OLD) u.title = ORG_TITLES[ORG_TITLE_OLD[u.title]]; else u.title = canon(ORG_TITLES, u.title) || u.title;
    if (p && p[3] && u.role === s.role) u.role = p[3];
    if (old !== [u.dept, u.title, u.role].join('|')) mark(u);
  }
  if (sg) {
    const list = (std, map, cur, used) => { const r = std.slice(); [...(Array.isArray(cur) ? cur : []), ...used].forEach((x) => { if (x && !(x in map) && !canon(r, x)) r.push(x); }); return r; };
    const ppl = db.users.filter((u) => u && Number(u.board_id) === bid && !['admin', 'admin_sub'].includes(u.role));
    sg.departments = list(ORG_DEPTS, ORG_DEPT_OLD, sg.departments, ppl.map((u) => u.dept)); sg.titles = list(ORG_TITLES, ORG_TITLE_OLD, sg.titles, ppl.map((u) => u.title)); mark(sg);
  }
  for (const b of boards) if (addMepToBoard(b)) mark(b);
  for (const r of Array.isArray(db.records) ? db.records : []) if (r && r.stage !== 'done') { // Hồ sơ đang xử lý: tên khâu đang giữ; lịch sử giữ nguyên
    let ch = 0; for (const k of ['dept', 'holder']) if (typeof r[k] === 'string' && /^(Quản lý|QL) (GSHT (Hạ tầng|Xây dựng)|Hiện trường|Trắc đạc|QS)$/.test(r[k])) { r[k] = orgName(r[k]); ch = 1; }
    if (ch) mark(r);
  }
  if (db.seq != null) db.seq = seq;
  db.org_v1 = true;
  return true;
}
function applyAdminPwV2(db) {
  // Đổi mật khẩu tài khoản "admin" thành 111112 (chạy 1 lần cho dữ liệu đã có sẵn)
  if (!db || db.admin_pw_v2 || !Array.isArray(db.users)) return false;
  const u = db.users.find((x) => String((x && x.username) || '').toLowerCase() === 'admin');
  if (u) { u.password = ADMIN_PW; if (db.seq != null) { db.seq = (Number(db.seq) || 0) + 1; u._v = db.seq; u._by = 'system'; } }
  db.admin_pw_v2 = true;
  return true;
}

// Luôn có tài khoản Admin chính + ít nhất 1 Ban QLDA (cơ sở dữ liệu mới / trống vẫn đăng nhập được bằng admin)
function ensureAdmins(db) {
  if (!db || !Array.isArray(db.users)) return false;
  let changed = false;
  const lcu = (x) => String((x && x.username) || '').toLowerCase();
  const used = new Set();
  Object.keys(db).forEach((k) => { if (Array.isArray(db[k])) db[k].forEach((x) => { if (x && x.id != null) used.add(k + ':' + Number(x.id)); }); });
  const nextFree = (coll, want) => {
    if (want != null && !used.has(coll + ':' + want)) { used.add(coll + ':' + want); return want; }
    let n = Math.max(Number(db.nextId) || 0, maxIdOf(db) + 1, 1000);
    while (used.has(coll + ':' + n)) n++;
    used.add(coll + ':' + n); db.nextId = n + 1; return n;
  };
  const bump = (o) => { if (db.seq != null) { db.seq = (Number(db.seq) || 0) + 1; o._v = db.seq; o._by = 'system'; } return o; };
  if (!Array.isArray(db.boards)) db.boards = [];
  if (!db.boards.length) {
    db.boards.push(bump({ id: nextFree('boards', 1), name: 'Ban QLDA Sài Gòn',
      departments: ORG_DEPTS.slice(), titles: ORG_TITLES.slice() })); // quy trình (structure): trình duyệt tự bổ sung mặc định
    changed = true;
  }
  if (!db.users.some((u) => lcu(u) === 'admin')) {
    db.users.unshift(bump({ id: nextFree('users', 1), username: 'admin', password: ADMIN_PW, name: 'Admin hệ thống', role: 'admin', board_id: null, dept: 'Ban Giám đốc', title: 'Admin chính', phone: '', email: '', hidden: true, status: 'active' }));
    changed = true;
  }
  // Không tự tạo tài khoản admin1 nữa (trước đây mỗi lần khởi động lại tạo với mật khẩu mặc định). Tài khoản admin1 đang có vẫn giữ nguyên.
  // Khôi phục khẩn cấp: đặt biến môi trường ADMIN_PASSWORD trên Railway → mật khẩu admin được đặt lại mỗi lần khởi động
  const envPw = process.env.ADMIN_PASSWORD;
  if (envPw && String(envPw).length >= 6) {
    const a = db.users.find((u) => lcu(u) === 'admin');
    // Chỉ ghi khi khác mật khẩu hiện tại (tránh đăng xuất mọi thiết bị của admin mỗi lần khởi động lại)
    if (a && !(isHashed(a.password) && bcrypt.compareSync(String(envPw), a.password) && a.role === 'admin' && a.status !== 'locked')) { a.password = String(envPw); a.role = 'admin'; a.status = 'active'; bump(a); changed = true; }
  }
  return changed;
}

// Khởi động: băm mật khẩu để trần (migration tự động, chạy 1 lần)
(async () => {
  try {
    await store.init();
    // Chỉ dùng khi chạy thử cục bộ với kho trống: nạp dữ liệu mẫu từ SEED_FILE
    if (process.env.SEED_FILE) {
      const existing = await store.getKV(DB_KEY);
      if (!existing || !existing.value) {
        try { await store.setKV(DB_KEY, fs.readFileSync(process.env.SEED_FILE, 'utf8')); console.log('Đã nạp dữ liệu mẫu từ SEED_FILE.'); } catch (e) { console.error('Lỗi nạp SEED_FILE:', e.message); }
      }
    }
    const db = await loadDB();
    let dirty = false;
    if (applyAcctSeedV1(db, () => DEF_PW)) { dirty = true; console.log('Đã cập nhật danh sách tài khoản Ban QLDA (Hành chính + QS), giữ nguyên tài khoản Admin.'); }
    // Tin cũ chưa mã hóa của Nhóm chung: chốt người nhận trước khi thêm tài khoản mới (người mới không đọc tin cũ, không làm chậm việc mã hóa)
    if (!db.acct_seed_v2) for (const m of (db.chats && db.chats.msgs) || []) if (m && !m.sys && !m.c && !m.recalled && !m.to && String(m.tid).startsWith('grp:')) m.to = chatParts(db, String(m.tid));
    if (applyAcctSeedV2(db, () => DEF_PW)) { dirty = true; console.log('Đã bổ sung tài khoản Ban QLDA theo danh sách nhân sự, giữ nguyên tài khoản đã có.'); }
    if (applyOrgV1(db)) { dirty = true; console.log('Đã chuẩn hóa Phòng / Ban, Chức danh và thêm nhánh Cơ điện.'); }
    if (applyAdminPwV2(db)) { dirty = true; console.log('Đã đổi mật khẩu tài khoản admin.'); }
    if (ensureAdmins(db)) { dirty = true; console.log('Đã tạo / khôi phục tài khoản Admin chính (admin).'); }
    if (await hashPlainPasswords(db)) { dirty = true; console.log('Đã băm các mật khẩu để trần trong dữ liệu hiện có.'); }
    for (const u of [...db.users, ...db.contractors]) if (u && !u.pw_at) { u.pw_at = Date.now(); dirty = true; } // tài khoản có sẵn: tính 60 ngày từ lúc nâng cấp
    if (!db.rec_owner_v1) { db.rec_owner_v1 = 1; dirty = true; } // người nộp của Hồ sơ cũ (normDB đã điền)
    if (!db.e2e_at) { db.e2e_at = Date.now(); dirty = true; }
    if (await sealOld(db)) dirty = true;
    if (dirty) await saveDB(db);
    for (const u of db.users) if (['admin', 'admin1'].includes(lc(u.username))) for (const p of ['111111', '111112', '123456']) if (await bcrypt.compare(p, String(u.password || ''))) console.warn(`CẢNH BÁO BẢO MẬT: tài khoản "${u.username}" vẫn dùng mật khẩu mặc định – hãy đổi ngay.`);
  } catch (e) { console.error('Lỗi khởi tạo/băm mật khẩu:', e.message); }
  app.listen(PORT, () => console.log(`Server chạy tại cổng ${PORT} (lưu trữ: ${store.kind})`));
  setInterval(() => withLock(async () => { const db = await loadDB(); if (await sealOld(db)) await saveDB(db); await sweepChatFiles(db); await sweepRecFiles(db); }).catch((e) => console.error('Dọn tin nhắn:', e.message)), 60 * 60 * 1000).unref();
  setTimeout(bkTick, 15000).unref(); setInterval(bkTick, 5 * 60 * 1000).unref();
  if (store.kind === 'pg' && s3Missing().length) console.warn('CẢNH BÁO: chưa nối kho sao lưu, thiếu biến ' + s3Missing().join(', '));
})();
