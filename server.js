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
    async getFile(k) { return files.get(k) || null; },
    async setFile(k, name, mime, size, data) { files.set(k, { name, mime_type: mime, size, data }); },
    async delFile(k) { files.delete(k); },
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

async function loadDB() {
  const row = await store.getKV(DB_KEY);
  let db;
  if (row && row.value) { try { db = JSON.parse(row.value); } catch (_) { db = null; } }
  if (!db || typeof db !== 'object') db = { boards: [], users: [], contractors: [], records: [], chats: { msgs: [], reads: {}, groups: [] }, logs: [], nextId: 1000 };
  if (!db.chats || typeof db.chats !== 'object') db.chats = { msgs: [], reads: {}, groups: [] };
  if (!Array.isArray(db.chats.msgs)) db.chats.msgs = [];
  if (!db.chats.reads || typeof db.chats.reads !== 'object') db.chats.reads = {};
  if (!Array.isArray(db.chats.groups)) db.chats.groups = [];
  // packages = Đấu thầu, settlements = Thanh quyết toán, gencons = Tổng thầu (thêm ở bản 0.8.10)
  // drawings = Bản vẽ phát hành (Sổ tiếp nhận + nhật ký phát hành, Hành chính nhập từ Excel)
  ['users', 'contractors', 'records', 'boards', 'archives', 'audit', 'packages', 'settlements', 'gencons', 'investors', 'drawings'].forEach((k) => { if (!Array.isArray(db[k])) db[k] = []; });
  if (!Number.isFinite(Number(db.seq))) db.seq = 0;
  indexDB(db);
  return db;
}

// Chỉ mục nhẹ trong bộ nhớ: tài khoản (còn / khóa / vai trò / Ban / dấu mật khẩu) và file đính kèm thuộc tài liệu nào
const IDX = { at: 0, acct: new Map(), files: new Map() };
const pwMark = (h) => crypto.createHash('sha256').update(String(h || '')).digest('hex').slice(0, 16);
function indexDB(db) {
  const acct = new Map(), files = new Map();
  for (const u of db.users) if (u && u.id != null) acct.set('u:' + u.id, { role: u.role, board: u.board_id == null ? null : Number(u.board_id), locked: u.status === 'locked', pv: pwMark(u.password), name: u.name || u.username || '', hidden: !!u.hidden });
  for (const c of db.contractors) if (c && c.id != null) {
    acct.set('c:' + c.id, { role: 'contractor', board: Number(c.board_id), locked: c.status === 'locked', pv: pwMark(c.password), name: c.company || c.name || '', company: c.company,
      people: new Map((Array.isArray(c.people) ? c.people : []).filter((p) => p && p.id != null).map((p) => [Number(p.id), { name: p.name || '', username: p.username || '', ok: !p.status || p.status === 'active' }])) });
  }
  for (const d of db.archives) {
    if (!d) continue;
    const ref = { board: Number(d.board_id), contractor: d.contractor, internal: d.scope === 'internal' };
    const add = (k) => { if (k) { const key = String(k); if (!files.has(key)) files.set(key, []); files.get(key).push(ref); } };
    if (d.pdf) add(d.pdf.key);
    if (Array.isArray(d.images)) d.images.forEach((i) => i && add(i.key));
  }
  IDX.acct = acct; IDX.files = files; IDX.at = Date.now();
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
async function saveDB(db) { const t = await store.setKV(DB_KEY, JSON.stringify(db)); indexDB(db); return t; }

// Băm mọi mật khẩu đang để trần (chạy 1 lần lúc khởi động, và sau mọi lần ghi có mật khẩu mới)
async function hashPlainPasswords(db) {
  let changed = false;
  for (const u of db.users) if (u && u.password && !isHashed(u.password)) { u.password = await bcrypt.hash(String(u.password), 10); changed = true; }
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
    if (s.actorId) { const p = a.people.get(Number(s.actorId)); if (!p || !p.ok) { await store.delSession(t); return null; } }
    return Object.assign(sessOf(s), { boardId: a.board });
  }
  const free = a.role === 'admin' || (a.role === 'admin_sub' && !(Number(a.board) > 0)); // được tự chọn Ban làm việc
  return Object.assign(sessOf(s), { role: a.role, boardId: free ? s.boardId : a.board });
}
// Tên người thao tác do máy chủ tự điền (nhật ký, lịch sử Hồ sơ) – không tin tên client gửi lên
function actorLabel(actor) {
  const a = IDX.acct.get(actorKey(actor));
  if (!a) return '';
  if (actor.type === 'contractor' && actor.actorId) { const p = a.people.get(Number(actor.actorId)); if (p) return p.name + (p.username ? ` [@${p.username}]` : ''); }
  return a.name;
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

function actorKey(actor) { return actor.type === 'contractor' ? 'c:' + actor.contractorId : 'u:' + actor.userId; }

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
  if (actor.type === 'contractor') return ['c:' + actor.contractorId].concat(actor.actorId ? ['p:' + actor.actorId] : []);
  return ['u:' + actor.userId];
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
  if (actor.type === 'staff') (db.contractors || []).forEach((c) => {
    if (!isAdmin && Number(c.board_id) !== bid) return;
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
function stripPwUser(u) { const { password, ...rest } = u; return rest; }
function threadHasKey(tid, key) {
  // DM dạng 'dm:a|b' chứa 2 khóa; nhóm 'grp:...' không theo dạng này
  return String(tid).startsWith('dm:') && String(tid).slice(3).split('|').includes(key);
}
function scopeChats(db, actor, isAdmin) {
  const me = actorKey(actor);
  const groups = (db.chats.groups || []).filter((g) => isAdmin || (Array.isArray(g.members) && g.members.includes(me)));
  const groupTids = new Set(groups.map((g) => 'g:' + g.id));
  const grpTid = 'grp:' + Number(actor.boardId); // nhóm chung của Ban: chỉ cán bộ Ban đó (Nhà thầu không nhận)
  const msgs = (db.chats.msgs || []).filter((m) => {
    if (isAdmin) return true;
    const t = String(m.tid);
    if (t.startsWith('dm:')) return threadHasKey(t, me);
    if (t.startsWith('grp:')) return actor.type === 'staff' && t === grpTid;
    if (t.startsWith('g:')) return groupTids.has(t);
    return false;
  });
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
  return { msgs, reads, groups, hidden, pins };
}

const BID_ROLES = ['admin', 'admin_sub', 'qs_staff', 'qs_mgr', 'mgmt', 'mgmt_deputy']; // trùng với BID_ROLES trong index.html
function filterDB(db, actor) {
  const out = clone(db);
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';

  if (isAdmin) {
    out.users = db.users.map(stripPwUser);
    out.contractors = db.contractors.map(stripPwUser);
    // admin thấy mọi thứ (đã bỏ mật khẩu)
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
    out.chats = scopeChats(db, actor, false);
    return out;
  }

  // Nhà thầu: chỉ thấy công ty mình + hồ sơ của mình (không thấy hồ sơ nội bộ)
  const self = db.contractors.find((c) => Number(c.id) === Number(actor.contractorId));
  const company = self ? self.company : '__none__';
  out.boards = db.boards.filter((b) => Number(b.id) === bid).map((b) => { const { sug_del, dwg_imp, ...rest } = b; return rest; }); // không gửi tên đơn vị / dự án đã xóa cho Nhà thầu
  out.users = db.users.filter((u) => !u.hidden && Number(u.board_id) === bid)
    .map((u) => ({ id: u.id, name: u.name, role: u.role, board_id: u.board_id, dept: u.dept, title: u.title, phone: u.phone, email: u.email })); // chỉ thông tin liên hệ
  out.contractors = self ? [stripPwUser(self)] : [];
  out.records = db.records.filter((r) => r.contractor === company && Number(r.board_id) === bid && r.scope !== 'internal');
  out.archives = (db.archives || []).filter((d) => d.contractor === company && Number(d.board_id) === bid && d.scope !== 'internal');
  Object.keys(out).forEach((k) => { if (out[k] && typeof out[k] === 'object' && !['boards', 'users', 'contractors', 'records', 'archives', 'chats'].includes(k)) delete out[k]; }); // mục khác: không gửi
  out.audit = [];
  out.packages = []; out.settlements = []; out.drawings = [];
  // Tổng thầu: chỉ gửi cho Nhà thầu khi Hành chính / Admin đã Mở khóa mục này cho Ban (mặc định chỉ nội bộ xem)
  const brd = db.boards.find((b) => Number(b.id) === bid);
  out.gencons = (brd && brd.gc_public && brd.gc_public.on) ? (db.gencons || []).filter((x) => Number(x.board_id) === bid) : [];
  out.investors = (brd && brd.inv_public && brd.inv_public.on) ? (db.investors || []).filter((x) => Number(x.board_id) === bid) : []; // Chủ đầu tư: khóa riêng (mặc định chỉ nội bộ xem)
  out.chats = scopeChats(db, actor, false);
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
  return r.contractor === company && Number(r.board_id) === bidOf(actor) && r.scope !== 'internal';
}

// ---- Quy trình Hồ sơ: ai đang giữ khâu nào (trùng với isWaitingMe trong index.html) ----
const STAGE_HOLDERS = {
  hc_pending: ['admin_office'], hc_received: ['admin_office'], hc_return_result: ['admin_office'],
  infra_mgr_assign: ['infra_mgr'], infra_mgr_confirm: ['infra_mgr'], site_infra: ['site_infra'],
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
const CTR_REC_FIELDS = ['doc_no', 'contract', 'contract_name', 'project', 'bb_code', 'pay_round', 'doc_type', 'category', 'file_name', 'amount', 'note', 'edits'];

// Lịch sử Hồ sơ: chỉ được nối thêm; dòng cũ giữ nguyên, dòng mới ghi đúng tên người đang đăng nhập
function mergeHistory(oldH, newH, label) {
  const old = Array.isArray(oldH) ? oldH : [];
  const ids = new Set(old.filter((h) => h && h.id != null).map((h) => String(h.id)));
  const add = (Array.isArray(newH) ? newH : []).filter((h) => h && typeof h === 'object' && h.id != null && !ids.has(String(h.id))).slice(0, 30);
  return old.concat(add.map((h) => Object.assign({}, h, { actor: label || h.actor })));
}
// Bản Hồ sơ được nhận khi người KHÔNG phải Admin chính sửa; null = không có quyền → giữ bản trên máy chủ
function allowedRecord(s, r, actor, company) {
  const label = actorLabel(actor);
  if (actor.type === 'contractor') {
    if (r.stage !== 'returned') return null; // chỉ sửa / nộp lại khi bị trả lại
    const m = clone(r);
    CTR_REC_FIELDS.forEach((k) => { if (s[k] !== undefined) m[k] = clone(s[k]); });
    if (s.stage === 'hc_pending') { m.stage = 'hc_pending'; m.dept = 'Bộ phận Hành chính'; if (s.holder) m.holder = String(s.holder).slice(0, 120); }
    m.contractor = company;
    m.history = mergeHistory(r.history, s.history, label);
    return m;
  }
  const role = actor.role, hc = role === 'admin_office';
  const m = clone(s);
  m.board_id = r.board_id;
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
  const stamp = (m) => { m._v = ctx.seq; m._by = ctx.me; return m; };
  for (const f of (fullArr || [])) {
    const id = String(f && f.id);
    const sItem = subById.get(id);
    if (!o.canWrite(f)) {
      keep.push(f);
      if (sItem) { subById.delete(id); if (sItem._v == null && !sameItem(sItem, f, o.ignore)) news.push(sItem); }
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
    if (!forced && sameItem(sItem, f, o.ignore)) { keep.push(f); continue; }
    if ((Number(sItem._v) || 0) >= fv || mine) {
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
const pwFrom = async (s, f) => (await isNewPlainPw(s, f)) ? bcrypt.hash(String(s.password), 10) : f.password;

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
    else if (r.store === 'contractor_person' && (mng || Number(r.contractor_id) === Number(actor.contractorId))) row.restore = { store: r.store, contractor_id: r.contractor_id, item: Object.assign({}, r.item, mng ? {} : { status: 'pending' }) };
  }
  return row;
}

// Nhà thầu tự cập nhật danh sách người đăng ký (mọi thông tin khác của công ty giữ nguyên bản máy chủ)
const PERSON_FIELDS = ['name', 'title', 'dept', 'phone', 'email', 'cccd', 'note', 'last_at'];
const okPersonName = (u) => /^[a-z0-9._-]{3,40}$/.test(u);
function mergeOwnContractor(s, c, ctx) {
  const old = Array.isArray(c.people) ? c.people : [];
  const sub = (Array.isArray(s.people) ? s.people : []).filter((p) => p && typeof p === 'object');
  const fresh = (Number(s._v) || 0) >= (Number(c._v) || 0) || c._by === ctx.me;
  const byId = new Map(sub.map((p) => [String(p.id), p]));
  const txt = (v, n) => String(v == null ? '' : v).slice(0, n || 300);
  const taken = new Set(old.map((p) => lc(p.username)).concat(lc(c.username)));
  let changed = false;
  const people = [];
  for (const p of old) {
    const q = byId.get(String(p.id));
    byId.delete(String(p.id));
    if (!q) { if (Array.isArray(s.people) && ctx.hasBase && fresh) { changed = true; continue; } people.push(p); continue; }
    if (!fresh) { people.push(p); continue; }
    const m = Object.assign({}, p);
    PERSON_FIELDS.forEach((k) => { if (q[k] !== undefined) m[k] = txt(q[k]); });
    const un = lc(q.username);
    if (un !== lc(p.username) && okPersonName(un) && !taken.has(un)) { taken.add(un); m.username = un; }
    if (p.status !== 'pending' && ['active', 'locked'].includes(q.status)) m.status = q.status; // đang chờ duyệt: chỉ Hành chính duyệt được
    if (!sameItem(m, p, ['last_at'])) changed = true;
    people.push(m);
  }
  for (const q of byId.values()) {
    const un = lc(q.username);
    if (!okPersonName(un) || taken.has(un) || people.length >= 300) continue;
    taken.add(un);
    const id = Number(q.id);
    const m = { id: Number.isSafeInteger(id) && id > 0 && id < ctx.idMax && !ctx.personIds.has(id) ? id : ctx.newId(), username: un };
    PERSON_FIELDS.forEach((k) => { m[k] = txt(q[k]); });
    m.status = 'pending'; m.created_at = txt(q.created_at, 30);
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
      onUpdate: (s, r) => {
        if (!isAdmin) return allowedRecord(s, r, actor, company);
        const merged = clone(s);
        merged.board_id = r.board_id; // không "đẩy" Hồ sơ sang Ban khác
        return merged;
      },
      onNew: (s) => {
        const cand = clone(s);
        if (isAdmin) { // Admin chính: lưu đúng Ban đã chọn trên Hồ sơ (không phải Ban của phiên)
          const bs = (Array.isArray(sub.boards) ? sub.boards : full.boards);
          if (!bs.some((b) => b && Number(b.id) === Number(cand.board_id))) cand.board_id = bid;
          return cand;
        }
        cand.board_id = bid;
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
      ignore: ['password'],
      force: isNewPlainPw,
      noRevive: !isAdmin,
      // Tài khoản ẩn không gửi xuống client (trừ chính mình) → không cho client sửa/xóa, tránh xóa nhầm khi lưu
      canWrite: (u) => inScope(u) && !(u.role === 'admin' && !isAdmin) && (isAdmin || !u.hidden || Number(u.id) === Number(actor.userId)),
      onUpdate: async (s, u) => {
        const m = clone(s);
        m.username = u.username; // không đổi tên đăng nhập
        if (!isAdmin) { m.role = u.role; m.board_id = u.board_id; }
        if (['admin', 'admin_sub'].includes(m.role)) m.hidden = true;
        m.password = await pwFrom(s, u); // giữ hash cũ, trừ khi được đặt mật khẩu mới
        return m;
      },
      onNew: async (s) => {
        if (isSeedAdmin(s)) return null; // máy cầm bản cũ tự chèn tài khoản quản trị mẫu với mật khẩu mặc định → không nhận
        if (full.acct_seed_v1 && isDemoAcct(s)) return null; // tài khoản mẫu cũ đã gỡ: máy còn bản cũ không thêm lại
        const un = lc(s.username);
        if (!un || full.users.some((x) => lc(x.username) === un && Number(x.id) !== Number(s.id)) || full.contractors.some((x) => lc(x.username) === un)) return null; // trùng tên đăng nhập
        const m = clone(s);
        if (!isAdmin) { m.board_id = bid; if (['admin', 'admin_sub'].includes(m.role)) return null; } // Hành chính không tạo được tài khoản Admin
        if (['admin', 'admin_sub'].includes(m.role)) m.hidden = true; // tài khoản Admin luôn ẩn
        m.password = (s.password && !isHashed(s.password)) ? await bcrypt.hash(String(s.password), 10) : (s.password || await bcrypt.hash(DEF_PW, 10));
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
  if (canManageCtr && Array.isArray(sub.contractors)) {
    const inScope = (c) => !!c && (isAdmin || Number(c.board_id) === bid);
    out.contractors = await mergeList(full.contractors, sub.contractors, ctx, {
      ignore: ['password'],
      force: isNewPlainPw,
      noRevive: !isAdmin,
      canWrite: inScope,
      onUpdate: async (s, c) => { const m = clone(s); if (!isAdmin) m.board_id = c.board_id; m.password = await pwFrom(s, c); return m; },
      onNew: async (s) => {
        const un = lc(s.username);
        if (!un || full.users.some((x) => lc(x.username) === un) || full.contractors.some((x) => lc(x.username) === un && Number(x.id) !== Number(s.id))) return null; // trùng tên đăng nhập
        const m = clone(s); if (!isAdmin) m.board_id = bid;
        m.password = (s.password && !isHashed(s.password)) ? await bcrypt.hash(String(s.password), 10) : (s.password || await bcrypt.hash(DEF_PW, 10));
        return m;
      }
    });
  } else if (actor.type === 'contractor' && Array.isArray(sub.contractors)) {
    // Nhà thầu chỉ sửa được danh sách người đăng ký của mình; tên công ty, tài khoản, trạng thái, Ban do Hành chính quản lý
    out.contractors = full.contractors.map((c) => {
      if (Number(c.id) === Number(actor.contractorId)) {
        const s = sub.contractors.find((x) => Number(x.id) === Number(c.id));
        if (s) return mergeOwnContractor(s, c, ctx);
      }
      return c;
    });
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
      if (/^dm:[uc]:\d+\|[uc]:\d+$/.test(t)) return threadHasKey(t, me);
      if (t.startsWith('g:')) return myGroups.has(t);
      if (t.startsWith('grp:')) return actor.type === 'staff' && (isAdmin || Number(t.slice(4)) === bid);
      return false;
    };
    const cleanMsg = (s, id) => Object.assign(clone(s), { id, from: me, text: String(s.text == null ? '' : s.text).slice(0, 4000) });
    const result = (full.chats.msgs || []).map((m) => {
      if (m.from === me) { const s = subMsgById.get(String(m.id)); if (s && s.from === me) return Object.assign(cleanMsg(s, m.id), { tid: m.tid, ts: m.ts }); }
      return m;
    });
    for (const s of subMsgById.values()) {
      if (s.from === me && !fullMsgById.has(String(s.id)) && canPost(String(s.tid))) result.push(cleanMsg(s, s.id));
    }
    out.chats.msgs = result;
    out.chats.reads = clone(full.chats.reads || {});
    if (sub.chats.reads && sub.chats.reads[me] && typeof sub.chats.reads[me] === 'object') out.chats.reads[me] = sub.chats.reads[me];
    // Admin "xem thử" dưới tên tài khoản khác: ghi được mốc đã đọc của tài khoản đang xem thử
    if (isAdmin && sub.chats.reads && typeof sub.chats.reads === 'object') {
      for (const [k, o] of Object.entries(sub.chats.reads)) {
        if (k === me || !o || typeof o !== 'object' || !/^[uc]:\d+$/.test(k)) continue;
        out.chats.reads[k] = Object.assign({}, out.chats.reads[k] || {}, o);
      }
    }
    // Ẩn / ghim cuộc trò chuyện: riêng từng người
    for (const f of ['hidden', 'pins']) {
      out.chats[f] = clone(full.chats[f] || {});
      if (sub.chats[f] && sub.chats[f][me] !== undefined && typeof sub.chats[f][me] === 'object') out.chats[f][me] = sub.chats[f][me];
    }
    // Nhóm: người lập nhóm đổi tên / thêm bớt thành viên / xóa nhóm; thành viên chỉ tự rời nhóm
    const okMembers = (a) => [...new Set((Array.isArray(a) ? a : []).map(String).filter((k) => /^[uc]:\d+$/.test(k)))].slice(0, 500);
    const subGroups = new Map((Array.isArray(sub.chats.groups) ? sub.chats.groups : []).filter((g) => g && g.id != null).map((g) => [String(g.id), g]));
    const goneTids = new Set();
    out.chats.groups = [];
    for (const g of clone(full.chats.groups || [])) {
      const q = subGroups.get(String(g.id)), mem = Array.isArray(g.members) ? g.members : [];
      subGroups.delete(String(g.id));
      if (!q) {
        if (g.created_by === me && Array.isArray(sub.chats.groups) && g._v != null && ctx.hasBase && g._v <= ctx.base) { goneTids.add('g:' + g.id); continue; }
        out.chats.groups.push(g); continue;
      }
      if (g.created_by === me && (Number(q._v) || 0) >= (Number(g._v) || 0)) {
        const members = okMembers(q.members), name = String(q.name || g.name || '').slice(0, 80);
        if (name !== g.name || JSON.stringify(members) !== JSON.stringify(mem)) { g.name = name; g.members = members; g._v = ctx.seq; }
      } else if (mem.includes(me) && Array.isArray(q.members) && !q.members.includes(me)) { g.members = mem.filter((k) => k !== me); g._v = ctx.seq; }
      if (g._v == null) g._v = ctx.seq;
      if (g.members && !g.members.length) { goneTids.add('g:' + g.id); continue; }
      out.chats.groups.push(g);
    }
    for (const g of subGroups.values()) {
      if (g._v != null || g.created_by !== me || !Number.isSafeInteger(Number(g.id)) || Number(g.id) >= ctx.idMax) continue;
      out.chats.groups.push({ id: g.id, name: String(g.name || '').slice(0, 80), members: okMembers([me].concat(g.members || [])), created_by: me, created_at: Number(g.created_at) || Date.now(), _v: ctx.seq });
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
  if (a.mc) return res.status(403).json({ error: 'must_change', message: 'Cần đổi mật khẩu mặc định trước khi sử dụng.' });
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
  const u0 = db.users.find((x) => lc(x.username) === uname), c0 = db.contractors.find((x) => lc(x.username) === uname);
  const acc = uname ? (wantCtr ? (c0 || u0) : (u0 || c0)) : null;
  // Luôn so đúng 1 lần mật khẩu, câu báo lỗi như nhau → không dò được tên đăng nhập nào có thật
  const good = await bcrypt.compare(String(password || '').slice(0, 200), String((acc && acc.password) || DUMMY_HASH));
  if (!acc || !good) return res.status(401).json({ error: 'bad', message: wantCtr ? 'Tên đăng nhập hoặc mật khẩu Nhà thầu không đúng.' : 'Tên đăng nhập hoặc mật khẩu không đúng.' });
  gate.ok();
  if (acc !== (wantCtr ? c0 : u0)) { // đúng mật khẩu nhưng chọn nhầm tab
    return res.status(401).json(wantCtr ? { error: 'staff_tab', message: 'Đây là tài khoản nội bộ Ban QLDA. Vui lòng chuyển sang tab "Nhân sự Ban".' } : { error: 'ctr_tab', message: 'Đây là tài khoản Nhà thầu độc lập. Vui lòng chuyển sang tab "Nhà thầu (Độc lập)".' });
  }
  if (acc.status === 'locked') return res.status(403).json({ error: 'locked', message: wantCtr ? 'Tài khoản tổng của Nhà thầu này đang bị tạm khóa.' : 'Tài khoản đang bị tạm khóa.' });
  const mc = isEasyPw(password, acc.username), pv = pwMark(acc.password);
  if (wantCtr) {
    const c = acc;
    if (boardId != null && boardId !== '' && Number(c.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${c.username}" không thuộc Ban QLDA đã chọn.` });
    await newSession(req, res, { type: 'contractor', contractorId: c.id, boardId: Number(c.board_id), actorId: null, pv, mc });
    await presTouch({ type: 'contractor', contractorId: c.id }, true);
    const cb = db.boards.find((b) => Number(b.id) === Number(c.board_id));
    return res.json({ ok: true, needActor: true, mustChange: mc, contractor: stripPwUser(c), board: cb ? { id: cb.id, name: cb.name } : null });
  }
  const u = acc;
  const freeBoard = u.role === 'admin_sub' && !(Number(u.board_id) > 0); // Admin phụ chưa gán Ban: chọn Ban sau khi đăng nhập
  if (u.role !== 'admin' && !freeBoard && boardId != null && boardId !== '' && Number(u.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${u.username}" không thuộc Ban QLDA đã chọn.` });
  // Đăng nhập trước, chọn Ban sau: Admin chính xem được mọi Ban; tài khoản khác gắn với Ban của mình
  const boardScope = u.role === 'admin' ? (Number(boardId) || Number((db.boards[0] || {}).id) || null) : (freeBoard ? (Number(boardId) || null) : Number(u.board_id));
  await newSession(req, res, { type: 'staff', userId: u.id, role: u.role, boardId: boardScope, pv, mc });
  await presTouch({ type: 'staff', userId: u.id }, true);
  return res.json({ ok: true, needActor: false, mustChange: mc, user: stripPwUser(u) });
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

// --- Nhà thầu chọn "ai là người đăng nhập" ---
app.post('/api/contractor-actor', needAuth, smallJson, h(async (req, res) => {
  const actor = req.actor;
  if (actor.type !== 'contractor') return res.status(403).json({ error: 'forbidden' });
  const db = await loadDB();
  const c = db.contractors.find((x) => Number(x.id) === Number(actor.contractorId));
  if (!c) return res.status(404).json({ error: 'notfound' });
  const personId = Number(req.body && req.body.personId) || null; // 0 / trống = đại diện mặc định của tài khoản tổng
  if (personId) {
    const p = (c.people || []).find((x) => Number(x.id) === personId);
    if (!p || (p.status && p.status !== 'active')) return res.status(403).json({ error: 'person', message: 'Người đăng ký không tồn tại, đang chờ duyệt hoặc đang bị khóa.' });
  }
  actor.actorId = personId;
  await store.setSession(sidOf(req), sessOf(actor), Date.now() + SESSION_TTL_MS);
  await presTouch(actor, true);
  res.json({ ok: true });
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
  if (actor.type !== 'staff' || !['admin', 'admin_sub', 'admin_office'].includes(actor.role)) return res.status(403).json({ error: 'forbidden' });
  const k = lc(req.query.u);
  if (!k) return res.json({ free: false });
  const db = await loadDB();
  res.json({ free: !db.users.some((x) => lc(x.username) === k) && !db.contractors.some((x) => lc(x.username) === k) });
}));

// --- Đọc dữ liệu đã lọc theo người ---
app.get('/api/db', needAuth, h(async (req, res) => {
  const out = await withLock(async () => {
    const db = await loadDB();
    const row = await store.getKV(DB_KEY);
    const f = filterDB(db, req.actor);
    f.nextId = await reserveIds(db, ID_BLOCK);
    return { db: f, updated_at: row ? row.updated_at : null };
  });
  res.json(out);
}));

// --- Ghi dữ liệu: máy chủ kiểm quyền rồi gộp ---
app.post('/api/save', needAuth, jsonBody, h(async (req, res) => {
  const out = await withLock(async () => {
    const full = await loadDB();
    const idStart = await reserveIds(full, 1000);
    let k = 0;
    const ctx = { newId: () => idStart + (k++), idMax: idStart + 1000 };
    const merged = await mergeDB(full, req.body && req.body.db, req.actor, ctx);
    await hashPlainPasswords(merged);
    const updated_at = await saveDB(merged);
    const f = filterDB(merged, req.actor);
    f.nextId = await reserveIds(merged, ID_BLOCK);
    return { ok: true, db: f, updated_at, conflicts: ctx.conflicts || 0 };
  });
  res.json(out);
}));

// --- Đổi mật khẩu (kiểm mật khẩu cũ ở máy chủ). Đổi xong: mọi thiết bị khác đang đăng nhập tài khoản này bị đăng xuất ---
app.post('/api/change-password', smallJson, h(async (req, res) => {
  const actor = await getActor(req);
  if (!actor) return res.status(401).json({ error: 'auth', message: 'Phiên đăng nhập đã hết hiệu lực. Vui lòng đăng nhập lại.' });
  const { oldp, newp } = req.body || {};
  const gate = loginGate(req, 'chg:' + actorKey(actor));
  if (!gate) return res.status(429).json(TOO_MANY);
  const r = await withLock(async () => {
    const db = await loadDB();
    const acc = actor.type === 'contractor'
      ? db.contractors.find((c) => Number(c.id) === Number(actor.contractorId))
      : db.users.find((u) => Number(u.id) === Number(actor.userId));
    if (!acc) return { code: 404, body: { error: 'notfound' } };
    if (!(await bcrypt.compare(String(oldp || '').slice(0, 200), String(acc.password || '')))) return { code: 400, body: { error: 'oldwrong', message: 'Mật khẩu hiện tại không đúng.' } };
    gate.ok();
    const np = String(newp || '');
    if (np.length < 8 || np.length > 72) return { code: 400, body: { error: 'weak', message: 'Mật khẩu mới tối thiểu 8 ký tự.' } };
    if (isEasyPw(np, acc.username) || np === String(oldp)) return { code: 400, body: { error: 'weak', message: 'Mật khẩu mới quá dễ đoán hoặc trùng mật khẩu cũ. Vui lòng chọn mật khẩu khác.' } };
    acc.password = await bcrypt.hash(np, 10);
    await saveDB(db);
    await store.setSession(sidOf(req), sessOf(Object.assign({}, actor, { pv: pwMark(acc.password), mc: false })), Date.now() + SESSION_TTL_MS);
    return { code: 200, body: { ok: true } };
  });
  res.status(r.code).json(r.body);
}));

// --- File đính kèm của Kho lưu trữ ---
//     Xem: người được xem tài liệu chứa file đó. Tải lên / xóa: Hành chính của Ban và Admin chính.
const rawFile = express.raw({ type: '*/*', limit: '35mb' });
const FILE_MIME = /^(application\/pdf|image\/(png|jpe?g|gif|webp|bmp|heic|heif|avif))$/i;
const isAdminActor = (a) => a.type === 'staff' && a.role === 'admin';
const canPutFiles = (a) => a.type === 'staff' && ['admin', 'admin_office'].includes(a.role);
const fileKey = (req, res, next) => (/^[\w.-]{6,160}$/.test(req.params.key) ? next() : res.status(400).json({ error: 'key', message: 'Mã file không hợp lệ.' }));
async function fileRefs(key) { let r = IDX.files.get(key); if (!r) { await loadDB(); r = IDX.files.get(key); } return r || []; }
function canReadFile(a, refs) {
  if (isAdminActor(a)) return true;
  const bid = bidOf(a);
  if (a.type === 'staff') return refs.length ? refs.some((d) => d.board === bid) : canPutFiles(a);
  const me = IDX.acct.get(actorKey(a));
  return !!me && refs.some((d) => d.board === bid && !d.internal && d.contractor === me.company);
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
const ACCT_SEED_V1 = [{"username": "khuongd", "name": "Đỗ Khương", "role": "admin_office", "dept": "Bộ phận Hành chính", "title": "Nhân viên Hành chính", "phone": "0918817468", "email": "khuongd@sungroup.com.vn"}, {"username": "thanhnt", "name": "Nguyễn Thanh Phong", "role": "qs_mgr", "dept": "Quản lý QS", "title": "Quản lý QS", "phone": "0933555573", "email": "phongnt@sungroup.com.vn"}, {"username": "duchm01", "name": "Hoàng Minh Đức", "role": "qs_mgr", "dept": "Quản lý QS", "title": "Quản lý QS", "phone": "0329977148", "email": "duchm01@sungroup.com.vn"}, {"username": "thanglm01", "name": "Lê Minh Thắng", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0852779797", "email": "thanglm01@sungroup.com.vn"}, {"username": "bachnx02", "name": "Nguyễn Xuân Bách", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0764676389", "email": "bachnx02@sungroup.com.vn"}, {"username": "vynta", "name": "Nguyễn Thị Ái Vy", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0966908712", "email": "vynta@sungroup.com.vn"}, {"username": "phucvd", "name": "Võ Đình Phúc", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0912201751", "email": "phucvd@sungroup.com.vn"}, {"username": "tinthd", "name": "Thân Hoàng Đức Tín", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0934886545", "email": "tinthd@sungroup.com.vn"}, {"username": "khoabv", "name": "Bùi Văn Khoa", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0565311999", "email": "khoabv@sungroup.com.vn"}];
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
      departments: ['Bộ phận Hành chính', 'Quản lý GSHT Hạ tầng', 'GSHT Hạ tầng', 'Quản lý GSHT Xây dựng', 'GSHT Xây dựng', 'Bộ phận Trắc đạc', 'Quản lý Trắc đạc', 'Bộ phận QS', 'Quản lý QS', 'Bộ phận Quản trị', 'Trưởng Ban QLDA', 'Phó Ban QLDA'],
      titles: ['Trưởng ban QLDA', 'Phó ban QLDA', 'Quản lý Hiện trường', 'Quản lý QS', 'Kỹ sư Hiện trường', 'Kỹ sư GSHT Hạ tầng', 'Kỹ sư GSHT Xây dựng', 'Quản lý GSHT Hạ tầng', 'Quản lý GSHT Xây dựng', 'Quản lý Trắc đạc', 'Kỹ sư Trắc đạc', 'Chuyên viên QS', 'Nhân viên Hành chính'] })); // quy trình (structure): trình duyệt tự bổ sung mặc định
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
    if (applyAdminPwV2(db)) { dirty = true; console.log('Đã đổi mật khẩu tài khoản admin.'); }
    if (ensureAdmins(db)) { dirty = true; console.log('Đã tạo / khôi phục tài khoản Admin chính (admin).'); }
    if (await hashPlainPasswords(db)) { dirty = true; console.log('Đã băm các mật khẩu để trần trong dữ liệu hiện có.'); }
    if (dirty) await saveDB(db);
    for (const u of db.users) if (['admin', 'admin1'].includes(lc(u.username))) for (const p of ['111111', '111112', '123456']) if (await bcrypt.compare(p, String(u.password || ''))) console.warn(`CẢNH BÁO BẢO MẬT: tài khoản "${u.username}" vẫn dùng mật khẩu mặc định – hãy đổi ngay.`);
  } catch (e) { console.error('Lỗi khởi tạo/băm mật khẩu:', e.message); }
  app.listen(PORT, () => console.log(`Server chạy tại cổng ${PORT} (lưu trữ: ${store.kind})`));
})();
