const express = require('express');
const path = require('path');
const crypto = require('crypto');
const bcrypt = require('bcryptjs');

let Pool = null;
try { Pool = require('pg').Pool; } catch (_) { /* pg chưa cài: chạy chế độ bộ nhớ */ }

const app = express();
app.disable('x-powered-by');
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
    out[p.slice(0, i).trim()] = decodeURIComponent(p.slice(i + 1).trim());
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
  return db;
}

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
async function saveDB(db) { return store.setKV(DB_KEY, JSON.stringify(db)); }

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
async function newSession(res, actor) {
  const token = crypto.randomBytes(32).toString('hex');
  await store.setSession(token, actor, Date.now() + SESSION_TTL_MS);
  const secure = process.env.NODE_ENV === 'production' ? '; Secure' : '';
  res.setHeader('Set-Cookie', `${COOKIE}=${token}; HttpOnly; Path=/; Max-Age=${SESSION_TTL_MS / 1000}; SameSite=Lax${secure}`);
  return token;
}
async function getActor(req) {
  const t = parseCookies(req)[COOKIE];
  if (!t) return null;
  return store.getSession(t);
}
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
function presFor(db, actor) {
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';
  const bid = Number(actor.boardId);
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

function filterDB(db, actor) {
  const out = clone(db);
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';

  if (isAdmin) {
    out.users = db.users.map(stripPwUser);
    out.contractors = db.contractors.map(stripPwUser);
    // admin thấy mọi thứ (đã bỏ mật khẩu)
    return out;
  }

  const bid = Number(actor.boardId);

  if (actor.type === 'staff') {
    out.boards = db.boards; // tên Ban, cơ cấu — không bí mật
    // Tài khoản ẩn (Admin phụ…) không hiện cho người khác, nhưng luôn gửi về cho chính người đó để đăng nhập được
    out.users = db.users.filter((u) => Number(u.id) === Number(actor.userId) || (!u.hidden && Number(u.board_id) === bid)).map(stripPwUser);
    out.contractors = db.contractors.filter((c) => Number(c.board_id) === bid).map(stripPwUser);
    out.records = db.records.filter((r) => Number(r.board_id) === bid);
    out.archives = (db.archives || []).filter((d) => Number(d.board_id) === bid);
    out.audit = (db.audit || []).filter((l) => Number(l.board_id) === bid && !l.hidden);
    out.packages = (db.packages || []).filter((x) => Number(x.board_id) === bid);
    out.settlements = (db.settlements || []).filter((x) => Number(x.board_id) === bid);
    out.gencons = (db.gencons || []).filter((x) => Number(x.board_id) === bid);
    out.investors = (db.investors || []).filter((x) => Number(x.board_id) === bid);
    out.drawings = (db.drawings || []).filter((x) => Number(x.board_id) === bid);
    out.chats = scopeChats(db, actor, false);
    return out;
  }

  // Nhà thầu: chỉ thấy công ty mình + hồ sơ của mình (không thấy hồ sơ nội bộ)
  const self = db.contractors.find((c) => Number(c.id) === Number(actor.contractorId));
  const company = self ? self.company : '__none__';
  out.boards = db.boards.filter((b) => Number(b.id) === bid);
  out.users = db.users.filter((u) => !u.hidden && Number(u.board_id) === bid)
    .map((u) => ({ id: u.id, name: u.name, role: u.role, board_id: u.board_id, dept: u.dept, title: u.title, phone: u.phone, email: u.email })); // chỉ thông tin liên hệ
  out.contractors = self ? [stripPwUser(self)] : [];
  out.records = db.records.filter((r) => r.contractor === company && Number(r.board_id) === bid && r.scope !== 'internal');
  out.archives = (db.archives || []).filter((d) => d.contractor === company && Number(d.board_id) === bid && d.scope !== 'internal');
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
  if (actor.type === 'staff') return Number(r.board_id) === Number(actor.boardId);
  // nhà thầu: chỉ Hồ sơ của công ty mình, không phải Hồ sơ Nội bộ (Nhà thầu không xem được nên cũng không được sửa/xóa)
  return r.contractor === company && Number(r.board_id) === Number(actor.boardId) && r.scope !== 'internal';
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
      if (fv <= ctx.base || mine) continue; // người này xóa (trong quyền)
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
  for (const sItem of [...subById.values(), ...news]) {
    const cand = await o.onNew(sItem);
    if (!cand || !o.canWrite(cand)) continue;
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

async function mergeDB(full, sub, actor, ctx) {
  const out = clone(full);
  if (!sub || typeof sub !== 'object') return out;
  const isAdmin = actor.type === 'staff' && actor.role === 'admin';
  const bid = Number(actor.boardId);
  const self = full.contractors.find((c) => Number(c.id) === Number(actor.contractorId));
  const company = self ? self.company : '__none__';
  const canManageUsers = actor.type === 'staff' && ['admin', 'admin_sub', 'admin_office'].includes(actor.role);
  const canManageCtr = actor.type === 'staff' && ['admin', 'admin_sub', 'admin_office'].includes(actor.role);
  const nextId = () => Math.max(Number(full.nextId) || 1000, Number(sub.nextId) || 0, Number(out.nextId) || 0);
  ctx.base = Number(sub.seq) || 0;
  ctx.seq = (Number(full.seq) || 0) + 1;
  ctx.me = actorKey(actor);
  ctx.conflicts = 0;
  out.seq = ctx.seq;

  // ---- 4.1 RECORDS ----
  if (Array.isArray(sub.records)) {
    out.records = await mergeList(full.records, sub.records, ctx, {
      canWrite: (r) => canWriteRecord(r, actor, isAdmin, company),
      onUpdate: (s, r) => {
        const merged = clone(s);
        // Khóa các trường phạm vi để không thể "đẩy" hồ sơ sang Ban/công ty khác
        merged.board_id = r.board_id;
        if (actor.type === 'contractor') { merged.contractor = company; if (merged.scope === 'internal') merged.scope = r.scope || 'ctr'; }
        return merged;
      },
      onNew: (s) => {
        const cand = clone(s);
        if (actor.type === 'staff') cand.board_id = bid;
        if (actor.type === 'contractor') { cand.board_id = bid; cand.contractor = company; if (cand.scope === 'internal') cand.scope = 'ctr'; }
        return cand;
      }
    });
  }

  // ---- 4.1b KHO LƯU TRỮ (chỉ admin & nhân sự trong Ban được ghi; nhà thầu không) ----
  const canWriteBoardItem = (d) => !!d && (isAdmin || (actor.type === 'staff' && Number(d.board_id) === bid));
  const boardItemOpts = {
    canWrite: canWriteBoardItem,
    onUpdate: (s, d) => { const m = clone(s); if (!isAdmin) m.board_id = d.board_id; return m; },
    onNew: (s) => { const m = clone(s); if (!isAdmin) m.board_id = bid; return m; }
  };
  if (Array.isArray(sub.archives) && actor.type === 'staff') {
    out.archives = await mergeList(full.archives || [], sub.archives, ctx, boardItemOpts);
  }

  // ---- 4.1c ĐẤU THẦU / THANH QUYẾT TOÁN / TỔNG THẦU (nhân sự trong Ban; nhà thầu không ghi) ----
  if (actor.type === 'staff') {
    for (const k of ['packages', 'settlements', 'gencons', 'investors']) {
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
        if (full.acct_seed_v1 && isDemoAcct(s)) return null; // tài khoản mẫu cũ đã gỡ: máy còn bản cũ không thêm lại
        const un = lc(s.username);
        if (!un || full.users.some((x) => lc(x.username) === un && Number(x.id) !== Number(s.id)) || full.contractors.some((x) => lc(x.username) === un)) return null; // trùng tên đăng nhập
        const m = clone(s);
        if (!isAdmin) { m.board_id = bid; if (['admin', 'admin_sub'].includes(m.role)) m.role = 'admin_office'; } // Hành chính không tạo được tài khoản Admin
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
    // Nhà thầu chỉ sửa được công ty mình (hồ sơ người đăng ký), giữ mật khẩu/username/status
    out.contractors = full.contractors.map((c) => {
      if (Number(c.id) === Number(actor.contractorId)) {
        const s = sub.contractors.find((x) => Number(x.id) === Number(c.id));
        if (s) { const m = clone(s); m.password = c.password; m.username = c.username; m.status = c.status; m.board_id = c.board_id; return m; }
      }
      return c;
    });
  }

  // ---- 4.4 CHAT (chỉ được gửi/thu hồi tin của chính mình) ----
  if (sub.chats && typeof sub.chats === 'object') {
    const me = actorKey(actor);
    const fullMsgById = new Map((full.chats.msgs || []).map((m) => [String(m.id), m]));
    const result = (full.chats.msgs || []).map((m) => {
      if (m.from === me) { const s = (sub.chats.msgs || []).find((x) => String(x.id) === String(m.id)); if (s && s.from === me) return s; }
      return m;
    });
    for (const s of (sub.chats.msgs || [])) {
      if (s && s.from === me && !fullMsgById.has(String(s.id))) result.push(s);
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
    const fullGroupIds = new Set((full.chats.groups || []).map((g) => String(g.id)));
    out.chats.groups = clone(full.chats.groups || []);
    for (const g of (sub.chats.groups || [])) {
      if (g && !fullGroupIds.has(String(g.id)) && (g.created_by === me || (Array.isArray(g.members) && g.members.includes(me)))) out.chats.groups.push(g);
    }
  }

  // ---- 4.5 NHẬT KÝ (chỉ nối thêm, trong Ban) ----
  if (Array.isArray(sub.audit)) {
    const fullIds = new Set((full.audit || []).map((l) => String(l.id)));
    out.audit = clone(full.audit || []);
    for (const l of sub.audit) {
      if (l && l.id != null && !fullIds.has(String(l.id)) && (isAdmin || Number(l.board_id) === bid)) { out.audit.push(l); fullIds.add(String(l.id)); }
    }
    // admin có thể xóa sạch nhật ký
    if (isAdmin && sub.audit.length === 0) out.audit = [];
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
app.use('/api', async (req, res, next) => { try { await store.init(); next(); } catch (e) { res.status(503).json({ error: e.message }); } });
const jsonBody = express.json({ limit: '50mb' });

// --- Công khai: chỉ để trình duyệt nhận biết có máy chủ API. Danh sách Ban chỉ hiện SAU khi đăng nhập ---
app.get('/api/public/boards', (req, res) => { res.json({ boards: [] }); });

// --- Đăng nhập ---
app.post('/api/login', jsonBody, async (req, res) => {
  try {
    const { boardId, tab, username, password } = req.body || {};
    const db = await loadDB();
    const uname = lc(username);
    if (tab === 'contractor') {
      const c = db.contractors.find((x) => lc(x.username) === uname);
      if (!c || !(await bcrypt.compare(String(password || ''), String(c.password || '')))) {
        const asStaff = db.users.some((u) => lc(u.username) === uname);
        return res.status(401).json({ error: asStaff ? 'staff_tab' : 'bad', message: asStaff ? 'Đây là tài khoản nội bộ Ban QLDA. Vui lòng chuyển sang tab "Nhân sự Ban".' : 'Tên đăng nhập hoặc mật khẩu Nhà thầu không đúng.' });
      }
      if (c.status === 'locked') return res.status(403).json({ error: 'locked', message: 'Tài khoản tổng của Nhà thầu này đang bị tạm khóa.' });
      if (boardId != null && boardId !== '' && Number(c.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${c.username}" không thuộc Ban QLDA đã chọn.` });
      await newSession(res, { type: 'contractor', contractorId: c.id, boardId: Number(c.board_id), actorId: null });
      await presTouch({ type: 'contractor', contractorId: c.id }, true);
      const cb = db.boards.find((b) => Number(b.id) === Number(c.board_id));
      return res.json({ ok: true, needActor: true, contractor: stripPwUser(c), board: cb ? { id: cb.id, name: cb.name } : null });
    }
    const u = db.users.find((x) => lc(x.username) === uname);
    if (!u || !(await bcrypt.compare(String(password || ''), String(u.password || '')))) {
      const asCtr = db.contractors.some((c) => lc(c.username) === uname);
      return res.status(401).json({ error: asCtr ? 'ctr_tab' : 'bad', message: asCtr ? 'Đây là tài khoản Nhà thầu độc lập. Vui lòng chuyển sang tab "Nhà thầu (Độc lập)".' : 'Tên đăng nhập hoặc mật khẩu không đúng.' });
    }
    const freeBoard = u.role === 'admin_sub' && !(Number(u.board_id) > 0); // Admin phụ chưa gán Ban: chọn Ban sau khi đăng nhập
    if (u.role !== 'admin' && !freeBoard && boardId != null && boardId !== '' && Number(u.board_id) !== Number(boardId)) return res.status(403).json({ error: 'board', message: `Tài khoản "@${u.username}" không thuộc Ban QLDA đã chọn.` });
    // Đăng nhập trước, chọn Ban sau: Admin chính xem được mọi Ban; tài khoản khác gắn với Ban của mình
    const boardScope = u.role === 'admin' ? (Number(boardId) || Number((db.boards[0] || {}).id) || null) : (freeBoard ? (Number(boardId) || null) : Number(u.board_id));
    await newSession(res, { type: 'staff', userId: u.id, role: u.role, boardId: boardScope });
    await presTouch({ type: 'staff', userId: u.id }, true);
    return res.json({ ok: true, needActor: false, user: stripPwUser(u) });
  } catch (e) { res.status(500).json({ error: 'server', message: e.message }); }
});

// --- Đổi Ban làm việc của phiên: Admin chính, hoặc Admin phụ chưa được gán Ban ---
app.post('/api/board-scope', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor || actor.type !== 'staff') return res.status(401).json({ error: 'auth' });
    const db = await loadDB();
    const u = db.users.find((x) => Number(x.id) === Number(actor.userId));
    const bd = db.boards.find((b) => Number(b.id) === Number((req.body || {}).boardId));
    if (!u || !bd) return res.status(400).json({ error: 'board', message: 'Ban QLDA không tồn tại.' });
    if (!(u.role === 'admin' || (u.role === 'admin_sub' && !(Number(u.board_id) > 0)))) return res.status(403).json({ error: 'forbidden', message: 'Tài khoản chỉ làm việc trong Ban được gán.' });
    const t = parseCookies(req)[COOKIE];
    await store.setSession(t, Object.assign({}, actor, { role: u.role, boardId: Number(bd.id) }), Date.now() + SESSION_TTL_MS);
    return res.json({ ok: true, boardId: Number(bd.id) });
  } catch (e) { res.status(500).json({ error: 'server', message: e.message }); }
});

// --- Nhà thầu chọn "ai là người đăng nhập" ---
app.post('/api/contractor-actor', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor || actor.type !== 'contractor') return res.status(401).json({ error: 'auth' });
    const db = await loadDB();
    const c = db.contractors.find((x) => Number(x.id) === Number(actor.contractorId));
    if (!c) return res.status(404).json({ error: 'notfound' });
    const personId = req.body && req.body.personId;
    const t = parseCookies(req)[COOKIE];
    actor.actorId = personId != null ? Number(personId) : null;
    await store.setSession(t, actor, Date.now() + SESSION_TTL_MS);
    await presTouch(actor, true);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/me', async (req, res) => {
  const actor = await getActor(req);
  res.json({ authed: !!actor, actor: actor || null });
});

app.post('/api/logout', async (req, res) => {
  const t = parseCookies(req)[COOKIE];
  try { const a = await getActor(req); if (a) await presLeave(a); } catch (_) { /* bỏ qua */ }
  if (t) await store.delSession(t);
  res.setHeader('Set-Cookie', `${COOKIE}=; HttpOnly; Path=/; Max-Age=0; SameSite=Lax`);
  res.json({ ok: true });
});

// --- Trạng thái hoạt động: trình duyệt báo "đang mở app", nhận lại trạng thái các tài khoản được xem ---
app.post('/api/ping', jsonBody, async (req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    if (req.body && req.body.leave) { await presLeave(actor); return res.json({ ok: true }); }
    await presTouch(actor);
    res.json({ now: Date.now(), ...presFor(await presDB(), actor) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Tùy chỉnh giao diện riêng của từng tài khoản (cột ẩn/hiện, độ rộng cột, bộ lọc, giao diện tối…) ---
const PREF_PREFIX = DB_KEY + '_PREF:';
app.get('/api/prefs', async (req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const r = await store.getKV(PREF_PREFIX + actorKey(actor));
    let prefs = null;
    try { prefs = r && r.value ? JSON.parse(r.value) : null; } catch (_) { prefs = null; }
    res.json({ prefs });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/api/prefs', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const p = req.body && req.body.prefs;
    if (!p || typeof p !== 'object' || Array.isArray(p)) return res.status(400).json({ error: 'bad_prefs' });
    const str = JSON.stringify(p);
    if (str.length > 256 * 1024) return res.status(413).json({ error: 'too_large' });
    await store.setKV(PREF_PREFIX + actorKey(actor), str);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Kiểm tra tên đăng nhập còn trống (Admin / Hành chính tạo tài khoản: so trên toàn hệ thống, kể cả tài khoản ẩn) ---
app.get('/api/username-free', async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor || actor.type !== 'staff' || !['admin', 'admin_sub', 'admin_office'].includes(actor.role)) return res.status(403).json({ error: 'forbidden' });
    const k = lc(req.query.u);
    if (!k) return res.json({ free: false });
    const db = await loadDB();
    res.json({ free: !db.users.some((x) => lc(x.username) === k) && !db.contractors.some((x) => lc(x.username) === k) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Đọc dữ liệu đã lọc theo người ---
app.get('/api/db', async (req, res) => {
  try {
    res.set('Cache-Control', 'no-store');
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const out = await withLock(async () => {
      const db = await loadDB();
      const row = await store.getKV(DB_KEY);
      const f = filterDB(db, actor);
      f.nextId = await reserveIds(db, ID_BLOCK);
      return { db: f, updated_at: row ? row.updated_at : null };
    });
    res.json(out);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Ghi dữ liệu: máy chủ kiểm quyền rồi gộp ---
app.post('/api/save', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const out = await withLock(async () => {
      const full = await loadDB();
      const idStart = await reserveIds(full, 1000);
      let k = 0;
      const ctx = { newId: () => idStart + (k++) };
      const merged = await mergeDB(full, req.body && req.body.db, actor, ctx);
      await hashPlainPasswords(merged);
      const updated_at = await saveDB(merged);
      const f = filterDB(merged, actor);
      f.nextId = await reserveIds(merged, ID_BLOCK);
      return { ok: true, db: f, updated_at, conflicts: ctx.conflicts || 0 };
    });
    res.json(out);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- Đổi mật khẩu (kiểm mật khẩu cũ ở máy chủ) ---
app.post('/api/change-password', jsonBody, async (req, res) => {
  try {
    const actor = await getActor(req);
    if (!actor) return res.status(401).json({ error: 'auth' });
    const { oldp, newp } = req.body || {};
    if (!newp || String(newp).length < 6) return res.status(400).json({ error: 'weak', message: 'Mật khẩu mới tối thiểu 6 ký tự.' });
    const r = await withLock(async () => {
      const db = await loadDB();
      const acc = actor.type === 'contractor'
        ? db.contractors.find((c) => Number(c.id) === Number(actor.contractorId))
        : db.users.find((u) => Number(u.id) === Number(actor.userId));
      if (!acc) return { code: 404, body: { error: 'notfound' } };
      if (!(await bcrypt.compare(String(oldp || ''), String(acc.password || '')))) return { code: 400, body: { error: 'oldwrong', message: 'Mật khẩu hiện tại không đúng.' } };
      acc.password = await bcrypt.hash(String(newp), 10);
      await saveDB(db);
      return { code: 200, body: { ok: true } };
    });
    res.status(r.code).json(r.body);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// --- File đính kèm: bắt buộc đăng nhập ---
const rawFile = express.raw({ type: '*/*', limit: '35mb' });
app.put('/api/files/:key', rawFile, async (req, res) => {
  try {
    if (!(await getActor(req))) return res.status(401).json({ error: 'auth' });
    const buf = Buffer.isBuffer(req.body) ? req.body : Buffer.from([]);
    if (!buf.length) return res.status(400).json({ error: 'Nội dung file trống.' });
    let name = req.params.key;
    if (req.headers['x-file-name']) { try { name = decodeURIComponent(String(req.headers['x-file-name'])); } catch (_) { name = String(req.headers['x-file-name']); } }
    const mime = String(req.headers['content-type'] || 'application/octet-stream').split(';')[0].trim();
    await store.setFile(req.params.key, name, mime, buf.length, buf);
    res.json({ ok: true, key: req.params.key, size: buf.length });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/api/files/:key', async (req, res) => {
  try {
    if (!(await getActor(req))) return res.status(401).json({ error: 'auth' });
    const row = await store.getFile(req.params.key);
    if (!row || !row.data) return res.status(404).json({ error: 'Không tìm thấy file.' });
    const name = row.name || req.params.key;
    res.set('Content-Type', row.mime_type || 'application/octet-stream');
    res.set('X-File-Name', encodeURIComponent(name));
    res.set('Content-Disposition', `inline; filename*=UTF-8''${encodeURIComponent(name)}`);
    res.set('Cache-Control', 'private, max-age=86400');
    res.send(row.data);
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.delete('/api/files/:key', async (req, res) => {
  try { if (!(await getActor(req))) return res.status(401).json({ error: 'auth' }); await store.delFile(req.params.key); res.json({ ok: true }); }
  catch (e) { res.status(500).json({ error: e.message }); }
});

// Chặn hẳn kho dữ liệu trần cũ
app.all('/api/data/:key', (req, res) => res.status(410).json({ error: 'Đã ngừng. Dùng /api/db và /api/save.' }));
app.all('/api/data/:key/meta', (req, res) => res.status(410).json({ error: 'Đã ngừng.' }));
app.use('/api', (req, res) => res.status(404).json({ error: 'Đường dẫn API không tồn tại.' }));

// Trang tĩnh
app.use(express.static(__dirname));
app.get('*', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));

// Danh sách tài khoản Ban QLDA Sài Gòn (Hành chính + QS) – bổ sung 1 lần, gỡ các tài khoản mẫu cũ (@bqlsaigon.vn); giữ nguyên mọi tài khoản Admin
// Mật khẩu mặc định cho mọi tài khoản mới / tài khoản mẫu (trừ tài khoản Admin)
const DEF_PW = '111111';
const ADMIN_PW = '111112'; // mật khẩu tài khoản admin
const ACCT_SEED_V1 = [{"username": "khuongd", "name": "Đỗ Khương", "role": "admin_office", "dept": "Bộ phận Hành chính", "title": "Nhân viên Hành chính", "phone": "0918817468", "email": "khuongd@sungroup.com.vn"}, {"username": "thanhnt", "name": "Nguyễn Thanh Phong", "role": "qs_mgr", "dept": "Quản lý QS", "title": "Quản lý QS", "phone": "0933555573", "email": "phongnt@sungroup.com.vn"}, {"username": "duchm01", "name": "Hoàng Minh Đức", "role": "qs_mgr", "dept": "Quản lý QS", "title": "Quản lý QS", "phone": "0329977148", "email": "duchm01@sungroup.com.vn"}, {"username": "thanglm01", "name": "Lê Minh Thắng", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0852779797", "email": "thanglm01@sungroup.com.vn"}, {"username": "bachnx02", "name": "Nguyễn Xuân Bách", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0764676389", "email": "bachnx02@sungroup.com.vn"}, {"username": "vynta", "name": "Nguyễn Thị Ái Vy", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0966908712", "email": "vynta@sungroup.com.vn"}, {"username": "phucvd", "name": "Võ Đình Phúc", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0912201751", "email": "phucvd@sungroup.com.vn"}, {"username": "tinthd", "name": "Thân Hoàng Đức Tín", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0934886545", "email": "tinthd@sungroup.com.vn"}, {"username": "khoabv", "name": "Bùi Văn Khoa", "role": "qs_staff", "dept": "Bộ phận QS", "title": "Chuyên viên QS", "phone": "0565311999", "email": "khoabv@sungroup.com.vn"}];
const ACCT_DEMO_OLD = ['hanh', 'dung', 'bao', 'minhc', 'lan', 'ung'];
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
  if (!db.deletedAdmin1 && !db.users.some((u) => lcu(u) === 'admin1')) {
    db.users.push(bump({ id: nextFree('users', 2), username: 'admin1', password: '123456', name: 'Quản trị ẩn danh', role: 'admin', board_id: null, dept: 'Hệ thống', title: 'Admin ẩn', phone: '', email: '', hidden: true, status: 'active' }));
    changed = true;
  }
  // Khôi phục khẩn cấp: đặt biến môi trường ADMIN_PASSWORD trên Railway → mật khẩu admin được đặt lại mỗi lần khởi động
  const envPw = process.env.ADMIN_PASSWORD;
  if (envPw && String(envPw).length >= 6) {
    const a = db.users.find((u) => lcu(u) === 'admin');
    if (a) { a.password = String(envPw); a.role = 'admin'; a.status = 'active'; bump(a); changed = true; }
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
        try { await saveDB(JSON.parse(require('fs').readFileSync(process.env.SEED_FILE, 'utf8'))); console.log('Đã nạp dữ liệu mẫu từ SEED_FILE.'); } catch (e) { console.error('Lỗi nạp SEED_FILE:', e.message); }
      }
    }
    const db = await loadDB();
    let dirty = false;
    if (applyAcctSeedV1(db, () => DEF_PW)) { dirty = true; console.log('Đã cập nhật danh sách tài khoản Ban QLDA (Hành chính + QS), giữ nguyên tài khoản Admin.'); }
    if (applyAdminPwV2(db)) { dirty = true; console.log('Đã đổi mật khẩu tài khoản admin.'); }
    if (ensureAdmins(db)) { dirty = true; console.log('Đã tạo / khôi phục tài khoản Admin chính (admin).'); }
    if (await hashPlainPasswords(db)) { dirty = true; console.log('Đã băm các mật khẩu để trần trong dữ liệu hiện có.'); }
    if (dirty) await saveDB(db);
  } catch (e) { console.error('Lỗi khởi tạo/băm mật khẩu:', e.message); }
  app.listen(PORT, () => console.log(`Server chạy tại cổng ${PORT} (lưu trữ: ${store.kind})`));
})();
