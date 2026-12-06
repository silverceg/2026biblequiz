// 말씀 보석 퀴즈 서버: 게임 파일을 보여 주고, 아이들 기록과 순위표를 저장합니다.
// DATABASE_URL(Postgres)이 있으면 DB에, 없으면 data.json 파일에 저장합니다(파일은 재배포 때 지워질 수 있음).
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const REQUIRE_PIN = process.env.REQUIRE_PIN !== '0';
const SALT = process.env.PIN_SALT || 'gem-quiz-salt';
const PUB = path.join(__dirname, 'public');
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.json': 'application/json', '.png': 'image/png', '.md': 'text/plain; charset=utf-8' };

/* ---------- storage ---------- */
let db = null, mem = {}; const FILE = path.join(__dirname, 'data.json');
async function initStore() {
  if (process.env.DATABASE_URL) {
    const { Pool } = require('pg');
    const raw = process.env.DATABASE_URL.trim(); const local = /localhost|127\.0\.0\.1/.test(raw);
    const u = new URL(raw); u.searchParams.delete('sslmode'); u.searchParams.delete('channel_binding'); // Neon 주소의 옵션은 아래 ssl 설정으로 대신함
    db = new Pool({ connectionString: u.toString(), ssl: local ? false : { rejectUnauthorized: false }, max: 5 });
    await db.query(`create table if not exists players(id text primary key, name text not null, pin text, data jsonb not null default '{}'::jsonb, created_at timestamptz default now(), last_seen timestamptz default now(), activity text default '')`);
    console.log('DB 연결됨');
  } else {
    try { mem = JSON.parse(fs.readFileSync(FILE, 'utf8')) } catch (e) { mem = {} }
    console.log('DATABASE_URL 없음: data.json 파일에 저장합니다');
  }
}
let saveT = null;
const flush = () => { clearTimeout(saveT); saveT = setTimeout(() => fs.writeFile(FILE, JSON.stringify(mem), () => {}), 500) };
async function getP(id) { if (db) { const r = await db.query('select * from players where id=$1', [id]); return r.rows[0] || null } return mem[id] || null }
async function putP(p) {
  if (db) { await db.query(`insert into players(id,name,pin,data,last_seen,activity) values($1,$2,$3,$4,now(),$5) on conflict(id) do update set name=$2,pin=$3,data=$4,last_seen=now(),activity=$5`, [p.id, p.name, p.pin, p.data, p.activity || '']); return }
  p.last_seen = new Date().toISOString(); mem[p.id] = p; flush();
}
async function touch(id, act) { if (db) { await db.query('update players set last_seen=now(), activity=$2 where id=$1', [id, act || '']); return } if (mem[id]) { mem[id].last_seen = new Date().toISOString(); mem[id].activity = act || ''; flush() } }
async function allP() { if (db) { const r = await db.query('select id,name,data,last_seen,activity from players'); return r.rows } return Object.values(mem) }

/* ---------- helpers ---------- */
const cleanName = s => String(s || '').replace(/\s+/g, ' ').trim().slice(0, 12);
const idOf = n => n.replace(/\s/g, '').toLowerCase();
const hash = (id, pin) => crypto.createHash('sha256').update(SALT + ':' + id + ':' + pin).digest('hex');
const isObj = v => v && typeof v === 'object' && !Array.isArray(v);
// 두 기기의 기록 합치기: 숫자는 큰 값, 'best'(기록 시간)는 작은 값, 'lv'와 설정은 새 값, 목록은 긴 쪽
function merge(a, b, key) {
  if (b === undefined) return a; if (a === undefined) return b;
  if (key === 'lv' || key === 'set') return isObj(b) ? Object.assign({}, a, b) : b;
  if (isObj(a) && isObj(b)) { const o = {}; for (const k of new Set([...Object.keys(a), ...Object.keys(b)])) o[k] = merge(a[k], b[k], k); return o }
  if (typeof a === 'number' && typeof b === 'number') return key && /^books|^rush|^surv/.test(key) && key.startsWith('books') ? Math.min(a, b) : Math.max(a, b);
  if (Array.isArray(a) && Array.isArray(b)) { if (key === 'badges') return [...new Set([...a, ...b])]; return b.length >= a.length ? b : a }
  return b;
}
function seoulDay(off = 0) { const d = new Date(Date.now() + 9 * 3600e3 - off * 864e5); return d.toISOString().slice(0, 10) }
const SUBJ = ['행글라이더', '윙러너', '스카이스토머', '어드벤처 1권', '어드벤처 2권', '챌린지 1권', '챌린지 2권'];
function summary(p) {
  const d = p.data || {}, days = d.days || {};
  const week = [0, 1, 2, 3, 4, 5, 6].reduce((s, i) => s + (days[seoulDay(i)] || 0), 0);
  const total = Object.values(days).reduce((s, v) => s + (+v || 0), 0);
  const gems = {}; let g = 0; for (const s of SUBJ) { gems[s] = (d[s] && d[s].gems) || 0; g += gems[s] }
  const rush = {}; for (const s of SUBJ) { rush[s] = (d[s] && d[s].best && d[s].best.rush) || 0 }
  let st = 0; for (let i = days[seoulDay(0)] ? 0 : 1; days[seoulDay(i)]; i++) st++;
  return { name: p.name, today: days[seoulDay(0)] || 0, week, total, gems: g, gemsBy: gems, rush, streak: st, badges: (d.badges || []).length,
    online: Date.now() - new Date(p.last_seen).getTime() < 3 * 60e3, seen: p.last_seen, activity: p.activity || '' };
}

/* ---------- http ---------- */
const hits = new Map();
function limited(ip) { const now = Date.now(), h = (hits.get(ip) || []).filter(t => now - t < 60e3); h.push(now); hits.set(ip, h); return h.length > 120 }
function send(res, code, obj) { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)) }
function body(req) { return new Promise((ok, bad) => { let b = ''; req.on('data', c => { b += c; if (b.length > 2e6) { bad(new Error('too big')); req.destroy() } }); req.on('end', () => { try { ok(b ? JSON.parse(b) : {}) } catch (e) { bad(e) } }) }) }
async function auth(q) {
  const name = cleanName(q.name), pin = String(q.pin || '');
  if (!name) return { err: 'name' };
  if (REQUIRE_PIN && !/^\d{4}$/.test(pin)) return { err: 'pin_format' };
  const id = idOf(name), p = await getP(id);
  if (!p) return { id, name, fresh: true, pinHash: REQUIRE_PIN ? hash(id, pin) : '' };
  if (REQUIRE_PIN && p.pin && p.pin !== hash(id, pin)) return { err: 'wrong_pin' };
  return { id, name: p.name, p };
}
async function api(req, res, url) {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0];
  if (limited(ip)) return send(res, 429, { error: 'slow_down' });
  if (req.method === 'GET' && url.pathname === '/api/config') return send(res, 200, { requirePin: REQUIRE_PIN, storage: db ? 'db' : 'file' });
  if (req.method === 'GET' && url.pathname === '/api/board') { const list = (await allP()).map(summary); return send(res, 200, { day: seoulDay(0), players: list }) }
  if (req.method !== 'POST') return send(res, 404, { error: 'not_found' });
  const q = await body(req); const a = await auth(q);
  if (a.err) return send(res, a.err === 'wrong_pin' ? 403 : 400, { error: a.err });
  if (url.pathname === '/api/login') {
    if (a.fresh) { const p = { id: a.id, name: a.name, pin: a.pinHash, data: isObj(q.data) ? q.data : {}, activity: '접속' }; await putP(p); return send(res, 200, { ok: true, name: p.name, data: p.data, created: true }) }
    await touch(a.id, '접속'); return send(res, 200, { ok: true, name: a.name, data: a.p.data || {} });
  }
  if (url.pathname === '/api/sync') {
    const base = a.fresh ? {} : (a.p.data || {}); const data = isObj(q.data) ? merge(base, q.data) : base;
    await putP({ id: a.id, name: a.name, pin: a.fresh ? a.pinHash : a.p.pin, data, activity: String(q.activity || '').slice(0, 40) });
    return send(res, 200, { ok: true, data });
  }
  if (url.pathname === '/api/ping') { if (!a.fresh) await touch(a.id, String(q.activity || '').slice(0, 40)); return send(res, 200, { ok: true }) }
  return send(res, 404, { error: 'not_found' });
}
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  try {
    if (url.pathname.startsWith('/api/')) return await api(req, res, url);
    let f = path.normalize(path.join(PUB, decodeURIComponent(url.pathname)));
    if (!f.startsWith(PUB)) { res.writeHead(403); return res.end() }
    if (url.pathname === '/' ) f = path.join(PUB, 'index.html');
    fs.readFile(f, (e, buf) => {
      if (e) { res.writeHead(404); return res.end('not found') }
      const ext = path.extname(f);
      res.writeHead(200, { 'Content-Type': TYPES[ext] || 'application/octet-stream', 'Cache-Control': ext === '.html' || f.endsWith('sw.js') ? 'no-cache' : 'public, max-age=86400' });
      res.end(buf);
    });
  } catch (e) { console.error(e); send(res, 500, { error: 'server' }) }
});
initStore().then(() => server.listen(PORT, () => console.log('말씀 보석 퀴즈 서버 시작: ' + PORT))).catch(e => { console.error('시작 실패', e); process.exit(1) });
