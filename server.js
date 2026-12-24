// 말씀 보석 퀴즈 서버: 게임 파일을 보여 주고, 아이들 기록과 순위표를 저장합니다.
// DATABASE_URL(Postgres)이 있으면 DB에, 없으면 data.json 파일에 저장합니다(파일은 재배포 때 지워질 수 있음).
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const REQUIRE_PIN = process.env.REQUIRE_PIN !== '0';
const SALT = process.env.PIN_SALT || 'gem-quiz-salt';
const ADMIN_PW = (process.env.ADMIN_PASSWORD || '').trim(); // 비어 있으면 관리자 기능 꺼짐
const PUB = path.join(__dirname, 'public');
const TYPES = { '.css': 'text/css; charset=utf-8', '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.json': 'application/json', '.png': 'image/png', '.md': 'text/plain; charset=utf-8', '.mp3': 'audio/mpeg', '.m4a': 'audio/mp4', '.ogg': 'audio/ogg', '.svg': 'image/svg+xml', '.webp': 'image/webp', '.ico': 'image/x-icon' };

/* ---------- storage ----------
   Neon(DB) 무료 사용량을 아끼려고: 서버가 켜질 때 DB를 한 번 읽어 메모리에 두고, 읽기는 모두 메모리에서 합니다.
   바뀐 기록은 모아 두었다가 몇 분에 한 번(FLUSH_MIN, 기본 10분) 한꺼번에 씁니다. 관리자가 바꾼 것은 몇 초 안에 씁니다.
   요청이 2분 동안 없을 때, 서버가 꺼질 때(SIGTERM)도 남은 것을 씁니다. 쓰는 사이에는 DB가 쉬다가(5분 뒤 자동 정지) 잠듭니다.
   DB가 잠깐 안 되면 기록은 메모리에 둔 채 계속 놀 수 있고, 되면 다시 씁니다. 켜질 때 DB가 안 되면 서버는 꺼지지 않고 "잠시 쉬는 중" 화면을 보여 주며 다시 연결해 봅니다. */
let db = null, ready = false, dbWait = '', mem = {}, memRoster = {}, memKV = {}; const FILE = path.join(__dirname, 'data.json'), RFILE = path.join(__dirname, 'roster.json'), KFILE = path.join(__dirname, 'kv.json');
const USE_DB = !!(process.env.DATABASE_URL || '').trim();
const LAZY = /^(bak|gh|ph)\|/; // 큰 값(하루 보관·섬 보관·사진)은 켤 때 읽지 않고 필요할 때만 DB에서 읽음
const FLUSH_MS = Math.max(.05, +process.env.FLUSH_MIN || 10) * 60e3;
const WAIT_MSG = '서버가 잠시 쉬는 중이에요. 조금 뒤에 다시 들어와 주세요. 기록은 그대로 있어요.';
const own = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
const dP = new Set(), dSeen = new Set(), dPdel = new Set(), dR = new Set(), dRdel = new Set(), dKV = new Map(), dKVpre = []; // 아직 DB에 안 쓴 것
let flushT = null, flushAt = 0, flushing = null, flushFails = 0, lastReq = Date.now(), inKV = new Map();
const LZC = new Map(); // 큰 값 조금만 기억
function lzSet(k, v) { LZC.delete(k); LZC.set(k, v); while (LZC.size > 40) LZC.delete(LZC.keys().next().value) }
const pending = () => dP.size + dSeen.size + dPdel.size + dR.size + dRdel.size + dKV.size + dKVpre.length;
function schedFlush(ms) { if (!db) return; const at = Date.now() + ms; if (flushT && flushAt <= at) return; clearTimeout(flushT); flushAt = at; flushT = setTimeout(() => { flushT = null; flushNow().catch(() => {}) }, ms) }
async function flushNow() {
  if (!db || !ready) return 0;
  while (flushing) await flushing.catch(() => {});
  if (!pending()) return 0;
  clearTimeout(flushT); flushT = null;
  const PD = [...dPdel], P = [...dP], S = [...dSeen].filter(id => !dP.has(id)), RD = [...dRdel], R = [...dR], KP = dKVpre.splice(0), KV = [...dKV.entries()];
  dPdel.clear(); dP.clear(); dSeen.clear(); dRdel.clear(); dR.clear(); dKV.clear(); inKV = new Map(KV);
  const n = PD.length + P.length + S.length + RD.length + R.length + KP.length + KV.length;
  flushing = (async () => {
    const c = await db.connect();
    try {
      await c.query('begin');
      if (PD.length) await c.query('delete from players where id = any($1)', [PD]);
      for (const id of P) { const p = mem[id]; if (!p) continue; await c.query(`insert into players(id,name,pin,data,last_seen,activity,created_at) values($1,$2,$3,$4,$5,$6,coalesce($7::timestamptz,now())) on conflict(id) do update set name=$2,pin=$3,data=$4,last_seen=$5,activity=$6`, [p.id, p.name, p.pin, JSON.stringify(p.data || {}), p.last_seen || new Date(), p.activity || '', p.created_at || null]) }
      for (const id of S) { const p = mem[id]; if (!p) continue; await c.query('update players set last_seen=$2, activity=$3 where id=$1', [id, p.last_seen || new Date(), p.activity || '']) }
      if (RD.length) await c.query('delete from roster where id = any($1)', [RD]);
      for (const id of R) { const e = memRoster[id]; if (!e) continue; await c.query('insert into roster(id,name,subj) values($1,$2,$3) on conflict(id) do update set name=$2,subj=$3', [e.id, e.name, e.subj || '']) }
      for (const pre of KP) await c.query('delete from kv where k like $1', [pre.replace(/[\\%_]/g, '\\$&') + '%']);
      for (const [k, v] of KV) await c.query('insert into kv(k,v) values($1,$2) on conflict(k) do update set v=$2', [k, JSON.stringify(v === undefined ? null : v)]);
      await c.query('commit');
    } catch (e) { try { await c.query('rollback') } catch (e2) { } throw e } finally { c.release() }
  })();
  try { await flushing; flushFails = 0; console.log('DB에 한꺼번에 씀: ' + n + '건'); return n }
  catch (e) { // 못 쓴 것은 다시 넣어 두고 나중에 또 씀 (그 사이 새로 바뀐 것은 그대로)
    flushFails++; console.log('DB 쓰기 실패(' + flushFails + '번째, 메모리에 그대로 둠): ' + (e.code || '') + ' ' + e.message);
    for (const id of PD) if (!mem[id]) dPdel.add(id); for (const id of P) if (mem[id]) dP.add(id); for (const id of S) if (mem[id]) dSeen.add(id);
    for (const id of RD) if (!memRoster[id]) dRdel.add(id); for (const id of R) if (memRoster[id]) dR.add(id);
    const newPre = [...dKVpre]; dKVpre.unshift(...KP);
    for (const [k, v] of KV) if (!dKV.has(k) && !newPre.some(pr => k.startsWith(pr))) dKV.set(k, v);
    schedFlush(Math.min(FLUSH_MS, 60e3 * Math.pow(2, Math.min(4, flushFails - 1))));
    return -1;
  } finally { flushing = null; inKV = new Map() }
}
async function connectDB() {
  const { Pool } = require('pg');
  const raw = process.env.DATABASE_URL.trim(); const local = /localhost|127\.0\.0\.1/.test(raw);
  const u = new URL(raw); u.searchParams.delete('sslmode'); u.searchParams.delete('channel_binding'); // Neon 주소의 옵션은 아래 ssl 설정으로 대신함
  const pool = new Pool({ connectionString: u.toString(), ssl: local ? false : { rejectUnauthorized: false }, max: 3, idleTimeoutMillis: 10000, connectionTimeoutMillis: 20000 }); // 쉬는 연결은 10초 뒤 닫음: DB가 잠들 수 있게
  pool.on('error', e => console.log('DB 연결 끊김(괜찮음): ' + e.message));
  try {
    await pool.query(`create table if not exists players(id text primary key, name text not null, pin text, data jsonb not null default '{}'::jsonb, created_at timestamptz default now(), last_seen timestamptz default now(), activity text default '')`);
    await pool.query(`create table if not exists roster(id text primary key, name text not null, subj text default '')`);
    await pool.query(`create table if not exists kv(k text primary key, v jsonb not null default '{}'::jsonb)`);
    const P = await pool.query('select id,name,pin,data,created_at,last_seen,activity from players');
    const R = await pool.query('select id,name,subj from roster');
    const K = await pool.query(`select k,v from kv where k not like 'bak|%' and k not like 'gh|%' and k not like 'ph|%'`);
    mem = {}; for (const r of P.rows) { if (!isObj(r.data)) r.data = {}; mem[r.id] = r }
    memRoster = {}; for (const r of R.rows) memRoster[r.id] = r;
    memKV = {}; for (const r of K.rows) memKV[r.k] = r.v;
    db = pool; ready = true; dbWait = '';
    console.log('DB 연결됨: 이름 ' + P.rows.length + '개를 메모리에 올림 (쓰기는 ' + Math.round(FLUSH_MS / 6e3) / 10 + '분마다 모아서)');
  } catch (e) { pool.end().catch(() => {}); throw e }
}
let dbTry = 0;
function startDB() {
  connectDB().catch(e => {
    dbTry++; const wait = Math.min(10 * 60e3, 30e3 * Math.pow(2, Math.min(5, dbTry - 1)));
    dbWait = e.code === '53000' || /quota/i.test(e.message) ? 'quota' : 'error';
    console.error('DB 연결 실패(' + dbTry + '번째): ' + (e.code || '') + ' ' + e.message + (dbWait === 'quota' ? ' → Neon 무료 사용량이 다 찼어요. 서버는 켜 둔 채 "잠시 쉬는 중" 화면을 보여 줍니다.' : '') + ' ' + Math.round(wait / 1000) + '초 뒤 다시 연결해 봄');
    setTimeout(startDB, wait);
  });
}
async function initStore() {
  if (USE_DB) { startDB(); return }
  try { mem = JSON.parse(fs.readFileSync(FILE, 'utf8')) } catch (e) { mem = {} }
  try { memRoster = JSON.parse(fs.readFileSync(RFILE, 'utf8')) } catch (e) { memRoster = {} }
  try { memKV = JSON.parse(fs.readFileSync(KFILE, 'utf8')) } catch (e) { memKV = {} }
  ready = true; console.log('DATABASE_URL 없음: data.json 파일에 저장합니다');
}
let saveT = null;
const flush = () => { clearTimeout(saveT); saveT = setTimeout(() => fs.writeFile(FILE, JSON.stringify(mem), () => {}), 500) };
const nowIso = () => new Date().toISOString();
function markP(id) { if (db) { dP.add(id); dPdel.delete(id); schedFlush(FLUSH_MS) } else flush() }
async function getP(id) { return mem[id] || null }
async function putP(p) { const old = mem[p.id]; p.last_seen = nowIso(); p.created_at = (old && old.created_at) || p.created_at || nowIso(); mem[p.id] = p; markP(p.id) }
async function touch(id, act) { const p = mem[id]; if (!p) return; p.last_seen = nowIso(); p.activity = act || ''; if (db) { dSeen.add(id); schedFlush(FLUSH_MS) } else flush() }
async function delP(ids) { let n = 0; for (const id of ids) if (mem[id]) { delete mem[id]; n++; if (db) { dPdel.add(id); dP.delete(id); dSeen.delete(id) } } if (db) schedFlush(FLUSH_MS); else flush(); return n }
async function setPin(id, pin) { if (mem[id]) { mem[id].pin = pin; markP(id) } }
async function setData(id, data) { if (mem[id]) { mem[id].data = data; markP(id) } }
const rSave = () => { if (db) schedFlush(FLUSH_MS); else fs.writeFile(RFILE, JSON.stringify(memRoster), () => {}) };
async function rosterAll() { return Object.values(memRoster).sort((a, b) => a.name.localeCompare(b.name)) }
async function rosterGet(id) { return memRoster[id] || null }
async function rosterCount() { return Object.keys(memRoster).length }
async function rosterPut(e) { memRoster[e.id] = e; if (db) { dR.add(e.id); dRdel.delete(e.id) } rSave() }
async function rosterDel(ids) { for (const id of ids) { delete memRoster[id]; if (db) { dRdel.add(id); dR.delete(id) } } rSave() }
async function kvGet(k) {
  if (db && LAZY.test(k)) { if (dKV.has(k)) return dKV.get(k); if (inKV.has(k)) return inKV.get(k); if (LZC.has(k)) return LZC.get(k); const r = await db.query('select v from kv where k=$1', [k]); const v = r.rows[0] ? r.rows[0].v : null; lzSet(k, v); return v }
  const v = own(memKV, k) ? memKV[k] : null; return v === undefined ? null : v;
}
async function kvPut(k, v) { if (db) { if (LAZY.test(k)) { v = v == null ? null : JSON.parse(JSON.stringify(v)); lzSet(k, v) } // 큰 값은 지금 모습을 따로 떠 둠(나중에 쓸 때 바뀌지 않게)
   else memKV[k] = v; dKV.set(k, v); schedFlush(FLUSH_MS); return } memKV[k] = v; fs.writeFile(KFILE, JSON.stringify(memKV), () => {}) }
async function kvDelPrefix(pre) { for (const k of Object.keys(memKV)) if (k.startsWith(pre)) delete memKV[k]; if (db) { for (const k of [...dKV.keys()]) if (k.startsWith(pre)) dKV.delete(k); for (const k of [...LZC.keys()]) if (k.startsWith(pre)) LZC.delete(k); dKVpre.push(pre); schedFlush(FLUSH_MS); return } fs.writeFile(KFILE, JSON.stringify(memKV), () => {}) }
async function allP() { return Object.values(mem) }
// 요청이 2분 동안 없으면 남은 것을 씀 (아이들이 다 나간 뒤 DB가 일찍 잠들 수 있게)
setInterval(() => { if (db && ready && pending() && Date.now() - lastReq > 120e3) flushNow().catch(() => {}) }, 30e3).unref();
let stopping = false;
async function stopFlush(sig) { if (stopping) return; stopping = true; try { if (PT) await kvPut('ptime', PT); if (ERRS) await kvPut('errs', ERRS) } catch (e) { } console.log(sig + ': 꺼지기 전에 남은 기록을 DB에 씀 (' + pending() + '건)'); try { await Promise.race([flushNow(), new Promise(r => setTimeout(r, 20e3))]) } catch (e) { } process.exit(0) }
process.on('SIGTERM', () => stopFlush('SIGTERM')); process.on('SIGINT', () => stopFlush('SIGINT'));

/* ---------- helpers ---------- */
const cleanName = s => String(s || '').replace(/\s+/g, ' ').trim().slice(0, 12);
const idOf = n => n.replace(/\s/g, '').toLowerCase();
const hash = (id, pin) => crypto.createHash('sha256').update(SALT + ':' + id + ':' + pin).digest('hex');
const isObj = v => v && typeof v === 'object' && !Array.isArray(v);
// 두 기기의 기록 합치기: 숫자는 큰 값, 'best'(기록 시간)는 작은 값, 'lv'와 설정은 새 값, 목록은 긴 쪽
function merge(a, b, key) {
  if (b === undefined) return a; if (a === undefined) return b;
  if (key === 'lv' || key === 'set') return isObj(b) ? Object.assign({}, a, b) : b;
  if (key === 'look') return lookPick(a, b);
  if (key === 'garden' && isObj(a) && isObj(b)) return gardenPick(a, b) ? b : a; // 섬은 통째로 하나만 (쓴 재료가 되살아나지 않게)
  if (isObj(a) && isObj(b)) { const o = {}; for (const k of new Set([...Object.keys(a), ...Object.keys(b)])) o[k] = merge(a[k], b[k], k); return o }
  if (typeof a === 'number' && typeof b === 'number') return key && /^books|^rush|^surv/.test(key) && key.startsWith('books') ? Math.min(a, b) : Math.max(a, b);
  if (Array.isArray(a) && Array.isArray(b)) { if (key === 'badges' || key === 'own') return [...new Set([...a, ...b])]; return b.length >= a.length ? b : a }
  return b;
}
// 캐릭터 모습 고르기 (12/23): 모습 번호를 '큰 숫자'로 합쳐서, 한 번 입어 본 치마(2)·긴 머리가 바지(0)로 돌아가지 않던 문제.
// 모습은 통째로 하나만. ts = 꾸미기 창에서 마지막으로 바꾼 시각, ts:0 = 폰이 스스로 정한 첫 모습(서버에 꾸민 모습이 있으면 받지 않음)
function lookPick(a, b) {
  if (!isObj(b)) return a; if (!isObj(a)) return b;
  const at = +a.ts || 0;
  let o; if (b.ts === 0 && (a.rs || a.v === 2)) o = a; else o = (+b.ts || 0) >= at ? b : a;
  if (o.ts === undefined && o.g === 'm' && o.bot === 2) o = Object.assign({}, o, { bot: 0 }); // 고치기 전에 치마로 굳은 남자 캐릭터는 바지로
  return o;
}
// 섬 고르기 (12/19): 폰에 남은 예전 섬이 저장할 때 새 시각(ts)을 받아 서버의 더 큰 섬을 덮던 문제.
// 폰은 마지막으로 서버에서 받은 섬 시각을 sb로 보냄. sb가 서버 섬 시각보다 앞이면 예전 섬을 고친 것이라 받지 않음.
// sb가 없는 예전 화면도, 집 단계가 내려가는 섬은 받지 않음(관리자 되돌리기는 epoch로 따로 함).
function gardenPick(a, b) {
  const at = +a.ts || 0, bt = +b.ts || 0;
  if (bt < at) return false; if (bt === at) return true;
  if ((+b.house || 0) < (+a.house || 0)) return false; // 집은 내려가지 않음 (섬 레벨은 물건을 치우면 내려갈 수 있어서 보지 않음)
  if (b.sb === undefined || b.sb === null) return true;
  return (+b.sb || 0) >= at;
}
function seoulDay(off = 0) { const d = new Date(Date.now() + 9 * 3600e3 - off * 864e5); return d.toISOString().slice(0, 10) }
const SUBJ = ['행글라이더', '윙러너', '스카이스토머', '어드벤처 1권', '어드벤처 2권', '챌린지 1권', '챌린지 2권'];
const SUBJ_ALIAS = [['행글라이더', /행글/], ['윙러너', /윙/], ['스카이스토머', /스카이|스토머/], ['어드벤처 1권', /어드.*1|어드벤처1|adv.*1/i], ['어드벤처 2권', /어드.*2|어드벤처2|adv.*2/i], ['챌린지 1권', /챌.*1/], ['챌린지 2권', /챌.*2/]];
const subjOf = t => { t = String(t || '').replace(/\s/g, ''); if (!t) return ''; for (const [n, re] of SUBJ_ALIAS) if (t === n.replace(/\s/g, '') || re.test(t)) return n; return '' };
function summary(p) {
  const d = p.data || {}, days = d.days || {};
  const week = [0, 1, 2, 3, 4, 5, 6].reduce((s, i) => s + (days[seoulDay(i)] || 0), 0);
  const total = Object.values(days).reduce((s, v) => s + (+v || 0), 0);
  const dow = (new Date(Date.now() + 9 * 3600e3).getUTCDay() + 6) % 7; let wk = 0, lwk = 0; // 주간 리그: 이번 주(월~), 지난주
  for (let i = 0; i <= dow; i++) wk += +days[seoulDay(i)] || 0; for (let i = dow + 1; i <= dow + 7; i++) lwk += +days[seoulDay(i)] || 0;
  const gems = {}; let g = 0; for (const s of SUBJ) { gems[s] = (d[s] && d[s].gems) || 0; g += gems[s] }
  const rush = {}; for (const s of SUBJ) { rush[s] = (d[s] && d[s].best && d[s].best.rush) || 0 }
  const stars = {}; let bosses = 0; for (const s of SUBJ) { const ad = d[s] && d[s].adv; stars[s] = ad && ad.s ? Object.values(ad.s).reduce((x, y) => x + (+y || 0), 0) : 0; bosses += ad && ad.b ? Object.keys(ad.b).length : 0 }
  let st = 0; for (let i = days[seoulDay(0)] ? 0 : 1; days[seoulDay(i)]; i++) st++;
  const w = isObj(d.world) && d.mysubj && isObj(d.world[d.mysubj]) ? d.world[d.mysubj] : {}; // 블록 섬: 내 과목의 별과 정복한 지역
  const istar = isObj(w.st) ? Object.values(w.st).reduce((x, y) => x + (+y || 0), 0) : 0, zones = isObj(w.b) ? Object.keys(w.b).length : 0;
  const sjd = isObj(d[subjOf(d.mysubj)]) ? d[subjOf(d.mysubj)] : {}; const lvv = isObj(sjd.lv) ? Object.values(sjd.lv) : []; const msx = isObj(sjd.ms) ? sjd.ms : {}, mcx = isObj(sjd.mc) ? sjd.mc : {};
  const prog = { k1: lvv.filter(x => +x >= 1).length, k3: lvv.filter(x => +x >= 3).length, due: Object.keys(msx).filter(k => +msx[k] > (+mcx[k] || 0)).length };
  let mock = 0; { const sjm = subjOf(d.mysubj), hs = sjm && isObj(d[sjm]) && Array.isArray(d[sjm].hist) ? d[sjm].hist : [], mon = seoulDay(dow); for (const h of hs) if (h && String(h.d) >= mon && +h.m >= 100) mock = Math.max(mock, Math.min(100, Math.round(+h.s / +h.m * 100) || 0)) } // 이번 주(월~) 대회 모드 최고 기록, 10문제 넘게 푼 것만
  return { mock, prog, id: p.id, name: p.name, subj: subjOf(d.mysubj), look: isObj(d.look) ? d.look : null, today: days[seoulDay(0)] || 0, week, wk, lwk, total, gems: g, gemsBy: gems, rush, stars, bosses, streak: st, istar, zones, stair: +d.wstair || 0, tree: (isObj(d.wtree) && +d.wtree.lv) || 0, wlv: +d.wxp || 0, run: (isObj(d.runner) && +d.runner.best) || 0, rg: (() => { const b = isObj(d.garden) && isObj(d.garden.rg) && isObj(d.garden.rg.best) ? d.garden.rg.best : {}; let r = 0; for (const k in b) r += Math.max(0, Math.min(4, +b[k] || 0)); return Math.min(9999, r) })(), isle: isObj(d.garden) ? { lv: Math.min(999, +d.garden.lvl || 1), sc: +d.garden.score || 0, z: isObj(d.garden.zones) ? Object.keys(d.garden.zones).length : 0 } : null, runSt: (isObj(d.runner) && +d.runner.bestSt) || 0, runFar: (isObj(d.runner) && +d.runner.far) || 0, runCb: (isObj(d.runner) && +d.runner.cb) || 0, runW: (isObj(d.runner) && +d.runner.words) || 0, arena: (isObj(d.arena) && +d.arena.best) || 0, arenaW: (isObj(d.arena) && +d.arena.wins) || 0, badges: (d.badges || []).length,
    online: Date.now() - new Date(p.last_seen).getTime() < 3 * 60e3 && !GONE[p.id], gone: !!GONE[p.id], seen: p.last_seen, activity: p.activity || '' };
}

// 순위 점수만 지우기: 과목별 외운 정도(lv), 범위, 설정은 남기고 점수·기록·배지는 비움. epoch를 올려 예전 기기 기록이 다시 섞이지 않게 함
function wipeScores(d, full) {
  d = isObj(d) ? d : {}; const o = { epoch: (+d.epoch || 0) + 1 };
  if (isObj(d.set)) o.set = d.set; if (d.mysubj) o.mysubj = d.mysubj; if (!full) { if (isObj(d.look)) o.look = d.look; if (Array.isArray(d.own)) o.own = d.own } // 과목과 캐릭터 모습은 남김
  for (const s of SUBJ) if (isObj(d[s])) o[s] = { lv: full ? {} : (d[s].lv || {}), range: d[s].range || '전체', gems: 0, best: {}, hist: [] };
  return o;
}

/* ---------- http ---------- */
const hits = new Map();
function limitedN(key, n) { const now = Date.now(), h = (hits.get(key) || []).filter(t => now - t < 60e3); h.push(now); hits.set(key, h); return h.length > n }
function limited(ip) { const now = Date.now(), h = (hits.get(ip) || []).filter(t => now - t < 60e3); h.push(now); hits.set(ip, h); return h.length > 120 }
function send(res, code, obj) { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)) }
function body(req) { return new Promise((ok, bad) => { let b = ''; req.on('data', c => { b += c; if (b.length > 2e6) { bad(new Error('too big')); req.destroy() } }); req.on('end', () => { try { ok(b ? JSON.parse(b) : {}) } catch (e) { bad(e) } }) }) }
// 나갔어요 신호: 창을 닫거나 다른 앱으로 가면 폰이 알려 줌. 다시 화면을 보면 지워짐 (서버가 다시 켜지면 비워짐)
const GONE = {};
// 하루 놀이 시간 제한(분). all = 모두에게, ids = 아이마다 따로(0 = 제한 없음)
let TL = null;
async function tlAll() { if (!TL) { const v = await kvGet('tlim'); TL = isObj(v) ? v : {}; if (!isObj(TL.ids)) TL.ids = {}; if (!isObj(TL.ex)) TL.ex = {}; if (!isObj(TL.off)) TL.off = {}; if (!isObj(TL.per)) TL.per = {}; for (const k of Object.keys(TL.per)) if (!Array.isArray(TL.per[k])) delete TL.per[k]; TL.all = Math.max(0, Math.min(600, Math.floor(+TL.all) || 0)) } return TL }
function tlEx(t, id) { const e = t.ex[id]; return isObj(e) && e.d === seoulDay(0) ? Math.max(0, +e.m || 0) : 0 } // 오늘만 더 준 시간(분)
// 놀이 시간 막기·기간: off[id] = 오늘 하루 막은 날짜, per[id] = [{f 시작일, t 끝나는 날, m}] (m: 0 = 아예 못 함, -1 = 제한 없음, 그 밖 = 하루 몇 분)
// 우선순서: 오늘 막기 > 기간 > 아이마다 > 모두. 돌려주는 값: 0 = 못 하는 날, -1 = 제한 없음
const hasK = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
function tlBase(t, id, day) { if (hasK(t.off, id) && t.off[id] === day) return 0; const p = hasK(t.per, id) ? t.per[id].find(x => x.f <= day && day <= x.t) : null; if (p) return p.m; const b = hasK(t.ids, id) ? Math.max(0, +t.ids[id] || 0) : t.all; return b > 0 ? b : -1 }
function tlNext(t, id) { for (let i = 1; i <= 800; i++) { const d = seoulDay(-i); if (tlBase(t, id, d) !== 0) return d } return '' } // 다음에 놀 수 있는 날
function tlTidy(t) { const day = seoulDay(0); for (const k of Object.keys(t.ex)) if (!isObj(t.ex[k]) || t.ex[k].d !== day) delete t.ex[k]; for (const k of Object.keys(t.off)) if (t.off[k] !== day) delete t.off[k]; for (const k of Object.keys(t.per)) { t.per[k] = t.per[k].filter(x => x.t >= day); if (!t.per[k].length) delete t.per[k] } }
function dayOk(s) { if (!/^\d{4}-\d{2}-\d{2}$/.test(s)) return false; const d = new Date(s + 'T00:00:00Z'); return !isNaN(d) && d.toISOString().slice(0, 10) === s }
// 아이 폰에 알려 줄 것: lim = 오늘 할 수 있는 분(0 = 제한 없음), off = 오늘은 못 하는 날, next = 다음에 놀 수 있는 날
async function tlOf(id) { const t = await tlAll(), base = tlBase(t, id, seoulDay(0)); if (base < 0) return { lim: 0 }; const ex = tlEx(t, id), next = tlNext(t, id); if (base > 0) return { lim: base + ex, next }; return ex > 0 ? { lim: ex + Math.max(0, +t.ex[id].u || 0), next } : { lim: 0, off: 1, next } }
async function tlDrop(ids) { const t = await tlAll(); let ch = false; for (const id of ids) { if (Object.prototype.hasOwnProperty.call(t.ids, id)) { delete t.ids[id]; ch = true } for (const o of [t.ex, t.off, t.per]) if (hasK(o, id)) { delete o[id]; ch = true } } if (ch) await kvPut('tlim', t) }
// 누적 접속 시간: 폰이 "화면을 실제로 보고 있던 초"만 보내 줌. 서버는 실제로 흐른 시간보다 많이는 안 받아 줌
let PT = null, ptT = null;
async function ptAll() { if (!PT) PT = (await kvGet('ptime')) || {}; return PT }
function ptSave() { clearTimeout(ptT); ptT = setTimeout(() => { if (PT) kvPut('ptime', PT).catch(() => {}) }, 15000) }
async function ptAdd(id, sec) { const m = await ptAll(), now = Date.now(), e = m[id] || (m[id] = { t: 0, d: {}, l: 0 }); const room = e.l ? Math.max(0, (now - e.l) / 1000 + 5) : 150; const add = Math.max(0, Math.min(Math.floor(+sec) || 0, 150, Math.floor(room))); if (!add) return 0; e.t += add; const day = seoulDay(0); e.d[day] = (e.d[day] || 0) + add; e.l = now; const ks = Object.keys(e.d).sort(); while (ks.length > 14) delete e.d[ks.shift()]; ptSave(); return add }
async function ptDrop(ids) { const m = await ptAll(); let ch = false; for (const id of ids) if (m[id]) { delete m[id]; ch = true } if (ch) await kvPut('ptime', m) }
// 가입 신청: 아이가 실명으로 신청하면 관리자가 승인해야 들어올 수 있음. OPEN_JOIN=1 은 시험용(예전 방식)
const OPEN_JOIN = process.env.OPEN_JOIN === '1';
let reqLock = Promise.resolve();
function reqsEdit(fn) { const run = reqLock.then(async () => { const m = (await kvGet('reqs')) || {}; const now = Date.now(); for (const k of Object.keys(m)) if (m[k].no && now - m[k].t > 7 * 864e5) delete m[k]; const out = await fn(m); await kvPut('reqs', m); return out }); reqLock = run.catch(() => {}); return run }
// 승인 취소: 기록은 그대로 두고 들어오지만 못 하게 함(다시 승인하면 그대로 이어짐)
/* ---------- 프로필 사진: 폰에서 작게 줄인 JPEG(약 20KB)만 받음. 승인 없이 바로 보이고, 관리자가 내리면 그 아이는 다시 못 올림 ---------- */
let PHIDX = null; async function phIdx() { if (!PHIDX) { const v = await kvGet('phidx'); PHIDX = isObj(v) ? v : {}; if (!isObj(PHIDX.t)) PHIDX.t = {}; if (!isObj(PHIDX.b)) PHIDX.b = {} } return PHIDX }
const PHC = new Map();
async function photoGet(res, idq) { const id = String(idq || '').slice(0, 80), ix = await phIdx(), t = ix.t[id]; const no = () => { res.writeHead(404, { 'Cache-Control': 'no-store' }); res.end() }; if (!t) return no();
  let c = PHC.get(id); if (!c || c.t !== t) { const v = await kvGet('ph|' + id); if (!v || typeof v.d !== 'string') return no(); c = { t, buf: Buffer.from(v.d, 'base64') }; PHC.set(id, c); if (PHC.size > 400) PHC.delete(PHC.keys().next().value) }
  res.writeHead(200, { 'Content-Type': 'image/jpeg', 'Content-Length': c.buf.length, 'Cache-Control': 'public, max-age=31536000, immutable', 'X-Content-Type-Options': 'nosniff' }); res.end(c.buf) }
async function photoPut(res, a, q) { if (a.fresh) return send(res, 403, { error: 'auth' }); const ix = await phIdx();
  if (q.del) { if (ix.t[a.id]) { delete ix.t[a.id]; PHC.delete(a.id); await kvPut('ph|' + a.id, null); await kvPut('phidx', ix); BOARDC.t = 0 } return send(res, 200, { ok: true, t: 0 }) }
  if (ix.b[a.id]) return send(res, 403, { error: 'photo_blocked' });
  if (limitedN('PH|' + a.id, 6)) return send(res, 429, { error: 'slow_down' });
  const m = /^data:image\/jpeg;base64,([A-Za-z0-9+/]+=*)$/.exec(String(q.img || '')); if (!m || m[1].length > 44000) return send(res, 400, { error: 'bad_photo' });
  const buf = Buffer.from(m[1], 'base64'); if (buf.length < 200 || buf[0] !== 0xff || buf[1] !== 0xd8 || buf[2] !== 0xff) return send(res, 400, { error: 'bad_photo' });
  const t = Date.now(); await kvPut('ph|' + a.id, { d: m[1], t }); ix.t[a.id] = t; await kvPut('phidx', ix); PHC.delete(a.id); BOARDC.t = 0; console.log('프로필 사진 1건'); return send(res, 200, { ok: true, t }) }
async function photoDrop(ids, keepBlock) { const ix = await phIdx(); let ch = false; for (const id of ids) { if (ix.t[id]) { delete ix.t[id]; PHC.delete(id); await kvPut('ph|' + id, null); ch = true } if (!keepBlock && ix.b[id]) { delete ix.b[id]; ch = true } } if (ch) { await kvPut('phidx', ix); BOARDC.t = 0 } }
const BOARDC = { t: 0, v: null }; // 순위표는 15초 동안 같은 답을 돌려줌(100명 기준)
async function boardNow() { const now = Date.now(); if (BOARDC.v && now - BOARDC.t < 15000) return BOARDC.v; const B = await blk(), ix = await phIdx(); const list = (await allP()).filter(p => !B[p.id]).map(p => Object.assign(summary(p), { ph: ix.t[p.id] || 0 })); BOARDC.v = { day: seoulDay(0), players: list, isles: (await kvGet('isles')) || {} }; BOARDC.t = now; return BOARDC.v }
let BLK = null; async function blk() { if (!BLK) BLK = (await kvGet('blocked')) || {}; return BLK }
const applyHits = new Map();
async function applyReq(res, q, ip) {
  const name = cleanName(q.name), pin = String(q.pin || '');
  if (!name || [...name].length < 2) return send(res, 400, { error: 'name' });
  if (REQUIRE_PIN && !/^\d{4}$/.test(pin)) return send(res, 400, { error: 'pin_format' });
  const id = idOf(name);
  if ((await blk())[id]) return send(res, 404, { error: 'blocked' });
  if ((await getP(id)) || (await rosterGet(id))) return send(res, 409, { error: 'exists' });
  const now = Date.now(), h = (applyHits.get(ip) || []).filter(t => now - t < 3600e3); if (h.length >= 40) return send(res, 429, { error: 'slow_down' }); h.push(now); applyHits.set(ip, h);
  const out = await reqsEdit(m => { const old = m[id]; if (old && !old.no) return { ok: true, pending: true, again: true }; if (Object.values(m).filter(x => !x.no).length >= 300) return { full: true }; m[id] = { id, name, pin: REQUIRE_PIN ? hash(id, pin) : '', t: now }; return { ok: true, pending: true } });
  if (out.full) return send(res, 429, { error: 'full' });
  console.log('가입 신청 1건'); return send(res, 200, out);
}
async function auth(q) {
  const name = cleanName(q.name), pin = String(q.pin || '');
  if (!name) return { err: 'name' };
  if (REQUIRE_PIN && !/^\d{4}$/.test(pin)) return { err: 'pin_format' };
  const id = idOf(name);
  if (OPEN_JOIN) { if (await rosterCount() > 0 && !(await rosterGet(id))) return { err: 'not_listed' } } // 시험용: 예전 방식(명단에 있는 이름만)
  if (!OPEN_JOIN && (await blk())[id]) return { err: 'blocked' };
  const p = await getP(id);
  if (!OPEN_JOIN && !p && !(await rosterGet(id))) { const rq = ((await kvGet('reqs')) || {})[id]; return { err: rq ? (rq.no ? 'rejected' : 'pending') : 'not_listed' } } // 승인된 이름만: 이미 있는 이름, 미리 넣어 둔 이름, 선생님이 승인한 신청
  if (!p) return { id, name, fresh: true, pinHash: REQUIRE_PIN ? hash(id, pin) : '' };
  if (REQUIRE_PIN && p.pin && p.pin !== hash(id, pin)) return { err: 'wrong_pin' };
  return { id, name: p.name, p };
}
// 새 버전 알림: 올린 파일이 바뀌거나 관리자가 '모두 지금 새로 고침'을 누르면 값이 바뀜
let VERF = '', VERN = null, VERT = 0;
function verFiles() { try { const h = crypto.createHash('md5'); for (const f of ['index.html', 'garden.html', 'dungeon.html', 'runner.html', 'sw.js']) { try { const st = fs.statSync(path.join(PUB, f)); h.update(f + st.size); h.update(fs.readFileSync(path.join(PUB, f))) } catch (e) {} } return h.digest('hex').slice(0, 10) } catch (e) { return 'x' } }
async function verNow() { if (!VERF) VERF = verFiles(); const now = Date.now(); if (VERN === null || now - VERT > 30e3) { VERT = now; try { VERN = Number(await kvGet('vern')) || 0 } catch (e) { if (VERN === null) VERN = 0 } } return VERF + '-' + VERN }
// 폰에서 난 오류를 모아 두기 (최근 200개, 아이 이름은 받지 않음)
let ERRS = null, errT = null;
async function errLoad() { if (ERRS === null) { try { const v = await kvGet('errs'); ERRS = Array.isArray(v) ? v : [] } catch (e) { ERRS = [] } } return ERRS }
async function errAdd(q, ip) { const L = await errLoad(); const m = String(q.m || '').slice(0, 300); if (!m) return; const u = String(q.u || '').slice(0, 60), ua = String(q.ua || '').slice(0, 140), at = String(q.at || '').slice(0, 120);
  const old = L.find(x => x.m === m && x.u === u); if (old) { old.n = (old.n || 1) + 1; old.t = Date.now(); old.ua = ua } else { L.push({ t: Date.now(), m, u, at, ua, n: 1 }); if (L.length > 200) L.splice(0, L.length - 200) }
  clearTimeout(errT); errT = setTimeout(() => { kvPut('errs', L).catch(() => {}) }, 5000) }
// 날마다 한 번 모든 기록을 보관 (7일치)
let bakBusy = false;
// 섬 보관 (12/19): 섬이 바뀔 때 3시간마다 예전 섬을 아이마다 8개까지 남김. 관리자 화면의 '섬 되돌리기'에서 고름.
const GH_T = new Map();
async function gardenHist(id, g, force) { try { const now = Date.now(); if (!GH_T.has(id)) { const m = memKV.ght; if (isObj(m) && +m[id]) GH_T.set(id, +m[id]) } if (!force && now - (GH_T.get(id) || 0) < 3 * 3600e3) return; let L = await kvGet('gh|' + id); L = Array.isArray(L) ? L : []; if (!force && L.length && now - (+L[L.length - 1].t || 0) < 3 * 3600e3) { GH_T.set(id, +L[L.length - 1].t); return } L.push({ t: now, g }); while (L.length > 8) L.shift(); await kvPut('gh|' + id, L); GH_T.set(id, now); { const m = isObj(memKV.ght) ? memKV.ght : {}; m[id] = now; await kvPut('ght', m) } } /* ght: 마지막 섬 보관 시각(서버가 다시 켜져도 큰 보관 목록을 DB에서 다시 안 읽게) */ catch (e) { console.log('섬 보관 실패', e.message) } }
const gSum = g => isObj(g) ? { lv: +g.lvl || 0, house: +g.house || 0, zones: isObj(g.zones) ? Object.keys(g.zones).length : 0, verses: +g.verses || 0, ts: +g.ts || 0 } : null;
async function backupTick() { if (bakBusy || !ready) return; bakBusy = true; try { const day = seoulDay(0); if ((await kvGet('bakday')) !== day) { const rows = (await allP()).map(p => ({ id: p.id, name: p.name, data: p.data || {} })); if (rows.length) { await kvPut('bak|' + day, rows); await kvPut('bakday', day); { const bn = isObj(memKV.bakn) ? memKV.bakn : {}; bn[day] = rows.length; for (const d of Object.keys(bn)) if (d < seoulDay(8)) delete bn[d]; await kvPut('bakn', bn) } for (let i = 8; i < 12; i++) await kvDelPrefix('bak|' + seoulDay(i)); console.log('기록 보관: ' + day + ' ' + rows.length + '명') } } } catch (e) { console.log('기록 보관 실패', e.message) } bakBusy = false }
// 접속 막기(준비 중): 관리자가 켜면 아이들은 들어오지 못함. 기록은 건드리지 않음
let closedC = { t: 0, v: null };
async function closedNow(force) { if (force || Date.now() - closedC.t > 5000) { try { const v = await kvGet('closed'); closedC = { t: Date.now(), v: v && v.on ? v : null } } catch (e) { } } return closedC.v }
async function api(req, res, url) {
  lastReq = Date.now();
  if (req.method === 'GET' && url.pathname === '/api/ver') return send(res, 200, { v: ready ? await verNow() : '' });
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0];
  if (req.method === 'GET' && url.pathname === '/api/photo') return !ready ? send(res, 503, { error: 'closed' }) : photoGet(res, url.searchParams.get('id')); // 사진은 폰이 오래 기억해 두므로 횟수 제한에 넣지 않음
  if (req.method === 'GET' && limitedN(ip, 600)) return send(res, 429, { error: 'slow_down' }); // 한 와이파이에 100명이 있어도 넉넉하게
  if (req.method === 'GET' && url.pathname === '/api/config') { let cm = false; try { cm = !!(await kvGet('cmode')) } catch (e) { } const cl = ready ? await closedNow() : { msg: WAIT_MSG }; return send(res, 200, { requirePin: REQUIRE_PIN, storage: USE_DB ? 'db' : 'file', contest: cm, join: OPEN_JOIN ? 'open' : 'approve', closed: !!cl, closedMsg: cl ? String(cl.msg || '') : '' }) }
  if (!ready) return send(res, 503, { error: 'closed', msg: WAIT_MSG, wait: dbWait || 'start' }); /* DB를 아직 못 읽음: 접속 막기 화면처럼 기다리게 함 */
  if (req.method === 'GET' && url.pathname === '/api/wboss') return send(res, 200, await wbossInfo(''));
  if (req.method === 'GET' && url.pathname === '/api/world/info') return send(res, 200, await worldInfo(url.searchParams.get('subj')));
  if (req.method === 'GET' && url.pathname === '/api/board') return send(res, 200, await boardNow());
  if (req.method === 'GET' && url.pathname === '/api/isle') { if (limited(ip0(req))) return send(res, 429, { error: 'slow_down' }); return isleGet(res, url.searchParams.get('id')) }
  if (req.method !== 'POST') return send(res, 404, { error: 'not_found' });
  const q = await body(req);
  if (url.pathname === '/api/log') { if (limited('E|' + ip)) return send(res, 429, { error: 'slow_down' }); const h = hits.get('E|' + ip) || []; if (h.length <= 12) await errAdd(q, ip); return send(res, 200, { ok: true }) }
  if (url.pathname === '/api/isle/pos') { if (limitedN('L|' + ip + '|' + cleanName(q.name), 300)) return send(res, 429, { error: 'slow_down' }); return islePos(res, q) } // 실시간 위치는 따로 셈
  if (limited(ip + '|' + cleanName(q.name))) return send(res, 429, { error: 'slow_down' }); // 같은 와이파이의 여러 아이를 따로 셈
  if (url.pathname === '/api/world/pos') return worldPos(res, q);
  if (url.pathname.startsWith('/api/admin/')) { BOARDC.t = 0; try { return await admin(req, res, url, q, ip) } finally { schedFlush(3000) } } /* 관리자가 바꾼 것은 3초 안에 DB에 */
  { const cl = await closedNow(); if (cl) return send(res, 503, { error: 'closed', msg: String(cl.msg || '') }) }
  if (url.pathname === '/api/apply') schedFlush(30e3); if (url.pathname === '/api/apply') return OPEN_JOIN ? send(res, 404, { error: 'not_found' }) : applyReq(res, q, ip);
  const a = await auth(q);
  if (!OPEN_JOIN && ['blocked', 'not_listed', 'pending', 'rejected'].includes(a.err) && url.pathname === '/api/sync') return send(res, 410, { error: 'gone' }); // 관리자가 지운 이름, 또는 승인 안 된 이름이 연결 없이 들어와 놀던 폰: 첫 화면으로
  if (a.err) return send(res, a.err === 'wrong_pin' ? 403 : (a.err === 'not_listed' || a.err === 'pending' || a.err === 'rejected' || a.err === 'blocked') ? 404 : 400, { error: a.err });
  const ro = await rosterGet(a.id); const fixSubj = d => { if (ro && ro.subj && isObj(d)) d.mysubj = ro.subj; return d }; // 선생님이 정한 과목이 우선
  if (url.pathname === '/api/login') {
    if (!a.fresh && !a.p.pin && REQUIRE_PIN) { await setPin(a.id, hash(a.id, String(q.pin))); a.p.pin = hash(a.id, String(q.pin)) } // 관리자가 숫자를 초기화한 경우: 새로 넣은 숫자가 비밀번호가 됨
    if (a.fresh) { const p = { id: a.id, name: ro ? ro.name : a.name, pin: a.pinHash, data: fixSubj(isObj(q.data) ? q.data : {}), activity: '접속' }; await putP(p); return send(res, 200, { ok: true, name: p.name, data: p.data, created: true, subjLocked: !!(ro && ro.subj) }) }
    await touch(a.id, '접속'); const d0 = a.p.data || {}; if (ro && ro.subj && d0.mysubj !== ro.subj) { d0.mysubj = ro.subj; await setData(a.id, d0) } return send(res, 200, { ok: true, name: a.name, data: d0, subjLocked: !!(ro && ro.subj) });
  }
  if (url.pathname === '/api/sync') {
    if (a.fresh && q.joined) return send(res, 410, { error: 'gone' }); // 관리자가 지운 이름
    const base = a.fresh ? {} : (a.p.data || {});
    if (!a.fresh && (+base.epoch || 0) > (+(q.data && q.data.epoch) || 0)) { await touch(a.id, String(q.activity || '').slice(0, 40)); return send(res, 200, { ok: true, data: base, replace: true }) } // 관리자가 점수를 초기화한 뒤 예전 기기 기록은 받지 않음
    const qg = isObj(q.data) && isObj(q.data.garden) ? q.data.garden : null, bg = isObj(base.garden) ? base.garden : null;
    const data = fixSubj(isObj(q.data) ? merge(base, q.data) : base); if (base.mysubj && !(ro && ro.subj)) data.mysubj = base.mysubj; // 한 번 고른 과목은 아이가 못 바꿈
    let gconf = 0; if (qg && bg && data.garden === bg && (+qg.ts || 0) > (+bg.ts || 0)) { gconf = 1; console.log('섬 덮어쓰기 막음: ' + a.id + ' 폰 Lv' + (+qg.lvl || 0) + '/집' + (+qg.house || 0) + ' → 서버 Lv' + (+bg.lvl || 0) + '/집' + (+bg.house || 0)) }
    if (isObj(data.garden)) { data.garden.sb = +data.garden.ts || 0; if (bg && data.garden !== bg) await gardenHist(a.id, bg) }
    await putP({ id: a.id, name: a.name, pin: a.fresh ? a.pinHash : a.p.pin, data, activity: String(q.activity || '').slice(0, 40) });
    return send(res, 200, gconf ? { ok: true, data, gconf: 1 } : { ok: true, data });
  }
  if (url.pathname === '/api/photo') return photoPut(res, a, q);
  if (url.pathname === '/api/wboss/hit') return wbossHit(res, a, q);
  if (url.pathname === '/api/flag') return flagPut(res, a, q);
  if (url.pathname === '/api/isle/visit') return isleVisit(res, a, q);
  if (url.pathname === '/api/time') { if (a.fresh) return send(res, 200, { ok: true, add: 0, used: 0, lim: 0 }); const add = await ptAdd(a.id, q.sec); if (add > 0) delete GONE[a.id]; const used = (((await ptAll())[a.id] || {}).d || {})[seoulDay(0)] || 0; const px = await phIdx(); return send(res, 200, { ok: true, add, used, ...(await tlOf(a.id)), ph: px.t[a.id] || 0, phb: px.b[a.id] ? 1 : 0 }) }
  if (url.pathname === '/api/party') { if (a.fresh) return send(res, 403, { error: 'auth' }); return partyApi(res, a, q) }
  if (url.pathname === '/api/bye') { if (!a.fresh) { if (q.on) delete GONE[a.id]; else GONE[a.id] = Date.now() } return send(res, 200, { ok: true }) }
  if (url.pathname === '/api/ping') { if (!a.fresh) await touch(a.id, String(q.activity || '').slice(0, 40)); return send(res, 200, { ok: true }) }
  return send(res, 404, { error: 'not_found' });
}
/* ---------- 말씀 섬 놀러 가기: 섬 모습 보기, 응원 스티커(정해진 문구만), 물 주기 ---------- */
const ip0 = req => (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0];
async function isleGet(res, idq) {
  const id = idOf(cleanName(idq)); if (!id) return send(res, 400, { error: 'id' }); const p = await getP(id); if (!p) return send(res, 404, { error: 'none' });
  const d = p.data || {}, g = isObj(d.garden) ? d.garden : {};
  const pick = { nm: Array.isArray(g.nm) ? g.nm.slice(0, 2).map(x => Math.max(0, Math.min(40, Math.floor(+x) || 0))) : null, sv: typeof g.sv === 'string' ? g.sv.slice(0, 40) : '', placed: Array.isArray(g.placed) ? g.placed.slice(0, 400) : [], house: Math.max(0, Math.min(9, +g.house || 0)), hv: +g.hv || 0, room: isObj(g.room) ? { wall: +g.room.wall || 0, floor: +g.room.floor || 0, items: Array.isArray(g.room.items) ? g.room.items.slice(0, 60) : [] } : null, room2: isObj(g.room2) ? { wall: +g.room2.wall || 0, floor: +g.room2.floor || 0, items: Array.isArray(g.room2.items) ? g.room2.items.slice(0, 60) : [] } : null, zones: isObj(g.zones) ? g.zones : {}, mz: isObj(g.mz) ? g.mz : {}, relay: isObj(g.relay) && typeof g.relay.ref === 'string' ? { ref: g.relay.ref.slice(0, 40), d: String(g.relay.d || '').slice(0, 10) } : null, plots: isObj(g.plots) ? g.plots : {}, tree: isObj(g.tree) ? g.tree : { n: 3 }, lvl: +g.lvl || 1, score: +g.score || 0, theme: String(g.theme || '').replace(/[^a-z]/g, '').slice(0, 12) };
  const m = (await kvGet('isles')) || {}; const v = (await kvGet('isv|' + id)) || [];
  return send(res, 200, { ok: true, id, ph: (await phIdx()).t[id] || 0, name: p.name, subj: subjOf(d.mysubj), look: isObj(d.look) ? d.look : null, g: pick, likes: (m[id] || {}).l || 0, visits: Array.isArray(v) ? v : [] });
}
async function isleVisit(res, a, q) {
  if (a.fresh) return send(res, 400, { error: 'fresh' }); const to = idOf(cleanName(q.to)); if (!to || to === a.id) return send(res, 400, { error: 'self' });
  if (!(await getP(to))) return send(res, 404, { error: 'none' });
  const st = q.st === undefined || q.st === null ? -1 : Math.max(-1, Math.min(7, Math.floor(+q.st) || 0)); const day = seoulDay(0); const d0 = a.p.data || {};
  const k = 'isv|' + to; let L = await kvGet(k); if (!Array.isArray(L)) L = [];
  let e = L.find(x => x.id === a.id && x.d === day), isNew = false; if (!e) { e = { id: a.id, n: a.name, s: subjOf(d0.mysubj), d: day, t: Date.now(), st: -1, w: 0 }; L.unshift(e); isNew = true }
  let liked = false; if (st >= 0 && e.st < 0) { e.st = st; liked = true } if (q.water && !e.w) e.w = 1; if (q.rl && !e.rl) e.rl = 1; e.t = Date.now();
  L = L.filter(x => x === e || x.id !== a.id || x.d !== day).slice(0, 40); await kvPut(k, L);
  if (liked || isNew) { const m = (await kvGet('isles')) || {}; const o = m[to] || { l: 0, v: 0 }; if (liked) o.l++; if (isNew) o.v++; m[to] = o; await kvPut('isles', m) }
  return send(res, 200, { ok: true, liked });
}
/* ---------- 블록 섬: 같은 시간에 들어온 친구 위치 ---------- */
const WORLD = new Map(), pinOk = new Map();
/* ---------- 던전 파티: 같은 시간에 접속한 아이들이 같은 던전에 (기억만 하고 저장하지 않음). 위치는 /api/isle/pos 의 room 으로 주고받음 ---------- */
const PARTY = new Map();
function partyApi(res, a, q) {
  const now = Date.now(), op = String(q.op || '');
  for (const [k, p] of PARTY) { for (const id of Object.keys(p.mem)) if (now - p.mem[id].t > 12000) { p.gone += p.mem[id].hits || 0; delete p.mem[id] } if (!Object.keys(p.mem).length || now - p.t0 > 2 * 3600e3) PARTY.delete(k) }
  const view = p => ({ host: p.host, hostName: p.hostName, realm: p.realm, seed: p.seed, n: Object.keys(p.mem).length, names: Object.values(p.mem).map(m => m.name), solved: p.solved, hits: Object.values(p.mem).reduce((s, m) => s + (m.hits || 0), 0) + p.gone, done: p.done });
  if (op === 'list') return send(res, 200, { ok: true, list: [...PARTY.values()].filter(p => !p.done && Object.keys(p.mem).length < 4 && !p.mem[a.id]).map(view).slice(0, 20) });
  if (op === 'open') { if (PARTY.size > 200) return send(res, 429, { error: 'busy' }); const realm = Math.max(1, Math.min(6, Math.floor(+q.realm) || 1)); const p = { host: a.id, hostName: a.name, realm, seed: Math.floor(Math.random() * 2e9) + 1, t0: now, solved: {}, mem: {}, gone: 0, done: false }; p.mem[a.id] = { name: a.name, t: now, hits: 0 }; PARTY.set(a.id, p); return send(res, 200, { ok: true, party: view(p) }) }
  const p = PARTY.get(String(q.host || '')); if (!p) return send(res, 404, { error: 'no_party' });
  if (op === 'join') { if (!p.mem[a.id] && Object.keys(p.mem).length >= 4) return send(res, 409, { error: 'full' }); if (!p.mem[a.id]) p.mem[a.id] = { name: a.name, t: now, hits: 0 }; p.mem[a.id].t = now; return send(res, 200, { ok: true, party: view(p) }) }
  if (op === 'beat') { if (!p.mem[a.id] && Object.keys(p.mem).length >= 4) return send(res, 409, { error: 'full' }); const m = p.mem[a.id] || (p.mem[a.id] = { name: a.name, t: now, hits: 0 }); m.t = now; m.hits = Math.max(m.hits, Math.min(40, Math.floor(+q.hits) || 0)); if (Array.isArray(q.solved)) for (const i of q.solved.slice(0, 16)) { const k = Math.floor(+i); if (k >= 1 && k < 16 && !p.solved[k]) p.solved[k] = a.name } if (q.done) p.done = true; return send(res, 200, { ok: true, party: view(p) }) }
  if (op === 'leave') { if (p.mem[a.id]) { p.gone += p.mem[a.id].hits || 0; delete p.mem[a.id] } return send(res, 200, { ok: true }) }
  return send(res, 400, { error: 'op' });
}
/* ---------- 말씀 섬: 같은 섬에 지금 함께 있는 아이들 (기억만 하고 저장하지 않음) ---------- */
const ISLE = new Map();
async function islePos(res, q) {
  const name = cleanName(q.name), id = idOf(name), pin = String(q.pin || ''); if (!name) return send(res, 400, { error: 'name' });
  const ck = id + ':' + pin; if (!pinOk.has(ck) || Date.now() - pinOk.get(ck) > 10 * 60e3) { const p = await getP(id); if (!p || (REQUIRE_PIN && p.pin && p.pin !== hash(id, pin))) return send(res, 403, { error: 'auth' }); pinOk.set(ck, Date.now()) }
  const num = v => { v = +v; return Number.isFinite(v) ? Math.round(Math.max(-999, Math.min(999, v)) * 100) / 100 : 0 }, now = Date.now();
  if (!OPEN_JOIN && (await blk())[id]) return send(res, 403, { error: 'auth' });
  const room = idOf(cleanName(q.room)) || id; const st = Math.max(-1, Math.min(7, Math.floor(+q.st)));
  // 모습(look)은 바뀔 때만 받음. 안 보내면 전에 받은 것을 그대로 씀
  const prev = ISLE.get(id); let look = prev ? prev.look : {}, lv = prev ? prev.lv : '', need = 0;
  if (isObj(q.look)) { look = q.look; let js = ''; try { js = JSON.stringify(look) } catch (e) { } if (!js || js.length > 900) { look = {}; js = '{}' } lv = crypto.createHash('md5').update(js).digest('hex').slice(0, 8) } else if (!prev) need = 1;
  const mx = num(q.x), mz = num(q.z);
  ISLE.set(id, { id, name, subj: subjOf(q.subj), room, x: mx, z: mz, f: num(q.f), m: q.m ? 1 : 0, st: Number.isFinite(st) ? st : -1, look, lv, t: now });
  const others = []; for (const [k, o] of ISLE) { if (now - o.t > 8000) { ISLE.delete(k); continue } if (k !== id && o.room === room) others.push(o) }
  // 많이 모이면 나와 가까운 8명만 보냄. 새 방식(v 2)은 모습을 달라고 한 아이 것만 붙여 보냄
  others.sort((a, b) => Math.hypot(a.x - mx, a.z - mz) - Math.hypot(b.x - mx, b.z - mz)); const v2 = q.v === 2, want = new Set(Array.isArray(q.want) ? q.want.slice(0, 8).map(String) : []);
  return send(res, 200, { ok: true, now, need, others: others.slice(0, 8).map(o => { const r = { id: o.id, name: o.name, x: o.x, z: o.z, f: o.f, m: o.m, st: o.st, t: o.t, lv: o.lv }; if (!v2 || want.has(o.id)) r.look = o.look; return r }) });
}
async function worldPos(res, q) {
  const name = cleanName(q.name), id = idOf(name), pin = String(q.pin || ''); if (!name) return send(res, 400, { error: 'name' });
  const ck = id + ':' + pin; if (!pinOk.has(ck) || Date.now() - pinOk.get(ck) > 10 * 60e3) { const p = await getP(id); if (!p || (REQUIRE_PIN && p.pin && p.pin !== hash(id, pin))) return send(res, 403, { error: 'auth' }); pinOk.set(ck, Date.now()) }
  const num = v => Math.round((+v || 0) * 100) / 100, subj = subjOf(q.subj);
  WORLD.set(id, { id, name, subj, x: num(q.x), y: num(q.y), z: num(q.z), r: num(q.r), m: q.m ? 1 : 0, lv: Math.min(999, +q.lv || 1), look: isObj(q.look) ? q.look : {}, t: Date.now() });
  const now = Date.now(), others = []; for (const [k, o] of WORLD) { if (now - o.t > 8000) { WORLD.delete(k); continue } if (k !== id) others.push(o) }
  if (Math.random() < .05) touch(id, '블록 아일랜드').catch(() => {});
  return send(res, 200, { ok: true, others });
}

/* ---------- 블록 섬: 주간 월드 보스(모두 함께 체력을 깎음), 첫 정복 깃발 ---------- */
const WB_NAMES = ['거인 골리앗', '어둠의 바벨탑', '폭풍 바다 괴물', '거짓의 큰 뱀', '교만한 우상 거인', '불평 메뚜기 떼'];
function weekKey() { const d = new Date(Date.now() + 9 * 3600e3); const day = (d.getUTCDay() + 6) % 7; d.setUTCDate(d.getUTCDate() - day); return d.toISOString().slice(0, 10) } // 이번 주 월요일(한국 시간)
async function wbossState() {
  const wk = weekKey(), k = 'wb|' + wk; let b = await kvGet(k);
  if (!b) { const n = Math.max(1, await rosterCount()); const idx = Math.floor(new Date(wk).getTime() / (7 * 864e5)) % WB_NAMES.length; b = { wk, name: WB_NAMES[idx], idx, max: Math.max(20000, n * 3000), dmg: 0, by: {} }; await kvPut(k, b) }
  return { k, b };
}
async function wbossInfo(name) {
  const { b } = await wbossState(); const id = name ? idOf(cleanName(name)) : '';
  const top = Object.values(b.by).sort((x, y) => y.d - x.d).slice(0, 10).map(e => ({ name: e.name, subj: e.subj, d: e.d }));
  const nextMon = new Date(new Date(b.wk).getTime() + 7 * 864e5).toISOString().slice(0, 10);
  return { ok: true, wk: b.wk, name: b.name, idx: b.idx, max: b.max, hp: Math.max(0, b.max - b.dmg), top, mine: (b.by[id] && b.by[id].d) || 0, fighters: Object.keys(b.by).length, next: nextMon };
}
const wbLast = new Map(); let wbLock = Promise.resolve();
async function wbossHit(res, a, q) {
  if (a.fresh) return send(res, 403, { error: 'auth' });
  const d = Math.max(0, Math.min(300, Math.round(+q.dmg || 0))); if (!d) return send(res, 200, await wbossInfo(a.name)); // 0이면 내 기록만 확인
  const now = Date.now(); if (now - (wbLast.get(a.id) || 0) < 1500) return send(res, 429, { error: 'slow_down' }); wbLast.set(a.id, now);
  const run = wbLock.then(async () => { const { k, b } = await wbossState(); if (b.dmg < b.max && d > 0) { b.dmg = Math.min(b.max, b.dmg + d); const e = b.by[a.id] || { name: a.name, subj: subjOf((a.p.data || {}).mysubj), d: 0 }; e.d += d; e.name = a.name; b.by[a.id] = e; await kvPut(k, b) } return wbossInfo(a.name) });
  wbLock = run.catch(() => {}); return send(res, 200, await run);
}
async function worldInfo(subj) {
  subj = subjOf(subj); const flags = {};
  if (subj) for (let z = 0; z < 12; z++) { const f = await kvGet('flag|' + subj + '|' + z); if (f) flags[z] = f }
  return { ok: true, flags };
}
async function flagPut(res, a, q) {
  if (a.fresh) return send(res, 403, { error: 'auth' });
  const d = a.p.data || {}, subj = subjOf(d.mysubj), z = Math.floor(+q.z); if (!subj || !(z >= 0 && z < 12)) return send(res, 400, { error: 'bad' });
  const w = isObj(d.world) && isObj(d.world[subj]) ? d.world[subj] : {}; if (!(isObj(w.b) && w.b[z])) return send(res, 400, { error: 'not_yet' }); // 보스를 이긴 기록이 서버에 있어야 함
  const k = 'flag|' + subj + '|' + z; const f = await kvGet(k); if (f) return send(res, 200, { ok: true, first: f.id === a.id, flag: f });
  const nf = { id: a.id, name: a.name, at: seoulDay(0) }; await kvPut(k, nf); return send(res, 200, { ok: true, first: true, flag: nf });
}

/* ---------- 관리자 ---------- */
const fails = new Map();
async function admin(req, res, url, q, ip) {
  if (!ADMIN_PW) return send(res, 403, { error: 'admin_off' });
  const now = Date.now(), f = (fails.get(ip) || []).filter(t => now - t < 10 * 60e3);
  if (f.length >= 8) return send(res, 429, { error: 'too_many' });
  const pw = Buffer.from(String(q.pw || '')), ok = Buffer.from(ADMIN_PW);
  if (pw.length !== ok.length || !crypto.timingSafeEqual(pw, ok)) { f.push(now); fails.set(ip, f); return send(res, 401, { error: 'bad_pw' }) }
  fails.delete(ip);
  const ids = Array.isArray(q.ids) ? q.ids.map(String).slice(0, 500) : [];
  if (url.pathname === '/api/admin/list') {
    const B = await blk(), TM = await ptAll(), TLM = await tlAll(), PX = await phIdx(), today = seoulDay(0); const list = (await allP()).map(p => Object.assign(summary(p), { ph: PX.t[p.id] || 0, phb: !!PX.b[p.id], created: p.created_at || null, nopin: !p.pin, blocked: !!B[p.id], pt: (TM[p.id] || {}).t || 0, ptd: ((TM[p.id] || {}).d || {})[today] || 0, pth: (TM[p.id] || {}).d || {}, tl: Object.prototype.hasOwnProperty.call(TLM.ids, p.id) ? +TLM.ids[p.id] || 0 : null, tlx: tlEx(TLM, p.id), tlb: tlBase(TLM, p.id, today), tlo: TLM.off[p.id] === today, tlp: (hasK(TLM.per, p.id) ? TLM.per[p.id] : []).filter(x => x.t >= today) }));
    return send(res, 200, { ok: true, day: seoulDay(0), players: list, tlAll: TLM.all });
  }
  if (url.pathname === '/api/admin/block') { const B = Object.assign({}, await blk()); let n = 0; for (const id of ids) { if (q.on === true) { const p = await getP(id); if (p && !B[id]) { B[id] = { name: p.name, t: Date.now() }; n++ } } else if (B[id]) { delete B[id]; n++ } } await kvPut('blocked', B); BLK = B; console.log('관리자: 승인 ' + (q.on === true ? '취소 ' : '되살림 ') + n + '건'); return send(res, 200, { ok: true, changed: n }) }
  if (url.pathname === '/api/admin/reqs') { const m = (await kvGet('reqs')) || {}; return send(res, 200, { ok: true, open: OPEN_JOIN, reqs: Object.values(m).filter(x => !x.no).sort((x, y) => x.t - y.t).map(x => ({ id: x.id, name: x.name, t: x.t })) }) }
  if (url.pathname === '/api/admin/reqs/ok') { let n = 0; const picked = await reqsEdit(m => { const L = []; for (const id of ids) if (m[id] && !m[id].no) { L.push(m[id]); delete m[id] } return L }); for (const r of picked) { if (!(await getP(r.id))) { await putP({ id: r.id, name: r.name, pin: r.pin, data: { epoch: Date.now() }, activity: '승인됨' }) /* 새로 승인한 이름은 빈 기록으로 시작: 폰에 남은 예전 기록을 받지 않음 */; n++ } } console.log('관리자: 가입 신청 ' + n + '건 승인'); return send(res, 200, { ok: true, approved: n }) }
  if (url.pathname === '/api/admin/reqs/no') { const n = await reqsEdit(m => { let k = 0; for (const id of ids) if (m[id] && !m[id].no) { m[id] = { id, name: m[id].name, no: 1, t: Date.now() }; k++ } return k }); console.log('관리자: 가입 신청 ' + n + '건 거절'); return send(res, 200, { ok: true, rejected: n }) }
  if (url.pathname === '/api/admin/photo') { const id = String(q.id || ''), ix = await phIdx(); if (q.op === 'down') { await photoDrop([id], true); ix.b[id] = 1; await kvPut('phidx', ix); console.log('관리자: 사진 내림') } else if (q.op === 'allow') { if (ix.b[id]) { delete ix.b[id]; await kvPut('phidx', ix) } } else return send(res, 400, { error: 'op' }); return send(res, 200, { ok: true }) }
  if (url.pathname === '/api/admin/weak') { // 구절별로: 지금 틀린 채 남아 있는 아이 수, 외우기 시작한 아이 수
    const B = await blk(), out = {}; for (const p of await allP()) { if (B[p.id]) continue; const d = p.data || {}, sj = subjOf(d.mysubj); if (!sj) continue; const sd = isObj(d[sj]) ? d[sj] : {}, ms = isObj(sd.ms) ? sd.ms : {}, mc = isObj(sd.mc) ? sd.mc : {}, lv = isObj(sd.lv) ? sd.lv : {};
      const o = out[sj] || (out[sj] = { n: 0, miss: {}, k1: {}, who: {} }); o.n++; for (const k of Object.keys(ms)) if (+ms[k] > (+mc[k] || 0)) { o.miss[k] = (o.miss[k] || 0) + 1; (o.who[k] || (o.who[k] = [])).push(p.name) } for (const k of Object.keys(lv)) if (+lv[k] >= 1) o.k1[k] = (o.k1[k] || 0) + 1 }
    return send(res, 200, { ok: true, subj: out }) }
  if (url.pathname === '/api/admin/roster') return send(res, 200, { ok: true, roster: await rosterAll() });
  if (url.pathname === '/api/admin/roster/add') {
    const lines = String(q.text || '').split(/\n|,/).map(l => l.trim()).filter(Boolean).slice(0, 300); const added = [], bad = [];
    for (const l of lines) { const parts = l.split(/\s+/); let subj = '', nameParts = parts; for (let k = 1; k < parts.length; k++) { const sj = subjOf(parts.slice(k).join('')); if (sj) { subj = sj; nameParts = parts.slice(0, k); break } }
      const nm = cleanName(nameParts.join(' ')); if (!nm || nm.length < 2) { bad.push(l); continue } await rosterPut({ id: idOf(nm), name: nm, subj }); added.push({ name: nm, subj }) }
    return send(res, 200, { ok: true, added, bad });
  }
  if (url.pathname === '/api/admin/roster/del') { await rosterDel(ids); return send(res, 200, { ok: true }) }
  if (url.pathname === '/api/admin/tlim') { const t = await tlAll(); const mm = v => Math.max(0, Math.min(600, Math.floor(+v) || 0)); tlTidy(t);
    if (q.all !== undefined) t.all = mm(q.all);
    if (q.id !== undefined && q.add !== undefined) { const id = String(q.id), day = seoulDay(0); const m = Math.max(0, Math.min(600, tlEx(t, id) + (Math.floor(+q.add) || 0))); if (m > 0 && +q.add !== 0) { const e = { d: day, m }; if (tlBase(t, id, day) === 0) e.u = t.ex[id] && t.ex[id].u !== undefined ? t.ex[id].u : Math.ceil(((((await ptAll())[id] || {}).d || {})[day] || 0) / 60); t.ex[id] = e } else delete t.ex[id] } // 못 하는 날에 더 주면 이미 한 시간(u) 위에 얹어 줌
    else if (q.id !== undefined && q.off !== undefined) { const id = String(q.id); if (q.off) { if (!(await getP(id))) return send(res, 404, { error: 'none' }); t.off[id] = seoulDay(0); delete t.ex[id] } else delete t.off[id] }
    else if (q.id !== undefined && q.perdel !== undefined) { const id = String(q.id), k = String(q.perdel); if (hasK(t.per, id)) { t.per[id] = t.per[id].filter(x => x.f + x.t !== k); if (!t.per[id].length) delete t.per[id] } }
    else if (q.id !== undefined && isObj(q.per)) { const id = String(q.id), day = seoulDay(0), f = String(q.per.f || ''), to = String(q.per.t || ''), m = +q.per.m === -1 ? -1 : mm(q.per.m); if (!(await getP(id))) return send(res, 404, { error: 'none' });
      if (!dayOk(f) || !dayOk(to)) return send(res, 400, { error: 'day' }); if (to < f) return send(res, 400, { error: 'order' }); if (to < day) return send(res, 400, { error: 'past' }); if (to > seoulDay(-400)) return send(res, 400, { error: 'far' });
      const l = hasK(t.per, id) ? t.per[id] : []; const hit = l.find(x => x.f <= to && f <= x.t); if (hit) return send(res, 409, { error: 'overlap', f: hit.f, t: hit.t }); if (l.length >= 10) return send(res, 400, { error: 'many' });
      t.per[id] = l.concat([{ f, t: to, m }]).sort((x, y) => x.f < y.f ? -1 : 1); if (m === 0 && f <= day) delete t.ex[id] }
    else if (q.id !== undefined) { const id = String(q.id); if (q.min === null || q.min === '' || q.min === undefined) delete t.ids[id]; else t.ids[id] = mm(q.min) }
    await kvPut('tlim', t); console.log('관리자: 하루 놀이 시간 제한 바꿈'); return send(res, 200, { ok: true, all: t.all }) }
  if (url.pathname === '/api/admin/setsubj') { const id = String(q.id || ''); const p = await getP(id); if (!p) return send(res, 404, { error: 'none' }); const sj = subjOf(q.subj); const d = p.data || {}; if (sj) d.mysubj = sj; else delete d.mysubj; await setData(id, d); const e = await rosterGet(id); if (e) { e.subj = sj; await rosterPut(e) } return send(res, 200, { ok: true, subj: sj }) }
  if (url.pathname === '/api/admin/roster/subj') { const e = await rosterGet(String(q.id || '')); if (!e) return send(res, 404, { error: 'none' }); e.subj = subjOf(q.subj); await rosterPut(e); const p = await getP(e.id); if (p) { const d = p.data || {}; if (e.subj) d.mysubj = e.subj; else delete d.mysubj; await setData(e.id, d) } return send(res, 200, { ok: true }) }
  if (url.pathname === '/api/admin/delete') { if (!ids.length) return send(res, 400, { error: 'ids' }); const n = await delP(ids); await ptDrop(ids); await tlDrop(ids); await photoDrop(ids); for (const id of ids) delete GONE[id]; { const B = Object.assign({}, await blk()); let ch = false; for (const id of ids) if (B[id]) { delete B[id]; ch = true } if (ch) { await kvPut('blocked', B); BLK = B } } console.log('관리자: 이름 ' + n + '개 삭제'); return send(res, 200, { ok: true, deleted: n }) }
  if (url.pathname === '/api/admin/errors') return send(res, 200, { ok: true, errors: (await errLoad()).slice().sort((x, y) => y.t - x.t) });
  if (url.pathname === '/api/admin/errors/clear') { ERRS = []; await kvPut('errs', []); return send(res, 200, { ok: true }) }
  if (url.pathname === '/api/admin/backup') { const rows = (await allP()).map(p => ({ id: p.id, name: p.name, data: p.data || {}, seen: p.last_seen })); return send(res, 200, { ok: true, day: seoulDay(0), players: rows, roster: await rosterAll() }) }
  if (url.pathname === '/api/admin/backups') { const days = []; for (let i = 0; i < 8; i++) { const d = seoulDay(i); const bn = isObj(memKV.bakn) ? memKV.bakn : {}; if (+bn[d]) { days.push({ day: d, n: +bn[d] }); continue } const v = await kvGet('bak|' + d); if (Array.isArray(v)) days.push({ day: d, n: v.length }) } /* bakn: 날마다 몇 명인지(큰 보관을 다 안 읽게) */ return send(res, 200, { ok: true, days }) }
  if (url.pathname === '/api/admin/restore') { const v = await kvGet('bak|' + String(q.day || '')); if (!Array.isArray(v)) return send(res, 404, { error: 'no_backup' }); if (!ids.length) return send(res, 400, { error: 'ids' }); let n = 0;
    for (const id of ids) { const b = v.find(x => x.id === id); const p = await getP(id); if (!b || !p) continue; const d = isObj(b.data) ? b.data : {}; d.epoch = Math.max(+d.epoch || 0, +(p.data && p.data.epoch) || 0) + 1; await setData(id, d); n++ }
    console.log('관리자: 기록 되돌리기 ' + q.day + ' ' + n + '명'); return send(res, 200, { ok: true, restored: n }) }
  if (url.pathname === '/api/admin/isles') { const id = String(q.id || ''); const p = await getP(id); if (!p) return send(res, 404, { error: 'none' }); const L = []; const cur = gSum((p.data || {}).garden); const gh = await kvGet('gh|' + id); if (Array.isArray(gh)) for (let i = 0; i < gh.length; i++) { const s = gSum(gh[i].g); if (s) L.push(Object.assign({ src: 'h' + i, when: +gh[i].t || 0, kind: '섬이 바뀌기 전' }, s)) }
    for (let i = 0; i < 8; i++) { const d = seoulDay(i); const v = await kvGet('bak|' + d); if (!Array.isArray(v)) continue; const b = v.find(x => x.id === id); const s = b && gSum((b.data || {}).garden); if (s) L.push(Object.assign({ src: 'd' + d, day: d, kind: '하루 보관' }, s)) }
    return send(res, 200, { ok: true, cur, list: L }) }
  if (url.pathname === '/api/admin/isle-restore') { const id = String(q.id || ''), src = String(q.src || ''); const p = await getP(id); if (!p) return send(res, 404, { error: 'none' }); let g = null;
    if (/^h\d$/.test(src)) { const gh = await kvGet('gh|' + id); const e = Array.isArray(gh) ? gh[+src.slice(1)] : null; g = e && e.g } else if (/^d\d{4}-\d\d-\d\d$/.test(src)) { const v = await kvGet('bak|' + src.slice(1)); const b = Array.isArray(v) ? v.find(x => x.id === id) : null; g = b && b.data && b.data.garden }
    if (!isObj(g)) return send(res, 404, { error: 'no_backup' }); const d = isObj(p.data) ? p.data : {}; if (isObj(d.garden)) await gardenHist(id, d.garden, true);
    const ng = JSON.parse(JSON.stringify(g)); ng.ts = Date.now(); ng.sb = ng.ts; d.garden = ng; d.epoch = (+d.epoch || 0) + 1; d.rse = d.epoch; await setData(id, d);
    console.log('관리자: 섬 되돌리기 ' + id + ' ' + src); return send(res, 200, { ok: true, now: gSum(ng) }) }
  if (url.pathname === '/api/admin/give') { const RK = ['wood', 'stone', 'petal', 'fruit', 'shell', 'crystal', 'wheat', 'wool', 'seed', 'plank', 'brick', 'glass', 'light', 'fish', 'bread']; const id = String(q.id || ''), k = String(q.k || ''), n = Math.floor(+q.n || 0); const fk = /^f:[a-z0-9_]{1,24}$/.test(k); if ((!RK.includes(k) && !fk) || n < 1 || n > (fk ? 20 : 50)) return send(res, 400, { error: 'bad' }); const pp = await getP(id); if (!pp) return send(res, 404, { error: 'none' }); const d = isObj(pp.data) ? pp.data : {}; const gf = isObj(d.gift) ? d.gift : {}; gf['g' + Date.now().toString(36)] = { k, n, t: Date.now() }; const ks = Object.keys(gf).sort((x, y) => (gf[x].t || 0) - (gf[y].t || 0)); while (ks.length > 40) delete gf[ks.shift()]; d.gift = gf; await setData(id, d); console.log('관리자: 섬 선물 ' + k + ' ' + n); return send(res, 200, { ok: true }) } // 아이 폰이 섬에 들어올 때 한 번 받음
  if (url.pathname === '/api/admin/detail') { const pp = await getP(String(q.id || '')); if (!pp) return send(res, 404, { error: 'none' }); const d = pp.data || {}; const sj = subjOf(d.mysubj); const sd = isObj(d[sj]) ? d[sj] : {}; const days = {}; for (let i = 0; i < 14; i++) days[seoulDay(i)] = +(d.days || {})[seoulDay(i)] || 0; const g = isObj(d.garden) ? d.garden : {};
    return send(res, 200, { ok: true, id: pp.id, name: pp.name, subj: sj, lv: isObj(sd.lv) ? sd.lv : {}, ms: isObj(sd.ms) ? sd.ms : {}, sn: isObj(sd.sn) ? sd.sn : {}, days, isle: { inv: isObj(g.inv) ? g.inv : {}, furn: (() => { const c = { r1: {}, r2: {}, bag: {} }; const add = (o, k, n) => { k = String(k).slice(0, 24); o[k] = (o[k] || 0) + n }; for (const [rk, ok] of [['room', 'r1'], ['room2', 'r2']]) { const it = isObj(g[rk]) && Array.isArray(g[rk].items) ? g[rk].items : []; for (const p of it.slice(0, 200)) if (Array.isArray(p) && typeof p[0] === 'string') add(c[ok], p[0], 1) } if (isObj(g.fbag)) for (const k in g.fbag) if (+g.fbag[k] > 0) add(c.bag, k, Math.min(999, Math.floor(+g.fbag[k]))); return c })(), lv: +g.lvl || 0, house: +g.house || 0, zones: isObj(g.zones) ? Object.keys(g.zones).length : 0, verses: +g.verses || 0 }, run: isObj(d.runner) ? { best: +d.runner.best || 0, plays: +d.runner.plays || 0 } : null, dun: isObj(d.dun) ? { runs: +d.dun.runs || 0, clr: isObj(d.dun.clr) ? Object.keys(d.dun.clr).length : 0 } : null, att: isObj(d.att) ? +d.att.n || 0 : 0 }) }
  if (url.pathname === '/api/admin/closed') { if (q.on !== undefined) { const msg = String(q.msg || '').replace(/[<>]/g, '').trim().slice(0, 60); await kvPut('closed', { on: q.on === true ? 1 : 0, msg, t: Date.now() }); await closedNow(true); console.log('관리자: 접속 막기 ' + (q.on === true ? '켬' : '끔')) } const c = (await kvGet('closed')) || {}; return send(res, 200, { ok: true, on: !!c.on, msg: String(c.msg || '') }) }
  if (url.pathname === '/api/admin/cmode') { if (q.on !== undefined) { await kvPut('cmode', q.on === true ? 1 : 0); console.log('관리자: 대회 준비 모드 ' + (q.on === true ? '켬' : '끔')) } return send(res, 200, { ok: true, on: !!(await kvGet('cmode')) }) }
  if (url.pathname === '/api/admin/reload') { await verNow(); VERN = (VERN || 0) + 1; VERT = Date.now(); await kvPut('vern', VERN); console.log('관리자: 모두 새로 고침 ' + VERN); return send(res, 200, { ok: true, v: VERF + '-' + VERN }) }
  if (url.pathname === '/api/admin/resetpin') { for (const id of ids) await setPin(id, null); return send(res, 200, { ok: true }) }
  if (url.pathname === '/api/admin/wipeall') { // 정식으로 새로 시작: 모든 이름과 기록, 기다리는 신청을 비움. 관리자가 직접 누를 때만
    if (q.sure !== true) return send(res, 400, { error: 'sure' });
    const all = (await allP()).map(p => p.id); const n = all.length ? await delP(all) : 0;
    const ro = (await rosterAll()).map(e => e.id); if (ro.length) await rosterDel(ro);
    await reqsEdit(m => { for (const k of Object.keys(m)) delete m[k] }); BLK = {}; await kvPut('blocked', {}); PT = {}; clearTimeout(ptT); await kvPut('ptime', {});
    await kvDelPrefix('flag|'); await kvDelPrefix('wb|'); await kvDelPrefix('isv|'); await kvDelPrefix('isles');
    await kvDelPrefix('ph|'); PHIDX = { t: {}, b: {} }; await kvPut('phidx', PHIDX); PHC.clear(); BOARDC.t = 0;
    console.log('관리자: 모두 내보내고 새로 시작 ' + n + '명'); return send(res, 200, { ok: true, deleted: n });
  }
  if (url.pathname === '/api/admin/resetscores') {
    const all = q.all === true ? (await allP()).map(p => p.id) : ids; if (!all.length) return send(res, 400, { error: 'ids' });
    let n = 0; for (const id of all) { const p = await getP(id); if (p) { await setData(id, wipeScores(p.data, q.full === true)); n++ } }
    await ptDrop(all); await tlDrop(all); // 접속 시간도 처음부터 (아이마다 정한 시간 제한도. 모두에게 정한 제한은 남김)
    if (q.all === true) { await kvDelPrefix('flag|'); await kvDelPrefix('wb|'); await kvDelPrefix('isv|'); await kvDelPrefix('isles') } // 전체 초기화면 첫 정복 깃발과 월드 보스 기록도 지움
    console.log('관리자: 점수 초기화 ' + n + '명'); return send(res, 200, { ok: true, reset: n });
  }
  return send(res, 404, { error: 'not_found' });
}

setTimeout(backupTick, 20e3); setInterval(backupTick, 30 * 60e3);
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  try {
    if (url.pathname.startsWith('/api/')) return await api(req, res, url);
    let f = path.normalize(path.join(PUB, decodeURIComponent(url.pathname)));
    if (!f.startsWith(PUB)) { res.writeHead(403); return res.end() }
    if (url.pathname === '/') f = path.join(PUB, 'index.html'); else if (url.pathname === '/admin') f = path.join(PUB, 'admin.html');
    fs.stat(f, (e, st) => {
      if (e || !st.isFile()) { res.writeHead(404); return res.end('not found') }
      const ext = path.extname(f).toLowerCase();
      const h = { 'Content-Type': TYPES[ext] || 'application/octet-stream', 'Cache-Control': ext === '.html' || f.endsWith('sw.js') ? 'no-cache' : 'public, max-age=86400', 'Accept-Ranges': 'bytes' };
      const rg = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
      if (rg) { // 소리 파일은 조각으로 보내야 아이폰에서도 재생돼요
        let s0 = rg[1] === '' ? st.size - (+rg[2]) : +rg[1], e0 = rg[1] !== '' && rg[2] !== '' ? +rg[2] : st.size - 1;
        if (s0 < 0) s0 = 0; if (e0 >= st.size) e0 = st.size - 1;
        if (s0 > e0) { res.writeHead(416, { 'Content-Range': 'bytes */' + st.size }); return res.end() }
        res.writeHead(206, Object.assign(h, { 'Content-Range': `bytes ${s0}-${e0}/${st.size}`, 'Content-Length': e0 - s0 + 1 }));
        if (req.method === 'HEAD') return res.end(); return fs.createReadStream(f, { start: s0, end: e0 }).pipe(res);
      }
      res.writeHead(200, Object.assign(h, { 'Content-Length': st.size }));
      if (req.method === 'HEAD') return res.end();
      fs.createReadStream(f).pipe(res);
    });
  } catch (e) { console.error(e); send(res, 500, { error: 'server' }) }
});
initStore().then(() => server.listen(PORT, () => console.log('말씀 보석 퀴즈 서버 시작: ' + PORT))).catch(e => { console.error('시작 실패', e); process.exit(1) });
