'use strict';
/* RetroBlox+ server: accounts, guests, saved data and live game servers. No dependencies. Node 18+. */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = +process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const PUB = path.join(__dirname, 'public');
fs.mkdirSync(DATA_DIR, {recursive:true});
const DB_FILE = path.join(DATA_DIR, 'db.json');

/* ---------------- persistence ---------------- */
// Two modes. If UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN are set, everything is saved to that
// free hosted Redis database (survives restarts and free-tier sleeping). Otherwise it is saved to DATA_DIR/db.json.
const REDIS_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, ''), REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const USE_REDIS = !!(REDIS_URL && REDIS_TOKEN);
// Or, if DATABASE_URL is set, everything is saved in that Postgres database.
const PG_URL = process.env.DATABASE_URL || '', USE_PG = !!PG_URL && !USE_REDIS;
let pool = null;
if(USE_PG){ const {Pool} = require('pg'); let host = ''; try{ host = new URL(PG_URL).hostname; }catch(e){} pool = new Pool({connectionString:PG_URL, max:3, ssl:host.includes('.') ? {rejectUnauthorized:false} : undefined}); pool.on('error', e => console.error('pg', e.message)); }
let S = {accounts:{}, sessions:{}, docs:{}};
const byLower = {};
let dirty = false, saving = false;
const saved = new Map(); // "hash\0field" -> json string last written
const HASHES = {accounts:'rbp:accounts', sessions:'rbp:sessions', docs:'rbp:docs'};
async function redis(cmds){
  const r = await fetch(REDIS_URL + (cmds.length === 1 && !Array.isArray(cmds[0][0]) ? '' : '/pipeline'), {method:'POST', headers:{Authorization:'Bearer ' + REDIS_TOKEN, 'Content-Type':'application/json'}, body:JSON.stringify(cmds.length === 1 ? cmds[0] : cmds)});
  if(!r.ok) throw new Error('redis ' + r.status); return r.json();
}
async function loadAll(){
  if(USE_PG){
    await pool.query('CREATE TABLE IF NOT EXISTS kv (h text NOT NULL, f text NOT NULL, v text NOT NULL, PRIMARY KEY (h, f))');
    const r = await pool.query('SELECT h, f, v FROM kv');
    r.rows.forEach(x => { const k = Object.keys(HASHES).find(n => HASHES[n] === x.h); if(!k) return; try{ S[k][x.f] = JSON.parse(x.v); saved.set(k + '\0' + x.f, x.v); }catch(e){} });
    console.log('Loaded from Postgres:', Object.keys(S.accounts).length, 'accounts,', Object.keys(S.docs).length, 'documents');
  } else if(USE_REDIS){
    for(const k of Object.keys(HASHES)){
      const j = await redis([['HGETALL', HASHES[k]]]), arr = (j && j.result) || [];
      for(let i = 0; i < arr.length; i += 2){ try{ S[k][arr[i]] = JSON.parse(arr[i + 1]); saved.set(k + '\0' + arr[i], arr[i + 1]); }catch(e){} }
    }
    console.log('Loaded from Redis:', Object.keys(S.accounts).length, 'accounts,', Object.keys(S.docs).length, 'documents');
  } else { try{ S = Object.assign(S, JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); }catch(e){} }
  Object.keys(S.sessions).forEach(t => { if(S.sessions[t].exp < Date.now()) delete S.sessions[t]; });
  Object.values(S.accounts).forEach(a => byLower[a.lower] = a.id);
}
function markDirty(){ dirty = true; }
async function flush(sync){
  if(!dirty || (saving && !sync)) return; dirty = false; saving = true;
  try{
    if(USE_PG){
      const up = [], del = [], seen = new Set();
      for(const k of Object.keys(HASHES)) for(const f in S[k]){ const key = k + '\0' + f, v = JSON.stringify(S[k][f]); seen.add(key); if(saved.get(key) !== v) up.push([k, f, v]); }
      for(const key of [...saved.keys()]) if(!seen.has(key)){ const [k, f] = key.split('\0'); del.push([k, f]); }
      if(up.length || del.length){
        const c = await pool.connect();
        try{
          await c.query('BEGIN');
          for(const [k, f, v] of up) await c.query('INSERT INTO kv (h, f, v) VALUES ($1, $2, $3) ON CONFLICT (h, f) DO UPDATE SET v = EXCLUDED.v', [HASHES[k], f, v]);
          for(const [k, f] of del) await c.query('DELETE FROM kv WHERE h = $1 AND f = $2', [HASHES[k], f]);
          await c.query('COMMIT');
        }catch(e){ await c.query('ROLLBACK').catch(() => {}); throw e; } finally { c.release(); }
        up.forEach(([k, f, v]) => saved.set(k + '\0' + f, v)); del.forEach(([k, f]) => saved.delete(k + '\0' + f));
      }
    } else if(USE_REDIS){
      const cmds = [], seen = new Set();
      for(const k of Object.keys(HASHES)) for(const f in S[k]){ const key = k + '\0' + f, v = JSON.stringify(S[k][f]); seen.add(key); if(saved.get(key) !== v) cmds.push(['HSET', HASHES[k], f, v, key, v]); }
      for(const key of [...saved.keys()]) if(!seen.has(key)){ const [k, f] = key.split('\0'); cmds.push(['HDEL', HASHES[k], f, key]); }
      let i = 0;
      while(i < cmds.length){
        let bytes = 0, j = i; while(j < cmds.length && j - i < 100 && (j === i || bytes + (cmds[j][3] || '').length < 500000)){ bytes += (cmds[j][3] || '').length + 60; j++; }
        const chunk = cmds.slice(i, j); await redis(chunk.map(c => c.slice(0, c[0] === 'HSET' ? 4 : 3)));
        chunk.forEach(c => { if(c[0] === 'HSET') saved.set(c[4], c[5]); else saved.delete(c[3]); });
        i = j;
      }
    } else {
      const tmp = DB_FILE + '.tmp', json = JSON.stringify(S);
      if(sync){ fs.writeFileSync(tmp, json); fs.renameSync(tmp, DB_FILE); } else await new Promise(res => fs.writeFile(tmp, json, err => err ? res() : fs.rename(tmp, DB_FILE, () => res())));
    }
  }catch(e){ dirty = true; console.error('save failed', e.message); }
  saving = false;
}
setInterval(() => flush(false), 1500);
for(const sig of ['SIGINT', 'SIGTERM']) process.on(sig, async () => { try{ await flush(true); }catch(e){} process.exit(0); });

/* ---------------- auth ---------------- */
const NAME_RE = /^[A-Za-z0-9_]{3,20}$/;
const OWNER_NAME = 'RetroBlox', OWNER_PW = process.env.OWNER_PASSWORD || '';
const reservedName = l => l.includes('retroblox') || ['owner', 'admin', 'staff', 'moderator', 'support'].includes(l);
const hashPw = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const newToken = () => crypto.randomBytes(24).toString('hex');
const newId = () => 'u_' + crypto.randomBytes(9).toString('hex');
const GUESTS = {}, GSESS = {}; // guests live in memory only and are never saved
function cookieOf(req, k){ const m = (req.headers.cookie || '').split(/;\s*/).find(c => c.startsWith(k + '=')); return m ? m.slice(k.length + 1) : null; }
function userOf(req){ const t = cookieOf(req, 'rbp'); if(!t) return null; const s = S.sessions[t] || GSESS[t]; if(!s || s.exp < Date.now()) return null; return S.accounts[s.uid] || GUESTS[s.uid] || null; }
function setCookie(req, res, value, age){ const secure = (req.headers['x-forwarded-proto'] || '').includes('https') ? '; Secure' : ''; res.setHeader('Set-Cookie', 'rbp=' + value + '; Path=/; HttpOnly; SameSite=Lax; Max-Age=' + age + secure); }
function startSession(req, res, uid, guest){ const t = newToken(), days = guest ? 1 : 180; (guest ? GSESS : S.sessions)[t] = {uid, exp:Date.now() + days * 86400000}; if(!guest) markDirty(); setCookie(req, res, t, days * 86400); }
const attempts = {};
function throttled(ip){ const now = Date.now(), a = attempts[ip] = (attempts[ip] || []).filter(t => now - t < 600000); if(a.length >= 20) return true; a.push(now); return false; }
setInterval(() => { Object.keys(GSESS).forEach(t => { if(GSESS[t].exp < Date.now()){ delete GUESTS[GSESS[t].uid]; delete GSESS[t]; } }); }, 3600000);

const BAD_WORDS = ['fuck','fucker','fucking','shit','shitty','bitch','bastard','asshole','dick','dickhead','cock','pussy','cunt','whore','slut','nigger','nigga','faggot','fag','retard','retarded','rape','rapist','nazi','hitler','porn','sex','sexy','nude','nudes','penis','vagina','boob','boobs','cum','kys'];
const BAD_SUB = BAD_WORDS.filter(w => w.length >= 5);
const LEET = {'0':'o','1':'i','3':'e','4':'a','5':'s','7':'t','@':'a','$':'s','!':'i','+':'t'};
function badText(str){
  const t = String(str || '').toLowerCase().replace(/[013457@$!+]/g, c => LEET[c] || c).replace(/(.)\1{2,}/g, '$1$1');
  if(t.split(/[^a-z]+/).some(w => BAD_WORDS.includes(w))) return true;
  const packed = t.replace(/[^a-z]/g, ''); return BAD_SUB.some(w => packed.includes(w));
}


function ensureOwner(){
  if(OWNER_PW.length < 8){ console.log('OWNER_PASSWORD is not set (8+ characters), so the RetroBlox owner account is off.'); return; }
  const lower = OWNER_NAME.toLowerCase(); let a = Object.prototype.hasOwnProperty.call(byLower, lower) ? S.accounts[byLower[lower]] : null, ch = false;
  if(!a){ const salt = crypto.randomBytes(16).toString('hex'); a = {id:newId(), name:OWNER_NAME, lower, salt, hash:hashPw(OWNER_PW, salt), created:Date.now(), owner:true}; S.accounts[a.id] = a; byLower[lower] = a.id; ch = true; console.log('Created the owner account.'); }
  else {
    if(!a.owner || a.name !== OWNER_NAME){ a.owner = true; a.name = OWNER_NAME; ch = true; }
    if(hashPw(OWNER_PW, a.salt) !== a.hash){ a.hash = hashPw(OWNER_PW, a.salt); Object.keys(S.sessions).forEach(t => { if(S.sessions[t].uid === a.id) delete S.sessions[t]; }); ch = true; }
  }
  if(!S.docs['owners/' + a.id]){ S.docs['owners/' + a.id] = {d:{name:OWNER_NAME}, v:1}; ch = true; }
  const pr = S.docs['profiles/' + a.id]; if(pr && pr.d.owner !== true){ pr.d = Object.assign({}, pr.d, {owner:true}); pr.v++; ch = true; }
  if(ch) markDirty();
}
function applyShutdown(){
  const msg = process.env.SHUTDOWN_MESSAGE || '', title = process.env.SHUTDOWN_TITLE || 'RetroBlox+ is closed';
  if(!msg) return;
  const key = crypto.createHash('sha256').update(title + '\n' + msg).digest('hex').slice(0, 16), m = S.docs['meta/shutdown'];
  if(m && m.d && m.d.key === key) return; // already applied once; the owner can reopen from the Owner Panel
  S.docs['config/status'] = {d:{closed:true, title:title.slice(0, 60), message:msg.slice(0, 4000)}, v:((S.docs['config/status'] || {}).v || 0) + 1};
  S.docs['meta/shutdown'] = {d:{key}, v:1}; markDirty(); console.log('Applied the shutdown notice.');
}
function statusDoc(){ const e = S.docs['config/status']; return e && e.d ? e.d : {}; }
const isClosed = () => !!statusDoc().closed;
function closedError(){ const d = statusDoc(); return {error:(d.title ? d.title + '. ' : '') + (d.message || 'RetroBlox+ is closed right now. Please check back soon.'), closed:true}; }

/* ---------------- document store ---------------- */
const MAXDOC = 950 * 1024;
const leases = {}, subs = new Set();
const segs = p => p.split('/');
const validPath = p => typeof p === 'string' && p.length < 400 && /^[A-Za-z0-9_\-.~:@+]{1,200}(\/[A-Za-z0-9_\-.~:@+]{1,200})*$/.test(p);
function allowRead(uid, collPath){ const s = segs(collPath); if(s[0] === 'data' && s[1] === 'users') return s[2] === uid; return true; }
const SKIP_KEYS = new Set(['bricks', 'c', 'ids']);
function docHasBad(v, depth){ if(depth > 3 || v == null) return false; if(typeof v === 'string') return v.length < 3000 && badText(v); if(Array.isArray(v)) return v.slice(0, 40).some(x => docHasBad(x, depth + 1)); if(typeof v === 'object') return Object.keys(v).some(k => !SKIP_KEYS.has(k) && docHasBad(v[k], depth + 1)); return false; }
const FILTERED = new Set(['messages', 'wall', 'feed', 'groups', 'games', 'profiles', 'names']);
function allowWrite(uid, p, op, data, old){
  if(GUESTS[uid] || !S.accounts[uid]) return false; // guests save nothing
  const acc = S.accounts[uid];
  const s = segs(p), col = s[0], id = s[s.length - 1];
  if(col === 'data') return s[1] === 'users' && s[2] === uid;
  if(s.length !== 2) return false;
  const mine = x => x === uid, blockedPair = () => false;
  switch(col){
    case 'profiles': return id === uid;
    case 'owners': return false; // written only by the server
    case 'config': return !!acc.owner && id === 'status' && (op === 'delete' || !!(data && typeof data.closed === 'boolean' && typeof data.title === 'string' && data.title.length <= 60 && typeof data.message === 'string' && data.message.length <= 500));
    case 'names': if(reservedName(id) && !acc.owner && !(old && old.uid === uid)) return false; return op === 'delete' ? !!old && old.uid === uid : (!old || old.uid === uid) && data && data.uid === uid;
    case 'friends': { if(op === 'delete') return !!old && (old.ids || []).includes(uid); if(!(data && Array.isArray(data.ids) && data.ids.length === 2 && data.ids.includes(uid) && id === data.ids.slice().sort().join('__'))) return false; if(old) return true; const other = data.ids.find(x => x !== uid); return !!S.docs['requests/' + other + '_' + uid] && !blockedPair(uid, other); }
    case 'requests': return op === 'delete' ? !!old && (old.from === uid || old.to === uid) : data && mine(data.from) && id === data.from + '_' + data.to && !blockedPair(data.from, data.to);
    case 'messages': return op === 'delete' ? !!old && (old.from === uid || old.to === uid) : !old && data && mine(data.from) && typeof data.to === 'string' && !blockedPair(uid, data.to);
    case 'trades': return op === 'delete' ? false : old ? (old.from === uid || old.to === uid) && data && data.from === old.from && data.to === old.to : data && mine(data.from) && !blockedPair(data.from, data.to);
    case 'groups': return op === 'delete' ? !!old && (old.owner === uid) : old ? old.owner === uid : data && mine(data.owner);
    case 'members': { const own = g => { const e = S.docs['groups/' + g]; return !!(e && e.d && e.d.owner === uid); }, rk = x => (x && x.rank) || 'member';
      if(op === 'delete') return !!old && (old.uid === uid || own(old.gid));
      if(old){ if(!data || data.gid !== old.gid || data.uid !== old.uid) return false;
        if(old.uid === uid && rk(data) === rk(old) && typeof data.xp === 'number' && data.xp >= (old.xp || 0) && data.xp <= (old.xp || 0) + 60) return true;
        return own(old.gid) && (data.xp || 0) === (old.xp || 0) && (data.rank === 'officer' || data.rank === 'member'); }
      return !!(data && mine(data.uid) && id === data.gid + '_' + uid && rk(data) === 'member' && (data.xp || 0) === 0); }
    case 'wall': case 'feed': return op === 'delete' ? !!old && (old.uid === uid || (col === 'wall' && !!old.gid && (((S.docs['groups/' + old.gid] || {}).d || {}).owner === uid || (((S.docs['members/' + old.gid + '_' + uid] || {}).d || {}).rank === 'officer')))) : !old && data && mine(data.uid);
    case 'votes': return data ? mine(data.uid) && id.endsWith('_' + uid) : id.endsWith('_' + uid);
    case 'games': return op === 'delete' ? !!old && old.owner === uid : !!data && mine(data.owner) && (!old || old.owner === uid);
    default: return false;
  }
}
function visible(uid, coll, id, d){
  if(coll === 'messages' || coll === 'trades' || coll === 'requests') return d.from === uid || d.to === uid;
  if(coll === 'friends') return (d.ids || []).includes(uid);
  return true;
}

function cmp(a, b){ return a < b ? -1 : a > b ? 1 : 0; }
function matches(d, where){ return where.every(([f, op, v]) => op === 'array-contains' ? Array.isArray(d[f]) && d[f].includes(v) : op === '==' || op === 'eq' ? d[f] === v : false); }
function runQuery(sub){
  const prefix = sub.coll + '/', out = [];
  for(const k in S.docs){ if(!k.startsWith(prefix)) continue; const rest = k.slice(prefix.length); if(rest.includes('/')) continue; const e = S.docs[k]; if(!visible(sub.conn.uid, sub.coll, rest, e.d)) continue; if(!matches(e.d, sub.where)) continue; out.push({id:rest, d:e.d, v:e.v}); }
  if(sub.order){ const [f, dir] = sub.order; out.sort((a, b) => cmp(a.d[f], b.d[f]) * (dir === 'desc' ? -1 : 1)); }
  return sub.limit ? out.slice(0, sub.limit) : out;
}
function pushSub(sub){
  const res = runQuery(sub), now = new Map(), docs = [], removed = [];
  res.forEach(r => { now.set(r.id, r.v); if(sub.sent.get(r.id) !== r.v) docs.push({id:r.id, d:r.d, v:r.v}); });
  sub.sent.forEach((v, id) => { if(!now.has(id)) removed.push(id); });
  if(!docs.length && !removed.length && sub.initDone) return; const init = !sub.initDone; sub.sent = now; sub.initDone = true;
  send(sub.conn, {t:'snap', sid:sub.sid, docs, removed, init});
}
function notifyColl(coll){ subs.forEach(s => { if(s.coll === coll) pushSub(s); }); }

function writeDoc(uid, op, p, data){
  if(!validPath(p)) return {code:'invalid_argument'};
  const e = S.docs[p], old = e ? e.d : null;
  if(op === 'delete'){ if(!e) return {ok:true}; if(!allowWrite(uid, p, op, null, old)) return {code:'permission_denied'}; delete S.docs[p]; }
  else {
    if(!data || typeof data !== 'object' || Array.isArray(data)) return {code:'invalid_argument'};
    const next = op === 'update' ? Object.assign({}, old || {}, data) : data;
    if(JSON.stringify(next).length > MAXDOC) return {code:'invalid_argument'};
    if(segs(p)[0] === 'profiles' && segs(p).length === 2){ const pa = S.accounts[segs(p)[1]]; if(pa && pa.owner) next.owner = true; else delete next.owner; }
    if(FILTERED.has(segs(p)[0]) && docHasBad(next, 0)) return {code:'content_blocked'};
    if(!allowWrite(uid, p, op, next, old)) return {code:'permission_denied'};
    S.docs[p] = {d:next, v:(e ? e.v : 0) + 1};
  }
  markDirty(); notifyColl(segs(p).slice(0, -1).join('/')); return {ok:true};
}

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op, payload){
  const len = payload.length; let h;
  if(len < 126){ h = Buffer.alloc(2); h[1] = len; } else if(len < 65536){ h = Buffer.alloc(4); h[1] = 126; h.writeUInt16BE(len, 2); } else { h = Buffer.alloc(10); h[1] = 127; h.writeBigUInt64BE(BigInt(len), 2); }
  h[0] = 0x80 | op; return Buffer.concat([h, payload]);
}
function kickUser(uid, why, extra){ conns.forEach(c => { if(c.uid === uid){ try{ send(c, Object.assign({t:'kick', why}, extra || {})); }catch(e){} setTimeout(() => { try{ c.socket.destroy(); }catch(e){} }, 500); } }); }
function send(conn, obj){ if(conn.dead) return; try{ conn.socket.write(frame(1, Buffer.from(JSON.stringify(obj)))); }catch(e){} }
const conns = new Set();
const rooms = {}; // name -> Map peer -> {conn, by, p}
let peerSeq = 0;
function leaveRoom(conn, name, peer){
  const r = rooms[name]; if(!r || !r.has(peer)) return; r.delete(peer); conn.peers.delete(name + '\u0000' + peer);
  r.forEach(m => send(m.conn, {t:'left', room:name, peer})); if(!r.size) delete rooms[name];
}
function cleanup(conn){
  if(conn.dead) return; conn.dead = true; conns.delete(conn);
  subs.forEach(s => { if(s.conn === conn) subs.delete(s); });
  [...conn.peers].forEach(k => { const [name, peer] = k.split('\u0000'); leaveRoom(conn, name, peer); conn.peers.delete(k); });
  try{ conn.socket.destroy(); }catch(e){}
}
const ROOM_RE = /^[a-z0-9_.-]{0,48}$/;
function handle(conn, m){
  const uid = conn.uid; if(!m || typeof m !== 'object') return;
  const now = Date.now(); if(now - conn.win > 1000){ conn.win = now; conn.cnt = 0; } if(++conn.cnt > 150) return;
  const reply = (ok, extra) => { if(m.i != null) send(conn, Object.assign({i:m.i, ok}, extra)); };
  switch(m.op){
    case 'get': { if(!validPath(m.path) || !allowRead(uid, m.path.split('/').slice(0, -1).join('/'))) return reply(false, {code:'permission_denied'}); const e = S.docs[m.path]; if(e && !visible(uid, segs(m.path)[0], '', e.d)) return reply(true, {exists:false}); return reply(true, {exists:!!e, d:e ? e.d : null}); }
    case 'set': case 'update': case 'delete': { const r = writeDoc(uid, m.op, m.path, m.data); return reply(!!r.ok, r.code ? {code:r.code} : {}); }
    case 'add': { const id = Date.now().toString(36) + crypto.randomBytes(3).toString('hex'); if(typeof m.coll !== 'string') return reply(false, {code:'invalid_argument'}); const r = writeDoc(uid, 'set', m.coll + '/' + id, m.data); return reply(!!r.ok, r.code ? {code:r.code} : {id}); }
    case 'acquire': { const k = m.path, l = leases[k], t = Date.now(); if(l && l.exp > t && l.holder !== uid) return reply(true, {acquired:false}); leases[k] = {holder:uid, exp:t + Math.min(Math.max(+m.ttl || 5000, 1000), 600000)}; return reply(true, {acquired:true}); }
    case 'sub': { if(typeof m.coll !== 'string' || !validPath(m.coll) || !allowRead(uid, m.coll)) return; if(conn.nsub > 80) return; conn.nsub++; const sub = {conn, sid:m.sid, coll:m.coll, where:Array.isArray(m.where) ? m.where.slice(0, 5) : [], order:m.order || null, limit:Math.min(+m.limit || 0, 1000), sent:new Map(), initDone:false}; subs.add(sub); pushSub(sub); return; }
    case 'unsub': { subs.forEach(s => { if(s.conn === conn && s.sid === m.sid){ subs.delete(s); conn.nsub--; } }); return; }
    case 'join': {
      const name = String(m.room || ''); if(!ROOM_RE.test(name) || conn.peers.size > 6) return reply(false, {code:'invalid_argument'});
      if(name.charAt(0) === 'g' && isClosed() && !(S.accounts[uid] && S.accounts[uid].owner)) return reply(false, {code:'closed'});
      if(name.charAt(0) === 'g'){ for(const c of conns){ if(c !== conn && c.uid === uid && !c.dead && c.socket && !c.socket.destroyed && [...c.peers].some(k => k.charAt(0) === 'g')) return reply(false, {code:'already_in_game'}); } }
      const peer = 'p' + (++peerSeq).toString(36), r = rooms[name] = rooms[name] || new Map();
      const existing = []; r.forEach((mm, k) => existing.push({peer:k, by:mm.by, p:mm.p}));
      r.set(peer, {conn, by:uid, p:{}}); conn.peers.add(name + '\u0000' + peer);
      reply(true, {peer, peers:existing}); r.forEach((mm, k) => { if(k !== peer) send(mm.conn, {t:'peer', room:name, peer, by:uid, p:{}}); }); return;
    }
    case 'pres': { const r = rooms[m.room], me = r && r.get(m.peer); if(!me || me.conn !== conn || !m.patch || typeof m.patch !== 'object') return; const merged = Object.assign({}, me.p, m.patch); if(JSON.stringify(merged).length > 4000) return; Object.keys(merged).forEach(k => { if(merged[k] === null) delete merged[k]; }); me.p = merged; r.forEach((mm, k) => { if(k !== m.peer) send(mm.conn, {t:'peer', room:m.room, peer:m.peer, by:uid, p:merged}); }); return; }
    case 'emit': { const r = rooms[m.room], me = r && r.get(m.peer); if(!me || me.conn !== conn || typeof m.topic !== 'string' || m.topic.length > 40) return; if(JSON.stringify(m.data || null).length > 2000) return; if((m.topic === 'chat' || m.topic === 'dm') && badText(m.data && m.data.t)) return; const to = m.topic === 'dm' && m.data && m.data.to; r.forEach((mm, k) => { if(k === m.peer) return; if(to && mm.by !== to) return; send(mm.conn, {t:'ev', room:m.room, peer:m.peer, by:uid, topic:m.topic, data:m.data}); }); return; }
    case 'leave': { leaveRoom(conn, String(m.room || ''), m.peer); return; }
  }
}
function onUpgrade(req, socket){
  const u = userOf(req); const origin = req.headers.origin;
  if(!u || req.url.split('?')[0] !== '/ws' || (origin && origin.replace(/^https?:\/\//, '') !== req.headers.host)){ socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n'); return socket.destroy(); }
  const key = req.headers['sec-websocket-key']; if(!key){ return socket.destroy(); }
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  socket.setNoDelay(true);
  const conn = {socket, uid:u.id, dead:false, peers:new Set(), nsub:0, win:0, cnt:0}; conns.add(conn);
  let buf = Buffer.alloc(0), frag = [];
  socket.on('data', d => {
    buf = Buffer.concat([buf, d]); if(buf.length > 2 * 1024 * 1024) return cleanup(conn);
    for(;;){
      if(buf.length < 2) break; const fin = buf[0] & 0x80, op = buf[0] & 15, masked = buf[1] & 0x80; let len = buf[1] & 127, off = 2;
      if(len === 126){ if(buf.length < 4) break; len = buf.readUInt16BE(2); off = 4; } else if(len === 127){ if(buf.length < 10) break; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      if(len > 1024 * 1024) return cleanup(conn); if(!masked) return cleanup(conn);
      if(buf.length < off + 4 + len) break;
      const mask = buf.slice(off, off + 4), pay = Buffer.from(buf.slice(off + 4, off + 4 + len)); for(let i = 0; i < pay.length; i++) pay[i] ^= mask[i & 3]; buf = buf.slice(off + 4 + len);
      if(op === 8){ try{ socket.write(frame(8, Buffer.alloc(0))); }catch(e){} return cleanup(conn); }
      if(op === 9){ try{ socket.write(frame(10, pay)); }catch(e){} continue; } if(op === 10) continue;
      if(op === 0 || op === 1){ frag.push(pay); if(fin){ const txt = Buffer.concat(frag).toString('utf8'); frag = []; let m; try{ m = JSON.parse(txt); }catch(e){ continue; } try{ handle(conn, m); }catch(e){ console.error('handler error', e); } } }
    }
  });
  socket.on('close', () => cleanup(conn)); socket.on('error', () => cleanup(conn));
  send(conn, {t:'hello', uid:u.id});
}



/* ---------------- http ---------------- */
const MIME = {'.html':'text/html; charset=utf-8', '.js':'text/javascript', '.png':'image/png'};
function json(res, code, obj){ res.writeHead(code, {'Content-Type':'application/json', 'Cache-Control':'no-store'}); res.end(JSON.stringify(obj)); }
function page(res, html){ res.writeHead(200, {'Content-Type':MIME['.html'], 'Cache-Control':'no-store'}); res.end(html); }
function body(req, cb){ let b = ''; req.on('data', c => { b += c; if(b.length > 10000) req.destroy(); }); req.on('end', () => { let v = null; try{ v = JSON.parse(b || '{}'); }catch(e){} cb(v); }); }
function deleteAccount(a){
  Object.keys(S.docs).forEach(k => { if(k.startsWith('data/users/' + a.id + '/') || k === 'profiles/' + a.id || k === 'names/' + a.lower || (k.startsWith('games/') && S.docs[k].d.owner === a.id)) delete S.docs[k]; });
  Object.keys(S.sessions).forEach(t => { if(S.sessions[t].uid === a.id) delete S.sessions[t]; });
  delete S.accounts[a.id]; delete byLower[a.lower]; markDirty(); ['profiles', 'names', 'games'].forEach(notifyColl);
}
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0], ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  res.setHeader('X-Content-Type-Options', 'nosniff'); res.setHeader('Referrer-Policy', 'same-origin');
  if(req.method === 'POST'){
    const origin = req.headers.origin; if(origin && origin.replace(/^https?:\/\//, '') !== req.headers.host) return json(res, 403, {error:'Wrong site.'});
    return body(req, b => {
      if(!b) return json(res, 400, {error:'Bad request.'});
      const a = userOf(req);
      if(url === '/api/profiles'){ if(!a) return json(res, 401, {}); const o = {}; (b.ids || []).slice(0, 64).forEach(i => { const x = S.accounts[i]; if(x) o[i] = {name:x.name}; }); return json(res, 200, o); }
      if(url === '/api/logout'){ const t = cookieOf(req, 'rbp'); if(t){ if(GSESS[t]){ delete GUESTS[GSESS[t].uid]; delete GSESS[t]; } if(S.sessions[t]){ delete S.sessions[t]; markDirty(); } } setCookie(req, res, '', 0); return json(res, 200, {ok:true}); }
      if(url === '/api/delete'){ if(!a || a.guest) return json(res, 401, {}); deleteAccount(a); setCookie(req, res, '', 0); return json(res, 200, {ok:true}); }
      if(!['/api/signup', '/api/login', '/api/guest'].includes(url)) return json(res, 404, {error:'Not found.'});
      if(throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
      if(url !== '/api/login' && isClosed()) return json(res, 503, closedError());
      if(url === '/api/guest'){ const id = newId(), name = 'Guest ' + crypto.randomInt(1000, 10000); GUESTS[id] = {id, name, guest:true}; startSession(req, res, id, true); return json(res, 200, {ok:true}); }
      const name = String(b.username || '').trim(), pw = String(b.password || '');
      if(url === '/api/signup'){
        if(!NAME_RE.test(name)) return json(res, 400, {error:'Usernames are 3 to 20 characters: letters, numbers and underscores.'});
        if(badText(name)) return json(res, 400, {error:'That username is not allowed. Please choose another.'});
        if(pw.length < 6 || pw.length > 100) return json(res, 400, {error:'Your password must be at least 6 characters.'});
        if(reservedName(name.toLowerCase())) return json(res, 409, {error:'That username is already taken.'});
        if(Object.prototype.hasOwnProperty.call(byLower, name.toLowerCase())) return json(res, 409, {error:'That username is already taken.'});
        const salt = crypto.randomBytes(16).toString('hex'), acc = {id:newId(), name, lower:name.toLowerCase(), salt, hash:hashPw(pw, salt), created:Date.now()};
        S.accounts[acc.id] = acc; byLower[acc.lower] = acc.id; markDirty(); startSession(req, res, acc.id); return json(res, 200, {ok:true});
      }
      const key = name.toLowerCase(), acc = Object.prototype.hasOwnProperty.call(byLower, key) ? S.accounts[byLower[key]] : null;
      if(!acc || pw.length > 100 || !crypto.timingSafeEqual(Buffer.from(hashPw(pw, acc.salt), 'hex'), Buffer.from(acc.hash, 'hex'))) return json(res, 401, {error:'Incorrect username or password.'});
      if(isClosed() && !acc.owner) return json(res, 503, closedError());
      startSession(req, res, acc.id); return json(res, 200, {ok:true});
    });
  }
  if(req.method !== 'GET' && req.method !== 'HEAD'){ res.writeHead(405); return res.end(); }
  if(url === '/api/status'){ const d = statusDoc(); return json(res, 200, {closed:!!d.closed, title:d.title || '', message:d.message || ''}); }
  if(url === '/healthz') return json(res, 200, {ok:true, saved:USE_REDIS || USE_PG});
  if(url === '/api/me/email') return userOf(req) ? json(res, 200, {}) : json(res, 401, {});
  if(url === '/' || url === '/index.html'){
    const u = userOf(req);
    if(!u) return page(res, fs.readFileSync(path.join(PUB, 'login.html')));
    const me = JSON.stringify({id:u.id, name:u.name, guest:!!u.guest, owner:!!u.owner}).replace(/</g, '\\u003c');
    return page(res, fs.readFileSync(path.join(PUB, 'app.html'), 'utf8').replace('/*ME*/null', () => me));
  }
  if(url === '/shim.js'){ res.writeHead(200, {'Content-Type':MIME['.js']}); return res.end(fs.readFileSync(path.join(PUB, 'shim.js'))); }
  res.writeHead(404); res.end('Not found');
});
server.on('upgrade', onUpgrade);
loadAll().then(() => { ensureOwner(); applyShutdown(); }).then(() => server.listen(PORT, () => console.log('RetroBlox+ running on port ' + PORT + (USE_PG ? ' (data in Postgres)' : USE_REDIS ? ' (data in Redis)' : ' (data in a local file: lost when a free host restarts)')))).catch(e => { console.error('Could not load saved data:', e.message); process.exit(1); });
