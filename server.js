'use strict';
/* Retro Blox server: accounts, document database, live rooms. No dependencies. Node 18+. */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), zlib = require('zlib');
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
let S = {accounts:{}, sessions:{}, docs:{}};
const byLower = {};
let dirty = false, saving = false;
const saved = new Map(); // "hash\0field" -> json string last written
const HASHES = {accounts:'bp3:accounts', sessions:'bp3:sessions', docs:'bp3:docs'};
async function redis(cmds){
  const r = await fetch(REDIS_URL + (cmds.length === 1 && !Array.isArray(cmds[0][0]) ? '' : '/pipeline'), {method:'POST', headers:{Authorization:'Bearer ' + REDIS_TOKEN, 'Content-Type':'application/json'}, body:JSON.stringify(cmds.length === 1 ? cmds[0] : cmds)});
  if(!r.ok) throw new Error('redis ' + r.status); return r.json();
}
async function loadAll(){
  if(USE_REDIS){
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
    if(USE_REDIS){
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
const hashPw = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const newToken = () => crypto.randomBytes(24).toString('hex');
function cookieOf(req, k){ const m = (req.headers.cookie || '').split(/;\s*/).find(c => c.startsWith(k + '=')); return m ? decodeURIComponent(m.slice(k.length + 1)) : null; }
const banOf = id => { const e = S.docs['bans/' + id]; if(!e) return null; const u = e.d && e.d.until; return (u && u < Date.now()) ? null : e; };
const untilTxt = u => u ? ' until ' + new Date(u).toUTCString().replace(' GMT', ' UTC') : '';
function userOf(req){ const t = cookieOf(req, 'bp3'); const s = t && S.sessions[t]; if(!s || s.exp < Date.now()) return null; if(banOf(s.uid)) return null; return S.accounts[s.uid] || null; }
function startSession(res, uid, req, days){ try{ syncOwners(); }catch(e){}
  days = days || 180; const t = newToken(); S.sessions[t] = {uid, exp:Date.now() + days * 86400000}; markDirty();
  const secure = (req.headers['x-forwarded-proto'] || '').includes('https') ? '; Secure' : '';
  res.setHeader('Set-Cookie', 'bp3=' + t + '; Path=/; HttpOnly; SameSite=Lax; Max-Age=' + days * 86400 + secure);
}
const PAYSTAT = {};
function payOk(uid, d){ const a = S.accounts[uid]; if(!a || a.guest || Date.now() - (a.created || 0) < 3 * 3600000) return false; const day = new Date().toISOString().slice(0, 10); Object.keys(PAYSTAT).forEach(k => { if(k !== day) delete PAYSTAT[k]; });
  const st = PAYSTAT[day] = PAYSTAT[day] || {from:{}, to:{}}; if((st.from[uid] || 0) >= 12 || (st.to[d.to] || 0) + d.amt > 60) return false; st.from[uid] = (st.from[uid] || 0) + 1; st.to[d.to] = (st.to[d.to] || 0) + d.amt; return true; }
const REC_CH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function normRec(c){ return String(c || '').toUpperCase().replace(/[^A-Z0-9]/g, ''); }
function mkRecovery(a){ let c = ''; for(let i = 0; i < 12; i++) c += REC_CH[crypto.randomInt(0, REC_CH.length)]; a.rsalt = crypto.randomBytes(16).toString('hex'); a.rhash = hashPw(c, a.rsalt); a.rfail = 0; const f = c.slice(0, 4) + '-' + c.slice(4, 8) + '-' + c.slice(8); a.rcode = f; markDirty(); return f; }
const CHATLOG = [];
const attempts = {};
function throttled(ip){ const now = Date.now(), a = attempts[ip] = (attempts[ip] || []).filter(t => now - t < 600000); if(a.length >= 20) return true; a.push(now); return false; }
function newId(){ return 'u_' + crypto.randomBytes(9).toString('hex'); }

/* ---------------- document store ---------------- */
const MAXDOC = 950 * 1024;
const subs = new Set(); // {conn, sid, coll, where, order, limit, sent:Map id->version}
const leases = {};
const segs = p => p.split('/');
const validPath = p => typeof p === 'string' && p.length < 400 && /^[A-Za-z0-9_\-.~:@+]{1,200}(\/[A-Za-z0-9_\-.~:@+]{1,200})*$/.test(p);
function allowRead(uid, collPath){ const s = segs(collPath); if(s[0] === 'data' && s[1] === 'users') return s[2] === uid; return true; }
// write rules per collection: returns true when allowed
const smallImg = v => v == null || (typeof v === 'string' && v.length < 60000 && (v === '' || v.startsWith('data:image/')));
const HEXC = v => v == null || (typeof v === 'string' && /^#[0-9a-fA-F]{6}$/.test(v));
const VOXOK = d => typeof d.vox === 'string' && d.vox.length >= 4 && d.vox.length <= 8000 && /^([0-9a-f]{3}[0-9a-v])+$/.test(d.vox) && typeof d.pal === 'string' && /^#[0-9a-fA-F]{6}(,#[0-9a-fA-F]{6}){0,31}$/.test(d.pal);
const NICK_RE = /^[A-Za-z0-9][A-Za-z0-9 _.'-]{0,19}$/, NICK_BAD = new Set(['admin', 'administrator', 'owner', 'coowner', 'moderator', 'mod', 'staff', 'support', 'system', 'official', 'roblox', 'retroblox', 'retroblocks']);
function nickOk(n, uid){ if(typeof n !== 'string') return false; if(n === '') return true; if(n !== n.trim() || /  /.test(n) || !NICK_RE.test(n) || badText(n)) return false; if(NICK_BAD.has(n.toLowerCase().replace(/[^a-z]/g, ''))) return false; const other = byLower[n.toLowerCase()]; return !other || other === uid; }
const validItem = d => ['shirt', 'pants', 'hat', 'gear', 'face'].includes(d.type) && (d.type === 'hat' ? ['cap', 'top', 'fedora', 'box', 'vox'].includes(d.kind) : d.type === 'gear' ? ['flag', 'sign', 'vox'].includes(d.kind) : (d.kind == null || d.kind === '')) && (d.kind !== 'vox' || VOXOK(d)) && (d.px == null || typeof d.px === 'boolean') && HEXC(d.c1) && HEXC(d.c2) && ((d.type !== 'gear' && d.type !== 'face') || d.kind === 'vox' || (typeof d.img === 'string' && d.img.length > 0)) && typeof d.name === 'string' && d.name.length >= 2 && d.name.length <= 40 && Number.isInteger(d.price) && d.price >= 0 && d.price <= 1000 && smallImg(d.img);

/* ---- word filter ---- */
const BAD_WORDS = ['fuck','fucker','fucking','shit','shitty','bitch','bastard','asshole','dick','dickhead','cock','pussy','cunt','whore','slut','nigger','nigga','faggot','fag','retard','retarded','rape','rapist','nazi','hitler','porn','sex','sexy','nude','nudes','penis','vagina','boob','boobs','cum','kys'];
const BAD_SUB = BAD_WORDS.filter(w => w.length >= 5);
const LEET = {'0':'o','1':'i','3':'e','4':'a','5':'s','7':'t','@':'a','$':'s','!':'i','+':'t'};
let _cw = {v:-1, list:[], sub:[]};
function customWords(){ const e = S.docs['site/words'], v = e ? e.v : 0; if(_cw.v !== v){ const l = e && e.d && Array.isArray(e.d.list) ? e.d.list.map(w => String(w).toLowerCase().replace(/[01345 7@$!+]/g, c => LEET[c] || c).replace(/[^a-z]/g, '')).filter(w => w.length >= 2).slice(0, 300) : []; _cw = {v, list:l, sub:l.filter(w => w.length >= 5)}; } return _cw; }
function badText(str){
  const t = String(str || '').toLowerCase().replace(/[01345 7@$!+]/g, c => LEET[c] || c).replace(/(.)\1{2,}/g, '$1$1');
  const words = t.split(/[^a-z]+/).filter(Boolean); if(words.some(w => BAD_WORDS.includes(w))) return true;
  const packed = t.replace(/[^a-z]/g, ''); if(BAD_SUB.some(w => packed.includes(w))) return true;
  const cw = customWords(); return words.some(w => cw.list.includes(w)) || cw.sub.some(w => packed.includes(w));
}
const siteDown = () => { const st = S.docs['site/status']; return !!(st && st.d && st.d.mode === 'down' && !(st.d.until && st.d.until < Date.now())); };
const isLocked = uid => { const l = S.docs['locks/' + uid]; return !!(l && l.d && (!l.d.until || l.d.until > Date.now()) && lvl(uid) < 3); };
const isMuted = uid => { const m = S.docs['mutes/' + uid]; return !!(m && m.d && m.d.until > Date.now() && lvl(uid) < 3); };
const SKIP_KEYS = new Set(['img', 'icon', 'bricks', 'state', 'c', 'ids', 'vox', 'pal']);
function docHasBad(v, depth){ depth = depth || 0; if(depth > 3 || v == null) return false; if(typeof v === 'string') return v.length < 3000 && badText(v); if(Array.isArray(v)) return v.slice(0, 40).some(x => docHasBad(x, depth + 1)); if(typeof v === 'object') return Object.keys(v).some(k => !SKIP_KEYS.has(k) && docHasBad(v[k], depth + 1)); return false; }
const FILTERED = new Set(['gsounds', 'messages', 'wall', 'feed', 'groups', 'games', 'items', 'ads', 'profiles', 'names', 'models', 'cplaces']);
function bricksBad(str){ if(typeof str !== 'string') return false; const rows = str.split(';'); for(let i = 0; i < rows.length && i < 2600; i++){ const k = rows[i].indexOf('|'); if(k < 0) continue; let t = ''; try{ t = decodeURIComponent(rows[i].slice(k + 1)); }catch(e){ return true; } const lim = Number(rows[i].split(',')[7]) === 43 ? 2000 : 80; if(t.length > lim || badText(t)) return true; } return false; }
const validEnv = e => e == null || (typeof e === 'object' && !Array.isArray(e) && Object.keys(e).every(k => ({tod:[0, 24], fog:[0, 100], grav:[30, 200], walk:[8, 40], jump:[30, 90], music:[0, 12]})[k] && typeof e[k] === 'number' && e[k] >= ({tod:[0, 24], fog:[0, 100], grav:[30, 200], walk:[8, 40], jump:[30, 90], music:[0, 12]})[k][0] && e[k] <= ({tod:[0, 24], fog:[0, 100], grav:[30, 200], walk:[8, 40], jump:[30, 90], music:[0, 12]})[k][1]));
const ADMINS = new Set((process.env.ADMIN_USERS || '').toLowerCase().split(',').map(x => x.trim()).filter(Boolean));
const isAdmin = uid => !!(S.accounts[uid] && ADMINS.has(S.accounts[uid].lower)); // the owner(s), set with ADMIN_USERS
const devMap = () => { const e = S.docs['blockdev/all']; return (e && e.d && e.d.map) || {}; };
const blockedDev = id => typeof id === 'string' && /^[a-z0-9]{16,40}$/.test(id) && !!devMap()[id];
const devHit = req => blockedDev(req.headers['x-dev']) || blockedDev(req.headers['x-mach']);
function linkDevs(uid, req){ linkDev(uid, req.headers['x-dev']); linkDev(uid, req.headers['x-mach']); }
function linkDev(uid, id){ if(!uid || typeof id !== 'string' || !/^[a-z0-9]{16,40}$/.test(id)) return; const k = 'devs/' + uid, e = S.docs[k], ids = (e && e.d && e.d.ids) || []; if(ids.indexOf(id) < 0){ ids.push(id); S.docs[k] = {d:{ids:ids.slice(-10)}, v:(e ? e.v : 0) + 1}; markDirty(); } }
function blockDevsOf(uid, on){ const e = S.docs['blockdev/all'], map = Object.assign({}, (e && e.d && e.d.map) || {}); if(on){ (((S.docs['devs/' + uid] || {}).d || {}).ids || []).forEach(id => { map[id] = uid; }); } else Object.keys(map).forEach(id => { if(map[id] === uid) delete map[id]; }); S.docs['blockdev/all'] = {d:{map}, v:(e ? e.v : 0) + 1}; markDirty(); }
const ROLE_LVL = {starter:1, mod:2, admin:3, coowner:4, owner:5};
const roleOf = uid => { if(isAdmin(uid)) return 'owner'; const e = S.docs['roles/' + uid], r = e && e.d && e.d.role; return (r === 'starter' || r === 'mod' || r === 'admin' || r === 'coowner') ? r : ''; };
const lvl = uid => ROLE_LVL[roleOf(uid)] || 0;
function syncOwners(){ let ch = false; ADMINS.forEach(l => { const id = byLower[l]; if(!id) return; const k = 'roles/' + id, e = S.docs[k]; if(!e || !e.d || e.d.role !== 'owner'){ S.docs[k] = {d:{uid:id, role:'owner', t:Date.now()}, v:(e ? e.v : 0) + 1}; ch = true; } }); if(ch){ markDirty(); notifyColl('roles'); } }
const blockedPair = (a, b) => !!(S.docs['blocks/' + a + '_' + b] || S.docs['blocks/' + b + '_' + a]);
const REPORT_REASONS = ['inappropriate', 'harassment', 'scam', 'cheating', 'other'];
function allowWrite(uid, p, op, data, old){
  const s = segs(p), col = s[0], id = s[s.length - 1];
  if((siteDown() && lvl(uid) < 3) || isLocked(uid)) return false; // closed: only admins can change anything
  if(col === 'data'){ return s[1] === 'users' && s[2] === uid; }
  if(s.length !== 2) return false;
  if(isAdmin(uid)) return true; // the owner can edit or delete any shared document
  const L = lvl(uid);
  if(L >= 1){
    if(col === 'tagpref') return id === uid && op !== 'delete' && !!data && typeof data.hide === 'boolean';
    if(col === 'mutes') return lvl(id) < L;
    if(col === 'notices' && op !== 'delete') return !old && !!data && typeof data.to === 'string';
    if(col === 'reports' && op === 'delete') return true;
    if(col === 'bans') return L >= 2 && lvl(id) < L;
    if(col === 'locks') return L >= 3 && lvl(id) < L;
    if(col === 'roles' && L >= 3){ const cur = lvl(id), nw = op === 'delete' ? 0 : (data && data.uid === id ? ROLE_LVL[data.role] : 99); return cur < L && cur !== 5 && nw < L && (op === 'delete' || nw >= 1) && !!S.accounts[id]; }
  }
  if((col === 'messages' || col === 'wall' || col === 'feed') && isMuted(uid)) return false;
  const mine = x => x === uid;
  switch(col){
    case 'profiles': return id === uid && (op === 'delete' || !data || data.nick == null || nickOk(data.nick, uid));
    case 'names': return op === 'delete' ? !!old && old.uid === uid : (!old || old.uid === uid) && data && data.uid === uid;
    case 'friends': { if(op === 'delete') return !!old && (old.ids || []).includes(uid); if(!(data && Array.isArray(data.ids) && data.ids.length === 2 && data.ids.includes(uid) && id === data.ids.slice().sort().join('__'))) return false; if(old) return true; const other = data.ids.find(x => x !== uid); return !!S.docs['requests/' + other + '_' + uid] && !blockedPair(uid, other); }
    case 'requests': return op === 'delete' ? !!old && (old.from === uid || old.to === uid) : data && mine(data.from) && id === data.from + '_' + data.to && !blockedPair(data.from, data.to);
    case 'blocks': return op === 'delete' ? !!old && old.by === uid : !old && data && mine(data.by) && typeof data.who === 'string' && data.who !== uid && id === uid + '_' + data.who;
    case 'bans': return isAdmin(uid);
    case 'gsounds': { const g = S.docs['games/' + id]; if(op === 'delete') return !!old && old.owner === uid; return !!data && mine(data.owner) && !!g && g.d.owner === uid && typeof data.name === 'string' && data.name.length <= 60 && typeof data.data === 'string' && data.data.length <= 215000 && /^data:audio\/(mpeg|mp3|ogg|wav|x-wav|webm|mp4|aac|x-m4a);base64,[A-Za-z0-9+\/=]+$/.test(data.data); }
    case 'notices': return op === 'delete' && !!old && old.to === uid;
    case 'gifts': return op !== 'delete' && !!old && !old.claimed && old.to === uid && old.to !== '*' && !!data && data.claimed === true && data.to === old.to && data.from === old.from && data.amt === old.amt && data.item === old.item;
    case 'scores': { if(op === 'delete') return !!old && old.uid === uid; const n = (v, mx) => v == null || (typeof v === 'number' && isFinite(v) && v >= 0 && v <= mx); return !!data && mine(data.uid) && typeof data.gid === 'string' && data.gid.length < 30 && id === data.gid + '_' + uid && n(data.t, 36000) && n(data.s, 1000000) && typeof data.name === 'string'; }
    case 'reports': return isAdmin(uid) ? true : op === 'set' && !old && data && mine(data.by) && typeof data.who === 'string' && data.who !== uid && REPORT_REASONS.includes(data.reason) && String(data.detail || '').length <= 400 && String(data.ctx || '').length <= 80;
    case 'messages': return op === 'delete' ? !!old && (old.from === uid || old.to === uid) : !old && data && mine(data.from) && typeof data.to === 'string' && !blockedPair(uid, data.to);
    case 'trades': return op === 'delete' ? false : old ? (old.from === uid || old.to === uid) && data && data.from === old.from && data.to === old.to : data && mine(data.from) && !blockedPair(data.from, data.to);
    case 'groups': return op === 'delete' ? !!old && (old.owner === uid || isAdmin(uid)) : old ? old.owner === uid : data && mine(data.owner);
    case 'members': { const own = g => { const e = S.docs['groups/' + g]; return !!(e && e.d && e.d.owner === uid); }, rk = x => (x && x.rank) || 'member';
      if(op === 'delete') return !!old && (old.uid === uid || own(old.gid));
      if(old){ if(!data || data.gid !== old.gid || data.uid !== old.uid) return false;
        if(old.uid === uid && rk(data) === rk(old) && typeof data.xp === 'number' && data.xp >= (old.xp || 0) && data.xp <= (old.xp || 0) + 60) return true;
        return own(old.gid) && (data.xp || 0) === (old.xp || 0) && (data.rank === 'officer' || data.rank === 'member'); }
      return !!(data && mine(data.uid) && id === data.gid + '_' + uid && rk(data) === 'member' && (data.xp || 0) === 0); }
    case 'wall': case 'feed': return op === 'delete' ? !!old && (old.uid === uid || isAdmin(uid) || (col === 'wall' && !!old.gid && (((S.docs['groups/' + old.gid] || {}).d || {}).owner === uid || (((S.docs['members/' + old.gid + '_' + uid] || {}).d || {}).rank === 'officer')))) : !old && data && mine(data.uid);
    case 'votes': return data ? mine(data.uid) && id.endsWith('_' + uid) : id.endsWith('_' + uid);
    case 'models': return op === 'delete' ? !!old && old.owner === uid : data && typeof data.name === 'string' && data.name.length >= 3 && data.name.length <= 40 && typeof data.bricks === 'string' && data.bricks.length < 90000 && Number.isInteger(data.n) && data.n >= 1 && data.n <= 600 && typeof data.by === 'string' && data.by.length <= 30 && (old ? old.owner === uid && data.owner === uid : mine(data.owner));
    case 'cplaces': { if(op === 'delete') return !!old && old.owner === uid; const okEds = x => Array.isArray(x) && x.length >= 1 && x.length <= 8 && x.every(i => typeof i === 'string' && S.accounts[i]) && x.includes(data.owner);
      if(!data || typeof data.bricks !== 'string' || data.bricks.length > 150000 || typeof data.name !== 'string' || data.name.length > 40 || !validEnv(data.env) || !okEds(data.eds)) return false;
      if(!old) return mine(data.owner) && data.eds.includes(uid);
      if(data.owner !== old.owner) return false; if(old.owner === uid) return true; return old.eds.includes(uid) && JSON.stringify(data.eds) === JSON.stringify(old.eds); }
    case 'pvers': return op === 'delete' ? !!old && old.owner === uid : data && mine(data.owner) && id.startsWith(uid + '_') && Array.isArray(data.v) && data.v.length <= 10 && data.v.every(x => x && typeof x.b === 'string' && x.b.length < 60000 && Number.isFinite(x.t) && Number.isInteger(x.n));
    case 'games': { if(op === 'delete') return !!old && (old.owner === uid || isAdmin(uid)); if(!(data && validEnv(data.env) && smallImg(data.icon))) return false;
      if(old){ if(lvl(uid) >= 2 && data.owner === old.owner) return true; return old.owner === uid && data.owner === uid && data.approved === old.approved && data.declined === old.declined; }
      return mine(data.owner) && (data.approved === false || lvl(uid) >= 2) && !data.declined; }
    case 'payouts': { if(op === 'delete') return !!old && old.to === uid; if(old) return old.to === uid && data.claimed === true && data.from === old.from && data.to === old.to && data.amt === old.amt && data.gid === old.gid; if(!(data && mine(data.from) && typeof data.to === 'string' && data.to !== uid && typeof data.gid === 'string' && data.amt >= 1 && data.amt <= 3 && !data.claimed && id === data.gid + '_' + uid + '_' + String(data.day || '').slice(0, 12))) return false; return payOk(uid, data); }
    case 'items': return op === 'delete' ? !!old && (old.creator === uid || isAdmin(uid)) : data && validItem(data) && (old ? old.creator === uid && data.creator === uid : mine(data.creator));
    case 'ads': return op === 'delete' ? !!old && (old.owner === uid || isAdmin(uid)) : data && smallImg(data.img) && (old ? old.owner === uid && data.owner === uid : mine(data.owner));
    case 'sales': return op === 'delete' ? !!old && old.seller === uid : old ? old.seller === uid && data && data.seller === old.seller && data.buyer === old.buyer && data.amt === old.amt && data.item === old.item : data && mine(data.buyer) && typeof data.seller === 'string' && Number.isInteger(data.amt) && data.amt >= 0 && data.amt <= 2000;
    default: return false;
  }
}
function visible(uid, coll, id, d){ // per-doc read privacy
  if(coll === 'devs' || coll === 'blockdev') return false;
  if(coll === 'stafflog') return lvl(uid) >= 3;
  if(coll === 'errlog' || coll === 'uerr') return lvl(uid) >= 1;
  if(coll === 'games') return d.approved !== false || d.owner === uid || lvl(uid) >= 2;
  if(coll === 'payouts') return d.to === uid || d.from === uid;
  if(coll === 'gifts') return d.to === '*' || d.to === uid || d.from === uid || isAdmin(uid);
  if(coll === 'messages') return d.from === uid || d.to === uid;
  if(coll === 'trades' || coll === 'requests') return d.from === uid || d.to === uid;
  if(coll === 'sales') return d.seller === uid || d.buyer === uid;
  if(coll === 'blocks') return d.by === uid;
  if(coll === 'reports') return d.by === uid || lvl(uid) >= 1;
  if(coll === 'bans') return lvl(uid) >= 2;
  if(coll === 'locks') return d.uid === uid || lvl(uid) >= 3;
  if(coll === 'mutes') return d.uid === uid || lvl(uid) >= 1;
  if(coll === 'notices') return d.to === uid || lvl(uid) >= 1;
  if(coll === 'pvers') return d.owner === uid;
  if(coll === 'cplaces') return Array.isArray(d.eds) && d.eds.includes(uid);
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
const LOGCOLL = {bans:'ban', mutes:'mute', locks:'close', roles:'rank', notices:'notice', reports:'report', site:'site', gifts:'gift'};
function logStaff(uid, p, op, d){
  try{ const col = p.split('/')[0]; if(!LOGCOLL[col] || lvl(uid) < 1) return; const x = d || {}; const id = Date.now().toString(36) + crypto.randomBytes(2).toString('hex');
    S.docs['stafflog/' + id] = {d:{by:uid, act:LOGCOLL[col], op, target:p.split('/')[1] || '', info:String(x.reason || x.msg || x.m || x.role || x.mode || x.note || '').slice(0, 80), t:Date.now()}, v:1};
    const keys = Object.keys(S.docs).filter(k => k.startsWith('stafflog/')); if(keys.length > 400){ keys.sort((a, b) => S.docs[a].d.t - S.docs[b].d.t).slice(0, keys.length - 400).forEach(k => delete S.docs[k]); }
    notifyColl('stafflog'); }catch(er){}
}
function writeDoc(uid, op, p, data){
  if(!validPath(p)) return {code:'invalid_argument'};
  const e = S.docs[p], old = e ? e.d : null;
  if(op !== 'delete' && FILTERED.has(p.split('/')[0]) && data && (docHasBad(data) || bricksBad(data.bricks))) return {code:'content_blocked'};
  if(op === 'delete'){ if(!e) return {ok:true}; if(!allowWrite(uid, p, 'delete', null, old)) return {code:'permission_denied'}; delete S.docs[p]; if(p.startsWith('locks/')){ try{ blockDevsOf(p.slice(6), false); }catch(e){} } if(p.startsWith('games/')) delete S.docs['gsounds/' + p.slice(6)]; }
  else {
    if(!data || typeof data !== 'object' || Array.isArray(data)) return {code:'invalid_argument'};
    const next = op === 'update' ? Object.assign({}, old || {}, data) : data;
    if(JSON.stringify(next).length > MAXDOC) return {code:'invalid_argument'};
    if(!allowWrite(uid, p, op, next, old)) return {code:'permission_denied'};
    S.docs[p] = {d:next, v:(e ? e.v : 0) + 1};
    if(p.startsWith('locks/')){ try{ blockDevsOf(p.slice(6), !!(next && next.forever)); }catch(e){} }
    if(p.startsWith('locks/') && op !== 'delete') kickUser(p.slice(6), 'lock');
    if(p.startsWith('bans/')) kickUser(p.slice(5), 'ban', {reason:String((next && next.reason) || '').slice(0, 120)});
    if(p.startsWith('reports/')) console.log('REPORT', JSON.stringify(next));
  }
  logStaff(uid, p, op, op === 'delete' ? old : S.docs[p] && S.docs[p].d);
  markDirty(); const s = segs(p); notifyColl(s.slice(0, -1).join('/')); return {ok:true};
}

/* ---------------- websocket (RFC 6455, no deps) ---------------- */
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op, payload){
  const len = payload.length; let h;
  if(len < 126){ h = Buffer.alloc(2); h[1] = len; } else if(len < 65536){ h = Buffer.alloc(4); h[1] = 126; h.writeUInt16BE(len, 2); } else { h = Buffer.alloc(10); h[1] = 127; h.writeBigUInt64BE(BigInt(len), 2); }
  h[0] = 0x80 | op; return Buffer.concat([h, payload]);
}
function kickUser(uid, why, extra){ conns.forEach(c => { if(c.uid === uid){ try{ send(c, Object.assign({t:'kick', why}, extra || {})); }catch(e){} setTimeout(() => { try{ c.socket.destroy(); }catch(e){} }, 500); } }); }
function send(conn, obj){ if(conn.dead) return; if(conn.ns && typeof obj.room === 'string' && obj.room.endsWith(conn.ns)) obj = Object.assign({}, obj, {room:obj.room.slice(0, -conn.ns.length)}); try{ conn.socket.write(frame(1, Buffer.from(JSON.stringify(obj)))); }catch(e){} }
const conns = new Set();
const rooms = {}; // name -> Map peer -> {conn, by, p}
let peerSeq = 0;
function leaveRoom(conn, name, peer){
  const r = rooms[name]; if(!r || !r.has(peer)) return; r.delete(peer); conn.peers.delete(name + '\u0000' + peer);
  r.forEach(m => send(m.conn, {t:'left', room:name, peer})); if(!r.size) delete rooms[name];
}
function touchOn(uid){ const a = S.accounts[uid]; if(a){ a.lastOn = Date.now(); markDirty(); } }
function cleanup(conn){
  if(conn.dead) return; conn.dead = true; conns.delete(conn); if(!conn.ro) touchOn(conn.uid);
  subs.forEach(s => { if(s.conn === conn) subs.delete(s); });
  [...conn.peers].forEach(k => { const [name, peer] = k.split('\u0000'); leaveRoom(conn, name, peer); conn.peers.delete(k); });
  try{ conn.socket.destroy(); }catch(e){}
}
const ROOM_RE = /^[a-z0-9_.-]{0,48}$/, ROOM_RE_NS = /^[a-z0-9_.-]{0,64}$/;
function handle(conn, m){
  const uid = conn.uid; if(!m || typeof m !== 'object') return;
  const now = Date.now(); if(now - conn.win > 1000){ conn.win = now; conn.cnt = 0; } if(++conn.cnt > 150) return;
  const reply = (ok, extra) => { if(m.i != null) send(conn, Object.assign({i:m.i, ok}, extra)); };
  if(conn.ns && typeof m.room === 'string' && ['join','pres','emit','leave'].includes(m.op)){ if(m.op === 'join' && !ROOM_RE.test(m.room)) return reply(false, {code:'invalid_argument'}); m.room += conn.ns; }
  if(conn.ro && ['set','update','delete','add','acquire'].includes(m.op)) return reply(false, {code:'read_only'});
  switch(m.op){
    case 'get': { if(!validPath(m.path) || !allowRead(uid, m.path.split('/').slice(0, -1).join('/'))) return reply(false, {code:'permission_denied'}); const e = S.docs[m.path]; if(e && !visible(uid, segs(m.path)[0], '', e.d)) return reply(true, {exists:false}); return reply(true, {exists:!!e, d:e ? e.d : null}); }
    case 'set': case 'update': case 'delete': { const r = writeDoc(uid, m.op, m.path, m.data); return reply(!!r.ok, r.code ? {code:r.code} : {}); }
    case 'add': { const id = Date.now().toString(36) + crypto.randomBytes(3).toString('hex'); if(typeof m.coll !== 'string') return reply(false, {code:'invalid_argument'}); const r = writeDoc(uid, 'set', m.coll + '/' + id, m.data); return reply(!!r.ok, r.code ? {code:r.code} : {id}); }
    case 'acquire': { const k = m.path, l = leases[k], t = Date.now(); if(l && l.exp > t && l.holder !== uid) return reply(true, {acquired:false}); leases[k] = {holder:uid, exp:t + Math.min(Math.max(+m.ttl || 5000, 1000), 600000)}; return reply(true, {acquired:true}); }
    case 'sub': { if(typeof m.coll !== 'string' || !validPath(m.coll) || !allowRead(uid, m.coll)) return; if(conn.nsub > 80) return; conn.nsub++; const sub = {conn, sid:m.sid, coll:m.coll, where:Array.isArray(m.where) ? m.where.slice(0, 5) : [], order:m.order || null, limit:Math.min(+m.limit || 0, 1000), sent:new Map(), initDone:false}; subs.add(sub); pushSub(sub); return; }
    case 'unsub': { subs.forEach(s => { if(s.conn === conn && s.sid === m.sid){ subs.delete(s); conn.nsub--; } }); return; }
    case 'join': {
      const name = String(m.room || ''); if(!(conn.ns ? ROOM_RE_NS : ROOM_RE).test(name) || conn.peers.size > 6) return reply(false, {code:'invalid_argument'});
      if((siteDown() && !isAdmin(uid)) || isLocked(uid)) return reply(false, {code:'maintenance'});
      if(name.charAt(0) === 'g'){ for(const c of conns){ if(c !== conn && c.uid === uid && !c.dead && c.socket && !c.socket.destroyed && [...c.peers].some(k => k.charAt(0) === 'g')) return reply(false, {code:'already_in_game'}); } }
      const peer = 'p' + (++peerSeq).toString(36), r = rooms[name] = rooms[name] || new Map();
      const existing = []; r.forEach((mm, k) => existing.push({peer:k, by:mm.by, p:mm.p}));
      r.set(peer, {conn, by:uid, p:{}}); conn.peers.add(name + '\u0000' + peer);
      reply(true, {peer, peers:existing}); r.forEach((mm, k) => { if(k !== peer) send(mm.conn, {t:'peer', room:name, peer, by:uid, p:{}}); }); return;
    }
    case 'pres': { const r = rooms[m.room], me = r && r.get(m.peer); if(!me || me.conn !== conn || !m.patch || typeof m.patch !== 'object') return; const merged = Object.assign({}, me.p, m.patch); if(JSON.stringify(merged).length > 4000) return; Object.keys(merged).forEach(k => { if(merged[k] === null) delete merged[k]; }); me.p = merged; r.forEach((mm, k) => { if(k !== m.peer) send(mm.conn, {t:'peer', room:m.room, peer:m.peer, by:uid, p:merged}); }); return; }
    case 'emit': { const r = rooms[m.room], me = r && r.get(m.peer); if(!me || me.conn !== conn || typeof m.topic !== 'string' || m.topic.length > 40) return; if(JSON.stringify(m.data || null).length > 2000) return; if((m.topic === 'chat' || m.topic === 'dm') && isMuted(uid)) return; if(m.topic === 'chat' && m.data && typeof m.data.t === 'string'){ const ac = S.accounts[uid]; CHATLOG.push({t:Date.now(), room:String(m.room || ''), name:ac ? ac.name : '?', text:m.data.t.slice(0, 200)}); if(CHATLOG.length > 500) CHATLOG.shift(); } const to = m.topic === 'dm' && m.data && m.data.to; r.forEach((mm, k) => { if(k === m.peer) return; if(to && mm.by !== to) return; send(mm.conn, {t:'ev', room:m.room, peer:m.peer, by:uid, topic:m.topic, data:m.data}); }); return; }
    case 'leave': { leaveRoom(conn, String(m.room || ''), m.peer); return; }
  }
}
function onUpgrade(req, socket){
  const u0 = userOf(req), u = u0 && !u0.must ? u0 : null; const origin = req.headers.origin;
  const ro = /[?&]ro=1\b/.test(req.url), vm = /[?&]v=(\d{1,3})\b/.exec(req.url);
  if(!u || req.url.split('?')[0] !== '/ws' || (origin && new URL(origin).host !== req.headers.host)){ socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n'); return socket.destroy(); }
  const key = req.headers['sec-websocket-key']; if(!key){ return socket.destroy(); }
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + crypto.createHash('sha1').update(key + GUID).digest('base64') + '\r\n\r\n');
  socket.setNoDelay(true);
  const conn = {socket, uid:u.id, ro, ns:ro && vm ? '.mv' + vm[1] : '', dead:false, peers:new Set(), nsub:0, win:0, cnt:0}; conns.add(conn); if(!ro) touchOn(u.id);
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
const MIME = {'.html':'text/html; charset=utf-8', '.js':'text/javascript', '.png':'image/png', '.webmanifest':'application/manifest+json', '.json':'application/json', '.svg':'image/svg+xml', '.mp3':'audio/mpeg', '.ico':'image/x-icon'};
const APP = () => fs.readFileSync(path.join(PUB, 'app.html'), 'utf8');
function json(res, code, obj){ res.writeHead(code, {'Content-Type':'application/json', 'Cache-Control':'no-store'}); res.end(JSON.stringify(obj)); }
function body(req, cb){ let b = ''; req.on('data', c => { b += c; if(b.length > 10000) req.destroy(); }); req.on('end', () => { try{ cb(JSON.parse(b || '{}')); }catch(e){ cb(null); } }); }
function deleteAccount(a){
  Object.keys(S.docs).forEach(k => { if(k.startsWith('data/users/' + a.id + '/') || k === 'profiles/' + a.id || k === 'names/' + a.lower) delete S.docs[k]; });
  Object.keys(S.sessions).forEach(t => { if(S.sessions[t].uid === a.id) delete S.sessions[t]; });
  kickUser(a.id, 'logout'); delete S.accounts[a.id]; delete byLower[a.lower]; markDirty(); ['profiles', 'names'].forEach(notifyColl);
}
function pruneGuests(){ const now = Date.now(); Object.keys(S.accounts).forEach(id => { const a = S.accounts[id]; if(a && a.guest && !Object.keys(S.sessions).some(t => S.sessions[t].uid === id && S.sessions[t].exp > now)) deleteAccount(a); }); }
function machinePage(){
  let v = []; try{ v = JSON.parse(fs.readFileSync(path.join(__dirname, 'machine', 'versions.json'), 'utf8')); }catch(e){}
  const esc = t => String(t).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  const rows = v.slice().reverse().map(x => '<a class="row" href="/machine/v' + x.n + '/"><span class="n">Version ' + x.n + '</span><span class="t">' + esc(x.title) + '</span><span class="d">' + esc(x.date) + '</span></a>').join('');
  return '<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>The Machine - Retro Blox</title><style>'
   + 'body{margin:0;background:#16181d;color:#eee;font:15px Arial,Helvetica,sans-serif}.w{max-width:820px;margin:0 auto;padding:20px 16px 60px}h1{margin:6px 0;font-size:34px;letter-spacing:1px}'
   + 'p{color:#aab;line-height:1.5}.top{display:flex;gap:12px;align-items:center;flex-wrap:wrap}.back,.now{display:inline-block;background:#00a2ff;color:#fff;padding:8px 14px;border-radius:3px;text-decoration:none;font-weight:bold}.now{background:#2e8b3d}'
   + '.row{display:flex;gap:12px;align-items:center;background:#22252c;border:1px solid #343842;border-left:4px solid #f5cd30;margin:8px 0;padding:11px 14px;color:#eee;text-decoration:none;border-radius:3px}.row:hover{background:#2b2f38}'
   + '.n{font-weight:bold;color:#f5cd30;min-width:84px}.t{flex:1;min-width:0}.d{color:#8a92a3;font-size:13px;white-space:nowrap}@media(max-width:520px){.row{flex-wrap:wrap}.d{width:100%}}'
   + '</style></head><body><div class="w"><div class="top"><a class="back" href="/">&larr; Back to Retro Blox</a><a class="now" href="/">Play the newest version</a></div><h1>The Machine</h1>'
   + '<p>Travel back to every version of Retro Blox, from the very first one to today. Pick one to look around. You can play with other people who are in the same old version, but nothing you do in them is saved. Your account and items are never touched.</p>' + rows + '</div></body></html>';
}

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0], ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  res.setHeader('X-Content-Type-Options', 'nosniff'); res.setHeader('Referrer-Policy', 'same-origin');
  if(req.method === 'POST' && /^\/api\/(login|signup|guest)$/.test(url) && devHit(req)) return json(res, 403, {error:'Retro Blox has been closed on this device.', closed:true});
  if(req.method === 'GET' && url === '/api/devcheck') return json(res, 200, {blocked:devHit(req)});
  if(req.method === 'POST' && url === '/api/device'){ const a = userOf(req); if(!a) return json(res, 401, {}); if(devHit(req) && lvl(a.id) < 3) return json(res, 403, {blocked:true}); linkDevs(a.id, req); return json(res, 200, {ok:true}); }
  if(req.method === 'POST' && url === '/api/signup'){ return body(req, b => {
    if(!b || throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
    const name = String(b.username || '').trim(), pw = String(b.password || '');
    if(!NAME_RE.test(name)) return json(res, 400, {error:'Usernames are 3 to 20 characters: letters, numbers and underscores.'});
    if(badText(name)) return json(res, 400, {error:'That username is not allowed. Please choose another.'});
    if(pw.length < 6 || pw.length > 100) return json(res, 400, {error:'Your password must be at least 6 characters.'});
    if(pw.toLowerCase() === name.toLowerCase()) return json(res, 400, {error:'Your password cannot be the same as your username.'});
    if(byLower[name.toLowerCase()]) return json(res, 409, {error:'That username is already taken.'});
    const salt = crypto.randomBytes(16).toString('hex'), a = {id:newId(), name, lower:name.toLowerCase(), salt, hash:hashPw(pw, salt), created:Date.now()};
    S.accounts[a.id] = a; byLower[a.lower] = a.id; markDirty(); startSession(res, a.id, req); json(res, 200, {ok:true});
  }); }
  if(req.method === 'POST' && url === '/api/guest'){ return body(req, b => {
    if(!b || throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
    const gender = b.gender === 'girl' ? 'girl' : 'boy'; let name = '', n = 0;
    do{ name = 'Guest' + (1000 + crypto.randomInt(0, 99000)); }while(byLower[name.toLowerCase()] && ++n < 50);
    if(byLower[name.toLowerCase()]) return json(res, 503, {error:'Please try again.'});
    const salt = crypto.randomBytes(16).toString('hex'), a = {id:newId(), name, lower:name.toLowerCase(), salt, hash:hashPw(crypto.randomBytes(24).toString('hex'), salt), created:Date.now(), guest:true, gender};
    S.accounts[a.id] = a; byLower[a.lower] = a.id; markDirty(); startSession(res, a.id, req, 60); json(res, 200, {ok:true});
  }); }
  if(req.method === 'POST' && url === '/api/guest/save'){ const a = userOf(req); if(!a || !a.guest) return json(res, 401, {error:'This is not a guest account.'}); return body(req, b => {
    if(!b || throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
    const name = String(b.username || '').trim(), pw = String(b.password || '');
    if(!NAME_RE.test(name)) return json(res, 400, {error:'Usernames are 3 to 20 characters: letters, numbers and underscores.'});
    if(badText(name) || /^guest\d*$/i.test(name)) return json(res, 400, {error:'That username is not allowed. Please choose another.'});
    if(pw.length < 6 || pw.length > 100) return json(res, 400, {error:'Your password must be at least 6 characters.'});
    if(pw.toLowerCase() === name.toLowerCase()) return json(res, 400, {error:'Your password cannot be the same as your username.'});
    if(byLower[name.toLowerCase()] || S.docs['names/' + name.toLowerCase()]) return json(res, 409, {error:'That username is already taken.'});
    const old = a.lower; delete byLower[old]; delete S.docs['names/' + old];
    a.name = name; a.lower = name.toLowerCase(); a.salt = crypto.randomBytes(16).toString('hex'); a.hash = hashPw(pw, a.salt); delete a.guest; byLower[a.lower] = a.id;
    S.docs['names/' + a.lower] = {d:{uid:a.id, t:Date.now()}, v:1};
    ['profiles/' + a.id, 'data/users/' + a.id + '/state'].forEach(k => { const e = S.docs[k]; if(e && e.d){ e.d.name = name; if('nameLower' in e.d) e.d.nameLower = a.lower; e.v = (e.v || 0) + 1; } });
    Object.keys(S.sessions).forEach(t => { if(S.sessions[t].uid === a.id) S.sessions[t].exp = Date.now() + 180 * 86400000; });
    markDirty(); ['profiles', 'names'].forEach(notifyColl); json(res, 200, {ok:true, name});
  }); }
  if(req.method === 'GET' && url === '/api/admin/chat'){ const a = userOf(req); if(!a || lvl(a.id) < 1) return json(res, 403, {}); return json(res, 200, {log:CHATLOG.slice(-200)}); }
  if(req.method === 'GET' && url === '/api/admin/stats'){ const a = userOf(req); if(!a || lvl(a.id) < 3) return json(res, 403, {});
    const online = new Set(); conns.forEach(c => { if(c.uid && !c.dead) online.add(c.uid); });
    const accs = Object.values(S.accounts), day = 864e5, now = Date.now(), days = [];
    for(let i = 6; i >= 0; i--){ const st = new Date(now - i * day); st.setHours(0, 0, 0, 0); const t0 = st.getTime(); days.push({d:t0, n:accs.filter(x => x.created >= t0 && x.created < t0 + day).length}); }
    const plays = {}; Object.keys(S.docs).forEach(k => { if(k.startsWith('profiles/')){ const v = (S.docs[k].d || {}).visits; if(v && typeof v === 'object') Object.keys(v).forEach(g => { plays[g] = (plays[g] || 0) + (+v[g] || 0); }); } });
    const top = Object.keys(plays).map(g => ({g, n:plays[g], t:((S.docs['games/' + g] || {}).d || {}).title || ''})).sort((x, y) => y.n - x.n).slice(0, 8);
    const cnt = pre => Object.keys(S.docs).filter(k => k.startsWith(pre)).length;
    return json(res, 200, {online:online.size, conns:conns.size, accounts:accs.length, days, top, bans:cnt('bans/'), locks:Object.keys(S.docs).filter(k => k.startsWith('locks/') && isLocked(k.slice(6))).length, reports:cnt('reports/'), games:cnt('games/')}); }
  if(req.method === 'POST' && url === '/api/clienterr'){ return body(req, b => { global.__errN = (global.__errN || 0) + 1; if(global.__errN < 200) console.log('CLIENTERR', JSON.stringify(b || {}).slice(0, 1800)); json(res, 200, {}); }); }
  if(req.method === 'POST' && url === '/api/login'){ return body(req, b => {
    if(!b || throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
    const a = S.accounts[byLower[String(b.username || '').trim().toLowerCase()]], pw = String(b.password || '');
    if(!a || !crypto.timingSafeEqual(Buffer.from(hashPw(pw, a.salt), 'hex'), Buffer.from(a.hash, 'hex'))) return json(res, 401, {error:'Incorrect username or password.'});
    if(banOf(a.id)){ const bd = S.docs['bans/' + a.id].d || {}, rs = String(bd.reason || '').slice(0, 120); return json(res, 403, {error:'This account has been banned' + (bd.until ? untilTxt(bd.until) : ' forever') + '.' + (rs ? ' Reason: ' + rs : '')}); }
    startSession(res, a.id, req); json(res, 200, {ok:true, must:!!a.must});
  }); }
  if(req.method === 'POST' && url === '/api/recovery'){ const a = userOf(req); if(!a || a.guest) return json(res, 401, {error:'Please log in first.'}); return body(req, b => { if(!b || throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'}); if(!crypto.timingSafeEqual(Buffer.from(hashPw(String(b.password || ''), a.salt), 'hex'), Buffer.from(a.hash, 'hex'))) return json(res, 401, {error:'Incorrect password.'}); json(res, 200, {ok:true, recovery:mkRecovery(a)}); }); }
  if(req.method === 'POST' && url === '/api/reset'){ return body(req, b => {
    if(!b || throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
    const a = S.accounts[byLower[String(b.username || '').trim().toLowerCase()]], pw = String(b.password || ''), code = normRec(b.code), bad = {error:'That username and recovery code do not match.'};
    if(!a || a.guest || !a.rhash || code.length !== 12) return json(res, 401, bad);
    if(a.rlock && a.rlock > Date.now()) return json(res, 429, {error:'Too many wrong codes. Try again later.'});
    if(!crypto.timingSafeEqual(Buffer.from(hashPw(code, a.rsalt), 'hex'), Buffer.from(a.rhash, 'hex'))){ a.rfail = (a.rfail || 0) + 1; if(a.rfail >= 8){ a.rlock = Date.now() + 3600000; a.rfail = 0; } markDirty(); return json(res, 401, bad); }
    if(pw.length < 6 || pw.length > 100) return json(res, 400, {error:'Your new password must be at least 6 characters.'});
    if(pw.toLowerCase() === a.lower) return json(res, 400, {error:'Your password cannot be the same as your username.'});
    if(banOf(a.id)) return json(res, 403, {error:'This account has been banned.'});
    a.salt = crypto.randomBytes(16).toString('hex'); a.hash = hashPw(pw, a.salt); a.must = false; a.rlock = 0;
    Object.keys(S.sessions).forEach(t => { if(S.sessions[t].uid === a.id) delete S.sessions[t]; });
    const rec = mkRecovery(a); markDirty(); startSession(res, a.id, req); json(res, 200, {ok:true, recovery:rec});
  }); }
  if(req.method === 'POST' && url === '/api/changepw'){ const a = userOf(req); if(!a || !a.must) return json(res, 401, {error:'Please log in again.'}); return body(req, b => {
    const pw = String((b && b.password) || ''); if(throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
    if(pw.length < 6 || pw.length > 100) return json(res, 400, {error:'Your password must be at least 6 characters.'});
    if(pw.toLowerCase() === a.name.toLowerCase()) return json(res, 400, {error:'Your password cannot be the same as your username.'});
    a.salt = crypto.randomBytes(16).toString('hex'); a.hash = hashPw(pw, a.salt); delete a.must; markDirty(); json(res, 200, {ok:true});
  }); }
  if(req.method === 'POST' && url === '/api/admin/fakeerr'){ const ad = userOf(req); if(!ad || lvl(ad.id) < 4) return json(res, 403, {error:'Only the owner and co-owners can make fake error codes.'}); return body(req, b => {
    if(!b) return json(res, 400, {error:'Bad request.'});
    const msg = String(b.msg || '').replace(/\s+/g, ' ').trim().slice(0, 200); if(msg.length < 3) return json(res, 400, {error:'Type the error message first.'});
    let code = String(b.code || '').trim().toUpperCase(); if(!code) code = 'E' + (1000 + crypto.randomInt(0, 9000)); if(!/^E\d{4}$/.test(code)) return json(res, 400, {error:'A code looks like E1234 (the letter E and 4 numbers).'});
    const k = 'errlog/' + code, e = S.docs[k], now = Date.now();
    S.docs[k] = {d:{code, msg, n:(e ? e.d.n : 0) + 1, first:(e && e.d.first) || now, last:now, who:ad.name, page:'', fk:1}, v:(e ? e.v : 0) + 1}; markDirty(); notifyColl('errlog');
    let sent = 0; const to = String(b.to || '').trim().toLowerCase(); if(to){ const a = S.accounts[byLower[to]]; if(!a) return json(res, 404, {error:'No player with that username.'}); conns.forEach(c => { if(c.uid === a.id){ send(c, {t:'fakeerr', code, msg}); sent++; } }); }
    json(res, 200, {ok:true, code, sent}); }); }
  if(req.method === 'POST' && url === '/api/errlog'){ return body(req, b => {
    if(!b || throttled(ip + 'e')) return json(res, 200, {ok:true});
    const code = String(b.code || ''), msg = String(b.msg || '').replace(/\s+/g, ' ').trim().slice(0, 200); if(!/^E\d{4}$/.test(code) || !msg) return json(res, 200, {ok:true});
    const k = 'errlog/' + code, e = S.docs[k], u = userOf(req), now = Date.now();
    if(u && !u.guest){ const uk = 'uerr/' + u.id, ue = S.docs[uk], lst = ((ue && ue.d.list) || []).filter(x => !(x.code === code && now - x.t < 60000)); lst.unshift({code, msg, t:now}); S.docs[uk] = {d:{list:lst.slice(0, 25)}, v:(ue ? ue.v : 0) + 1}; }
    S.docs[k] = {d:{code, msg, n:((e && e.d.n) || 0) + 1, first:(e && e.d.first) || now, last:now, who:u ? u.name : '', page:String(b.page || '').slice(0, 40)}, v:(e ? e.v : 0) + 1};
    const keys = Object.keys(S.docs).filter(x => x.startsWith('errlog/')); if(keys.length > 500){ keys.sort((x, y) => S.docs[x].d.last - S.docs[y].d.last).slice(0, keys.length - 500).forEach(x => delete S.docs[x]); }
    markDirty(); notifyColl('errlog'); json(res, 200, {ok:true}); }); }
  if(req.method === 'GET' && (url === '/api/errcheck' || url.startsWith('/api/errcheck?'))){ const u = userOf(req); if(!u || lvl(u.id) < 1) return json(res, 403, {error:'Mods only.'});
    const q = decodeURIComponent((req.url.split('code=')[1] || '').split('&')[0]).trim().toUpperCase(), all = Object.keys(S.docs).filter(x => x.startsWith('errlog/')).map(x => S.docs[x].d);
    const own = lvl(u.id) >= 4, strip = x => own ? x : Object.assign({}, x, {fk:undefined}, x.fk ? {who:''} : {});
    if(q){ const r = all.find(x => x.code === q); return r ? json(res, 200, {found:true, err:strip(r)}) : json(res, 200, {found:false}); }
    return json(res, 200, {list:all.sort((x, y) => y.last - x.last).slice(0, 40).map(strip)}); }
  if(req.method === 'GET' && url === '/api/admin/playercheck'){ const u = userOf(req); if(!u || lvl(u.id) < 1) return json(res, 403, {error:'Mods only.'});
    const nm = decodeURIComponent((req.url.split('name=')[1] || '').split('&')[0]).trim().toLowerCase(), a = S.accounts[byLower[nm]]; if(!a) return json(res, 404, {error:'No player with that username.'});
    const now = Date.now(), docs = k => Object.keys(S.docs).filter(x => x.startsWith(k)).map(x => S.docs[x].d), nameOf = id => (S.accounts[id] || {}).name || 'Unknown';
    const rep = docs('reports/'), about = rep.filter(r => r.who === a.id).sort((x, y) => y.t - x.t).slice(0, 15).map(r => ({by:nameOf(r.by), reason:r.reason, detail:String(r.detail || '').slice(0, 200), ctx:r.ctx, t:r.t})), byMe = rep.filter(r => r.by === a.id).length;
    const ban = banOf(a.id), lk = S.docs['locks/' + a.id], mu = S.docs['mutes/' + a.id], ue = S.docs['uerr/' + a.id];
    return json(res, 200, {name:a.name, guest:!!a.guest, created:a.created || 0, role:roleOf(a.id) || '', online:[...conns].some(c => c.uid === a.id), lastOn:lvl(u.id) >= 3 ? (a.lastOn || 0) : undefined, banned:ban ? {reason:String(ban.d.reason || ''), until:ban.d.until || 0} : null, locked:isLocked(a.id), muted:isMuted(a.id), hasEmail:!!a.email, errors:(ue && ue.d.list) || [], reports:about, reportsMade:byMe}); }
  if(req.method === 'GET' && url === '/api/me/code'){ const a = userOf(req); if(!a || a.guest || a.must) return json(res, 401, {}); if(!a.rcode && !a.rhash) mkRecovery(a); return json(res, 200, {code:a.rcode || '', old:!a.rcode && !!a.rhash}); }
  if(req.method === 'GET' && url === '/api/me/email'){ const a = userOf(req); if(!a) return json(res, 401, {}); return json(res, 200, {email:a.email || '', code:!!a.rhash}); }
  if(req.method === 'POST' && url === '/api/email'){ const a = userOf(req); if(!a || a.guest || a.must) return json(res, 401, {error:'Please log in with a full account first.'}); return body(req, b => {
    if(!b || throttled(ip)) return json(res, 429, {error:'Too many tries. Wait a few minutes.'});
    if(hashPw(String(b.password || ''), a.salt) !== a.hash) return json(res, 400, {error:'That password is not right.'});
    const em = String(b.email || '').trim().toLowerCase(); if(em && (em.length > 100 || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(em))) return json(res, 400, {error:'That does not look like an email address.'});
    if(em) a.email = em; else delete a.email; markDirty(); json(res, 200, {ok:true, email:a.email || ''});
  }); }
  if(req.method === 'POST' && url === '/api/admin/byemail'){ const ad = userOf(req); if(!ad || lvl(ad.id) < 3) return json(res, 403, {error:'Admins only.'}); return body(req, b => {
    const em = String((b && b.email) || '').trim().toLowerCase(), un = String((b && b.username) || '').trim().toLowerCase();
    if(em){ const names = Object.keys(S.accounts).map(k => S.accounts[k]).filter(x => x && x.email === em).map(x => x.name); return json(res, 200, {names}); }
    const a = S.accounts[byLower[un]]; if(!a) return json(res, 404, {error:'No player with that username.'}); json(res, 200, {name:a.name, email:a.email || ''});
  }); }
  if(req.method === 'POST' && (url === '/api/admin/reset' || url === '/api/admin/logoutall')){ const ad = userOf(req); if(!ad || lvl(ad.id) < 3) return json(res, 403, {error:'Admins only.'}); return body(req, b => {
    const a = S.accounts[byLower[String((b && b.username) || '').trim().toLowerCase()]]; if(!a) return json(res, 404, {error:'No player with that username.'});
    if(lvl(a.id) >= lvl(ad.id) && a.id !== ad.id) return json(res, 400, {error:'You cannot do that to someone of the same or higher rank.'});
    Object.keys(S.sessions).forEach(t => { if(S.sessions[t].uid === a.id) delete S.sessions[t]; });
    kickUser(a.id, 'logout');
    if(url === '/api/admin/logoutall'){ markDirty(); return json(res, 200, {ok:true, name:a.name}); }
    if(a.guest) return json(res, 400, {error:'Guests have no password to reset.'});
    const AL = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnpqrstuvwxyz23456789'; let temp = ''; for(let i = 0; i < 10; i++) temp += AL[crypto.randomInt(0, AL.length)];
    a.salt = crypto.randomBytes(16).toString('hex'); a.hash = hashPw(temp, a.salt); a.must = true; markDirty(); console.log('admin password reset for', a.name); json(res, 200, {ok:true, name:a.name, temp});
  }); }
  if(req.method === 'POST' && url === '/api/acct/save'){ const a = userOf(req); if(!a) return json(res, 401, {}); const t = newToken(); S.sessions[t] = {uid:a.id, exp:Date.now() + 180 * 86400000}; markDirty(); return json(res, 200, {name:a.name, token:t}); }
  if(req.method === 'POST' && url === '/api/acct/switch'){ return body(req, b => {
    const t = String((b && b.token) || ''), ss = S.sessions[t], a = ss && ss.exp > Date.now() && !banOf(ss.uid) && S.accounts[ss.uid];
    if(!a) return json(res, 401, {error:'That saved login expired. Please log in again.'});
    const secure = (req.headers['x-forwarded-proto'] || '').includes('https') ? '; Secure' : '';
    res.setHeader('Set-Cookie', 'bp3=' + t + '; Path=/; HttpOnly; SameSite=Lax; Max-Age=' + 180 * 86400 + secure); json(res, 200, {ok:true, name:a.name});
  }); }
  if(req.method === 'POST' && url === '/api/acct/leave'){ res.setHeader('Set-Cookie', 'bp3=; Path=/; Max-Age=0'); return json(res, 200, {ok:true}); }
  if(req.method === 'POST' && url === '/api/acct/revoke'){ return body(req, b => { const t = String((b && b.token) || ''); if(S.sessions[t]){ delete S.sessions[t]; markDirty(); } json(res, 200, {ok:true}); }); }
  if(req.method === 'POST' && url === '/api/logout'){ const t = cookieOf(req, 'bp3'); if(t){ delete S.sessions[t]; markDirty(); } res.setHeader('Set-Cookie', 'bp3=; Path=/; Max-Age=0'); return json(res, 200, {ok:true}); }
  if(req.method === 'POST' && url === '/api/delete'){ const a = userOf(req); if(!a) return json(res, 401, {}); deleteAccount(a); res.setHeader('Set-Cookie', 'bp3=; Path=/; Max-Age=0'); return json(res, 200, {ok:true}); }
  if(req.method === 'POST' && url === '/api/profiles'){ const a = userOf(req); if(!a) return json(res, 401, {}); return body(req, b => { const o = {}; ((b && b.ids) || []).slice(0, 64).forEach(i => { const x = S.accounts[i]; if(x) o[i] = {name:x.name}; }); json(res, 200, o); }); }
  if(req.method === 'GET' && url === '/healthz') return json(res, 200, {ok:true});
  if(req.method !== 'GET' && req.method !== 'HEAD'){ res.writeHead(405); return res.end(); }

  if(url === '/machine' || url === '/machine/'){
    const u = userOf(req); if(!u || u.must){ res.writeHead(302, {Location:'/'}); return res.end(); }
    res.writeHead(200, {'Content-Type':MIME['.html'], 'Cache-Control':'no-store'}); return res.end(machinePage());
  }
  { const mm = /^\/machine\/v(\d+)\/?$/.exec(url);
    if(mm){
      const u = userOf(req); if(!u || u.must){ res.writeHead(302, {Location:'/'}); return res.end(); }
      let html; try{ html = zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'machine', 'v' + (+mm[1]) + '.html.gz'))).toString('utf8'); }catch(e){ res.writeHead(404); return res.end('Not found'); }
      const me = JSON.stringify({id:u.id, name:u.name, admin:false, role:'', lvl:0, guest:!!u.guest, gender:u.gender || ''}).replace(/</g, '\\u003c');
      html = html.replace('/*ME*/', me).replace('<script src="/shim.js"></script>', '<script>window.__MACHINE=' + (+mm[1]) + ';</script><script src="/shim.js"></script>');
      html = html.replace(/<body[^>]*>/, m => m + '<div style="position:fixed;left:0;right:0;bottom:0;z-index:99999;background:#1b1b1f;color:#fff;font:13px Arial,sans-serif;padding:7px 12px;display:flex;gap:10px;align-items:center;border-top:2px solid #f5cd30"><b style="color:#f5cd30">The Machine</b> <span>Old version ' + (+mm[1]) + '. Multiplayer works here with other people who are in this same old version. Nothing you do here is saved.</span><a href="/machine" style="margin-left:auto;color:#f5cd30;font-weight:bold">Back to The Machine</a></div>');
      html = html.replace('</body>', '<script>(function(){function add(){var d=document.getElementById("menuDrop");if(d&&!d.querySelector(".machLink")){var a=document.createElement("a");a.className="machLink";a.href="/machine";a.innerHTML="<b>The Machine</b>";var f=d.firstChild;d.insertBefore(a,f);}}new MutationObserver(add).observe(document.documentElement,{childList:true,subtree:true});add();})();</script></body>');
      res.writeHead(200, {'Content-Type':MIME['.html'], 'Cache-Control':'no-store'}); return res.end(html);
    } }
  if(url === '/' || url === '/index.html'){
    const u = userOf(req);
    if(!u){ res.writeHead(200, {'Content-Type':MIME['.html'], 'Cache-Control':'no-store'}); return res.end(fs.readFileSync(path.join(PUB, 'login.html'))); }
    if(u.must){ res.writeHead(200, {'Content-Type':MIME['.html'], 'Cache-Control':'no-store'}); return res.end(fs.readFileSync(path.join(PUB, 'login.html'), 'utf8').replace('let mode=', 'window.MUST=' + JSON.stringify(u.name) + ';let mode=')); }
    const me = JSON.stringify({id:u.id, name:u.name, admin:isAdmin(u.id), role:roleOf(u.id), lvl:lvl(u.id), guest:!!u.guest, gender:u.gender || ''}).replace(/</g, '\\u003c');
    res.writeHead(200, {'Content-Type':MIME['.html'], 'Cache-Control':'no-store'}); return res.end(APP().replace('/*ME*/', me));
  }
  const f = path.join(PUB, path.normalize(url).replace(/^(\.\.[\/\\])+/, ''));
  if(!f.startsWith(PUB) || f.endsWith('app.html') || f.endsWith('login.html')){ res.writeHead(404); return res.end('Not found'); }
  if(f.endsWith('.mp3')){ fs.stat(f, (er, st) => { if(er || !st.isFile()){ res.writeHead(404); return res.end('Not found'); }
    const m = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || ''); let a = 0, b = st.size - 1, code = 200;
    if(m){ if(m[1] !== '') a = +m[1]; if(m[2] !== '') b = Math.min(+m[2], st.size - 1); if(m[1] === '' && m[2] !== ''){ a = Math.max(0, st.size - +m[2]); b = st.size - 1; } if(a > b || a >= st.size){ res.writeHead(416, {'Content-Range':'bytes */' + st.size}); return res.end(); } code = 206; }
    const h = {'Content-Type':'audio/mpeg', 'Accept-Ranges':'bytes', 'Content-Length':b - a + 1, 'Cache-Control':'public, max-age=86400'}; if(code === 206) h['Content-Range'] = 'bytes ' + a + '-' + b + '/' + st.size;
    res.writeHead(code, h); fs.createReadStream(f, {start:a, end:b}).pipe(res); }); return; }
  fs.readFile(f, (err, buf) => { if(err){ res.writeHead(404); return res.end('Not found'); } res.writeHead(200, {'Content-Type':MIME[path.extname(f)] || 'application/octet-stream', 'Cache-Control':'public, max-age=3600'}); res.end(buf); });
});
server.on('upgrade', onUpgrade);
loadAll().then(() => { try{ syncOwners(); pruneGuests(); setInterval(pruneGuests, 6 * 3600000); }catch(e){ console.error(e); } server.listen(PORT, () => console.log('Retro Blox running on http://localhost:' + PORT + (USE_REDIS ? '  (data in Redis)' : '  (data in ' + DATA_DIR + ')'))); }).catch(e => { console.error('Could not load saved data:', e.message); process.exit(1); });
