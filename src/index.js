// 五子棋对决 Pro · Cloudflare Workers   六年六班 蒋佳浩 制作
// 页面是静态资源(免费、不计请求)；全部联机功能走同一条 WebSocket，连到唯一的 Hub(Durable Object，休眠模式)。
import { DurableObject } from 'cloudflare:workers';

const GN = 15, TTL = 6 * 3600 * 1000, CLAIM_MS = 40000, PRUNE_MS = 120000, MAX_SPEC = 8, MIN_RATED = 6, K = 32;
const NOTICE = '欢迎来到五子棋对决！文明下棋，友好交流。落子太少的对局不计积分哦。';
const BAD = ['傻逼', '煞笔', '操你', '妈的', '他妈', '死全家', '滚蛋', 'nmsl', 'cnm', 'sb', '垃圾'];

export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname === '/ws') {
      if (req.headers.get('Upgrade') !== 'websocket') return new Response('需要 WebSocket', { status: 426 });
      return env.HUB.get(env.HUB.idFromName('hub')).fetch(req);
    }
    return new Response('Not found', { status: 404 });
  }
};

function clean(s, max) {
  s = String(s || '').replace(/[\u0000-\u001f\u007f<>&"'\\]/g, '').replace(/\s+/g, ' ').trim();
  return Array.from(s).slice(0, max || 8).join('');
}
function hasBad(s) { s = s.toLowerCase(); return BAD.some(w => s.includes(w)); }
function filt(s) { for (const w of BAD) s = s.split(w).join('＊'.repeat(w.length)); return s; }
function boardOf(mv) {
  const b = new Array(GN * GN).fill('0');
  for (let i = 0; i < mv.length; i += 2) b[parseInt(mv[i + 1], 16) * GN + parseInt(mv[i], 16)] = (i / 2) % 2 === 0 ? '1' : '2';
  return b;
}
function checkWin(b, x, y) {
  const c = b[y * GN + x];
  for (const d of [[1, 0], [0, 1], [1, 1], [1, -1]]) {
    const back = [], fwd = [];
    let bx = x - d[0], by = y - d[1];
    while (bx >= 0 && by >= 0 && bx < GN && by < GN && b[by * GN + bx] === c) { back.unshift([bx, by]); bx -= d[0]; by -= d[1]; }
    let fx = x + d[0], fy = y + d[1];
    while (fx >= 0 && fy >= 0 && fx < GN && fy < GN && b[fy * GN + fx] === c) { fwd.push([fx, fy]); fx += d[0]; fy += d[1]; }
    const line = back.concat([[x, y]], fwd), o = back.length;
    if (line.length >= 5) { const a = Math.max(0, Math.min(o - 2, line.length - 5)); return line.slice(a, a + 5); }
  }
  return null;
}
function att(ws) { try { return ws.deserializeAttachment() || null; } catch (e) { return null; } }
async function uidOf(pid) {
  const d = await crypto.subtle.digest('SHA-256', new TextEncoder().encode('gb:' + pid));
  return Array.from(new Uint8Array(d).slice(0, 4)).map(b => b.toString(16).padStart(2, '0')).join('');
}

export class Hub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.ready = false; this.rooms = new Map(); this.st = new Map(); this.top = [];
    this.rl = new WeakMap(); this.ct = new WeakMap(); this.lastRooms = ''; this.hist = [];
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
    this.sql.exec('CREATE TABLE IF NOT EXISTS pl(u TEXT PRIMARY KEY, n TEXT, w INT DEFAULT 0, l INT DEFAULT 0, d INT DEFAULT 0, r INT DEFAULT 1000, s INT DEFAULT 0, bs INT DEFAULT 0)');
  }
  boot() {
    if (this.ready) return;
    this.ready = true;
    for (const ws of this.ctx.getWebSockets()) {
      const a = att(ws);
      if (a && a.R) { const c = this.rooms.get(a.R.code); if (!c || a.R.v > c.v) this.rooms.set(a.R.code, a.R); }
    }
    this.loadTop();
  }
  /* ---------- 基础工具 ---------- */
  send(ws, o) { try { ws.send(JSON.stringify(o)); } catch (_) {} }
  bcast(o, except) { const s = JSON.stringify(o); for (const ws of this.ctx.getWebSockets()) if (ws !== except && ws.readyState === 1) { try { ws.send(s); } catch (_) {} } }
  setAtt(ws, a) { try { ws.serializeAttachment(a); return true; } catch (e) { return false; } }
  live(pid, except) { return !!pid && this.ctx.getWebSockets(pid).some(s => s !== except && s.readyState === 1); }
  wsOf(pid) { return this.ctx.getWebSockets(pid).find(s => s.readyState === 1); }
  wsByU(u) { return this.ctx.getWebSockets().find(s => { const a = att(s); return s.readyState === 1 && a && a.p && a.u === u; }); }
  rateOk(ws) {
    const now = Date.now(); let r = this.rl.get(ws);
    if (!r || now - r.t > 3000) { r = { t: now, c: 0 }; this.rl.set(ws, r); }
    return ++r.c <= 14;
  }
  /* ---------- 战绩 / 榜单 ---------- */
  stat(u, n) {
    let s = this.st.get(u); if (s) return s;
    const r = this.sql.exec('SELECT * FROM pl WHERE u=?', u).toArray();
    if (r.length) s = r[0];
    else { s = { u, n: n || '', w: 0, l: 0, d: 0, r: 1000, s: 0, bs: 0 }; this.sql.exec('INSERT OR IGNORE INTO pl(u,n) VALUES(?,?)', u, n || ''); }
    this.st.set(u, s); return s;
  }
  save(s) { this.sql.exec('UPDATE pl SET n=?,w=?,l=?,d=?,r=?,s=?,bs=? WHERE u=?', s.n, s.w, s.l, s.d, s.r, s.s, s.bs, s.u); }
  loadTop() { this.top = this.sql.exec('SELECT u,n,w,l,d,r,s,bs FROM pl WHERE w+l+d>0 ORDER BY r DESC, w DESC LIMIT 20').toArray(); }
  ent(a) {
    const s = this.stat(a.u, a.n); let t = 0;
    if (a.m) t = 4;
    else if (a.rc) { const r = this.rooms.get(a.rc); if (r) t = r.players.some(p => p.id === a.p) ? (r.state === 'play' ? 2 : 1) : 3; }
    return { u: a.u, n: a.n, s: t, r: s.r, w: s.w, l: s.l, d: s.d, st: s.s, bs: s.bs };
  }
  onlineList() {
    const seen = new Set(), l = [];
    for (const ws of this.ctx.getWebSockets()) { const a = att(ws); if (ws.readyState === 1 && a && a.p && !seen.has(a.u)) { seen.add(a.u); l.push(this.ent(a)); } }
    return l;
  }
  pu(ws) { const a = att(ws); if (a && a.p) this.bcast({ t: 'pu', u: this.ent(a) }); }
  puRoom(room) { for (const p of room.players.concat(room.specs)) { const w = this.wsOf(p.id); if (w) this.pu(w); } }
  pubRooms() {
    const l = [];
    for (const r of this.rooms.values()) {
      if (!r.pub || !r.players.some(p => this.live(p.id))) continue;
      l.push({ c: r.code, h: r.players[0].n, p: r.players.length, s: r.specs.length, st: r.state, tl: r.tl });
      if (l.length >= 30) break;
    }
    return l;
  }
  pushRooms() { const l = this.pubRooms(), s = JSON.stringify(l); if (s === this.lastRooms) return; this.lastRooms = s; this.bcast({ t: 'rooms', l }); }
  /* ---------- 房间 ---------- */
  async getRoom(c) {
    let r = this.rooms.get(c); if (r) return r;
    r = await this.ctx.storage.get('r:' + c);
    if (!r) return null;
    if (Date.now() - r.ts > TTL) { await this.ctx.storage.delete('r:' + c); return null; }
    this.rooms.set(c, r); return r;
  }
  async newRoom(a, pub, tl) {
    let c;
    for (let i = 0; i < 30; i++) {
      c = String(100000 + Math.floor(Math.random() * 900000));
      if (this.rooms.has(c) || await this.ctx.storage.get('r:' + c)) continue;
      break;
    }
    const room = { code: c, v: 0, ts: Date.now(), players: [{ id: a.p, n: a.n, u: a.u }], specs: [], state: 'wait', gn: 0, mv: '', turn: 1,
      winner: 0, win: [], reason: '', cp: ['', ''], pn: ['', ''], cu: ['', ''], off: {}, pub: pub ? 1 : 0,
      tl: [15, 30, 60].includes(tl) ? tl : 0, dl: 0, ofr: null, uc: [0, 0], rd: [0, 0] };
    this.rooms.set(c, room); return room;
  }
  async destroy(room) { this.rooms.delete(room.code); await this.ctx.storage.delete('r:' + room.code); this.pushRooms(); }
  view(room, pid, except) {
    const now = Date.now(), pi = room.players.findIndex(p => p.id === pid);
    const role = pi >= 0 ? 'p' : (room.specs.some(p => p.id === pid) ? 's' : 'x');
    let col = 0;
    if (room.state !== 'wait') col = pid === room.cp[0] ? 1 : (pid === room.cp[1] ? 2 : 0);
    let ofs = -1;
    if (room.state === 'play' && col) { const op = room.cp[2 - col]; if (!this.live(op, except) && room.off[op]) ofs = Math.floor((now - room.off[op]) / 1000); }
    const n = room.mv.length;
    return {
      t: 's', v: room.v, code: room.code, st: room.state, gn: room.gn, role, host: pi === 0 ? 1 : 0, col, pub: room.pub, tl: room.tl,
      dlr: room.tl && room.state === 'play' ? Math.max(0, room.dl - now) : 0,
      pl: room.players.map(p => ({ n: p.n, u: p.u, r: this.stat(p.u).r, on: this.live(p.id, except) ? 1 : 0, me: p.id === pid ? 1 : 0 })),
      sp: room.specs.map(p => p.n), cn: room.pn,
      co: [this.live(room.cp[0], except) ? 1 : 0, this.live(room.cp[1], except) ? 1 : 0], ofs,
      mv: room.mv, b: boardOf(room.mv).join(''), turn: room.turn, moves: n / 2,
      last: n ? [parseInt(room.mv[n - 2], 16), parseInt(room.mv[n - 1], 16)] : null,
      winner: room.winner, win: room.win, reason: room.reason, ofr: room.ofr, uc: room.uc, rd: room.rd
    };
  }
  async commit(room, persist, except, pu) {
    room.v++; room.ts = Date.now(); this.rooms.set(room.code, room);
    let big = false;
    const ids = new Set(room.players.concat(room.specs).map(p => p.id));
    for (const ws of this.ctx.getWebSockets()) {
      if (ws.readyState !== 1) continue;
      const a = att(ws); if (!a || !a.p || !ids.has(a.p)) continue;
      a.rc = room.code; a.m = 0; a.R = room.players.some(p => p.id === a.p) ? room : null;
      if (!this.setAtt(ws, a)) { big = true; a.R = null; this.setAtt(ws, a); }
      this.send(ws, this.view(room, a.p, except));
    }
    if (persist || big) await this.ctx.storage.put('r:' + room.code, room);
    if (pu) this.puRoom(room);
    this.pushRooms();
  }
  startGame(room) {
    room.gn++;
    const bi = room.gn % 2 === 1 ? 0 : 1, P = room.players;
    room.cp = [P[bi].id, P[1 - bi].id]; room.pn = [P[bi].n, P[1 - bi].n]; room.cu = [P[bi].u, P[1 - bi].u];
    room.mv = ''; room.turn = 1; room.winner = 0; room.win = []; room.reason = ''; room.state = 'play';
    room.ofr = null; room.uc = [0, 0]; room.rd = [0, 0];
    room.dl = room.tl ? Date.now() + room.tl * 1000 + 2000 : 0;
  }
  finish(room, w, reason, win) {
    room.state = 'over'; room.winner = w; room.reason = reason; room.win = win || []; room.ofr = null; room.dl = 0; room.rd = [0, 0];
    const n = room.mv.length / 2, ub = room.cu[0], uw = room.cu[1];
    if (ub && uw && ub !== uw && n >= MIN_RATED) {   // 积分只在“够长的真人对局”里结算
      const A = this.stat(ub), B = this.stat(uw);
      const sa = w === 1 ? 1 : (w === 2 ? 0 : .5), ea = 1 / (1 + Math.pow(10, (B.r - A.r) / 400));
      const da = Math.round(K * (sa - ea));
      A.r = Math.max(100, A.r + da); B.r = Math.max(100, B.r - da); room.rd = [da, -da];
      if (sa === 1) { A.w++; A.s++; A.bs = Math.max(A.bs, A.s); B.l++; B.s = 0; }
      else if (sa === 0) { B.w++; B.s++; B.bs = Math.max(B.bs, B.s); A.l++; A.s = 0; }
      else { A.d++; B.d++; A.s = 0; B.s = 0; }
      this.save(A); this.save(B); this.loadTop(); this.bcast({ t: 'top', l: this.top });
    }
  }
  async leaveRoom(ws, a, room) {
    if (room) {
      const pi = room.players.findIndex(p => p.id === a.p);
      if (pi >= 0) {
        if (room.state === 'play') this.finish(room, 3 - (a.p === room.cp[0] ? 1 : 2), 'leave');
        room.players.splice(pi, 1);
      } else { const si = room.specs.findIndex(p => p.id === a.p); if (si >= 0) room.specs.splice(si, 1); }
      delete room.off[a.p];
      while (room.players.length < 2 && room.specs.length && room.state !== 'play') room.players.push(room.specs.shift());
    }
    a.rc = ''; a.R = null; this.setAtt(ws, a);
    this.send(ws, { t: 'left' });
    if (room) {
      if (!room.players.length && !room.specs.length) await this.destroy(room);
      else await this.commit(room, true, ws, true);
    }
    this.pu(ws);
  }
  /* ---------- 连接 ---------- */
  async fetch(req) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('expected websocket', { status: 426 });
    this.boot();
    const q = new URL(req.url).searchParams;
    const pid = q.get('p') || '', name = clean(q.get('n'), 8), rc = (q.get('rc') || '').replace(/\D/g, '');
    if (!/^[a-f0-9]{16,32}$/.test(pid)) return new Response('bad', { status: 400 });
    const pair = new WebSocketPair(), client = pair[0], server = pair[1];
    this.ctx.acceptWebSocket(server, [pid]);
    server.serializeAttachment({ p: '', u: '', n: '', rc: '', m: 0, R: null });
    const done = () => new Response(null, { status: 101, webSocket: client });
    const bad = e => { this.send(server, { t: 'err', e }); try { server.close(1000, 'e'); } catch (_) {} return done(); };
    if (!name) return bad('请先取一个名字');
    if (hasBad(name)) return bad('这个名字不太文明，请换一个');
    for (const ws of this.ctx.getWebSockets()) {
      if (ws === server || ws.readyState !== 1) continue;
      const a = att(ws);
      if (a && a.p && a.n === name && a.p !== pid) return bad('这个名字已有人在用，请换一个');
    }
    for (const ws of this.ctx.getWebSockets(pid)) {      // 同一个人重复登录：顶掉旧连接
      if (ws === server) continue;
      const a = att(ws);
      if (a && a.p) { a.p = ''; this.setAtt(ws, a); this.send(ws, { t: 'err', e: '你在别处登录了，这里已下线' }); try { ws.close(4001, 'replaced'); } catch (_) {} }
    }
    const u = await uidOf(pid), s = this.stat(u, name);
    if (s.n !== name) { s.n = name; this.save(s); }
    let room = rc.length === 6 ? await this.getRoom(rc) : null;
    const mem = room && (room.players.some(p => p.id === pid) || room.specs.some(p => p.id === pid));
    if (!mem) room = null;
    const a = { p: pid, u, n: name, rc: room ? room.code : '', m: 0, R: room && room.players.some(p => p.id === pid) ? room : null };
    this.setAtt(server, a);
    this.send(server, { t: 'init', me: { u, n: name }, online: this.onlineList(), top: this.top, rooms: this.pubRooms(), ann: NOTICE, ir: room ? 1 : 0 });
    this.pu(server);
    if (room) { delete room.off[pid]; for (const p of room.players.concat(room.specs)) if (p.id === pid) { p.n = name; p.u = u; } await this.commit(room, false, null, true); }
    return done();
  }
  /* ---------- 消息 ---------- */
  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string' || msg.length > 300) return;
    this.boot();
    const a = att(ws); if (!a || !a.p) return;
    if (!this.rateOk(ws)) return;
    let m; try { m = JSON.parse(msg); } catch (e) { return; }
    const ee = txt => this.send(ws, { t: 'e', m: txt });
    let room = a.rc ? await this.getRoom(a.rc) : null;
    if (a.rc && !room) { a.rc = ''; a.R = null; this.setAtt(ws, a); this.send(ws, { t: 'left' }); }
    const pi = room ? room.players.findIndex(p => p.id === a.p) : -1;
    const col = room && room.state !== 'wait' ? (a.p === room.cp[0] ? 1 : (a.p === room.cp[1] ? 2 : 0)) : 0;
    const now = Date.now();
    const needRoom = () => { if (!room) { ee('你不在房间里'); return false; } return true; };
    const resync = () => { if (room) this.send(ws, this.view(room, a.p)); };

    switch (m.t) {
      case 'create': {
        if (room) return ee('你已经在房间里了');
        const r = await this.newRoom(a, m.pub, m.tl | 0);
        a.rc = r.code; a.R = r; a.m = 0; this.setAtt(ws, a);
        await this.commit(r, true, null, true); return;
      }
      case 'join': {
        const c = String(m.c || '').replace(/\D/g, '');
        if (c.length !== 6) return ee('请输入正确的 6 位房间号');
        if (room && room.code === c) return resync();
        const r = await this.getRoom(c);
        if (!r) return ee('房间不存在，请检查房间号');
        if (room) await this.leaveRoom(ws, a, room);
        if (r.state !== 'play') r.players = r.players.filter(p => this.live(p.id) || !(r.off[p.id] && now - r.off[p.id] > PRUNE_MS));
        r.specs = r.specs.filter(p => this.live(p.id));
        const me = { id: a.p, n: a.n, u: a.u };
        if (r.players.length < 2 && r.state !== 'play') r.players.push(me);
        else if (r.specs.length < MAX_SPEC) r.specs.push(me);
        else return ee('观战人数已满');
        a.m = 0; await this.commit(r, true, null, true); return;
      }
      case 'leave': await this.leaveRoom(ws, a, room); return;
      case 'start': {
        if (!needRoom()) return;
        if (pi < 0) return ee('只有玩家可以开始对局');
        if (room.state === 'play') return resync();
        if (room.players.length < 2) return ee('至少需要两位玩家才能开始');
        if (room.state === 'wait' && pi !== 0) return ee('请等待房主开始');
        this.startGame(room); await this.commit(room, true, null, true); return;
      }
      case 'move': {
        if (!needRoom()) return;
        const x = m.x | 0, y = m.y | 0;
        if (room.state !== 'play') { ee('对局没有在进行'); return resync(); }
        if (!col) return ee('观战者不能落子');
        if (room.tl && now > room.dl + 2500) { this.finish(room, 3 - room.turn, 'time'); await this.commit(room, true, null, true); return; }
        if (col !== room.turn) { ee('还没轮到你'); return resync(); }
        const b = boardOf(room.mv);
        if (x < 0 || y < 0 || x >= GN || y >= GN || b[y * GN + x] !== '0') { ee('这里不能落子'); return resync(); }
        room.mv += x.toString(16) + y.toString(16); b[y * GN + x] = String(col); room.ofr = null;
        const w = checkWin(b, x, y); let over = false;
        if (w) { this.finish(room, col, 'five', w); over = true; }
        else if (room.mv.length / 2 >= GN * GN) { this.finish(room, 0, 'draw'); over = true; }
        else { room.turn = 3 - col; room.dl = room.tl ? now + room.tl * 1000 : 0; }
        await this.commit(room, over, null, over); return;
      }
      case 'resign':
        if (!needRoom() || room.state !== 'play') return;
        if (!col) return ee('观战者不能认输');
        this.finish(room, 3 - col, 'resign'); await this.commit(room, true, null, true); return;
      case 'timeout':
        if (!needRoom() || room.state !== 'play' || !room.tl || !col) return;
        if (now < room.dl - 400) return;
        this.finish(room, 3 - room.turn, 'time'); await this.commit(room, true, null, true); return;
      case 'claim': {
        if (!needRoom() || room.state !== 'play') return;
        if (!col) return ee('观战者不能操作');
        const op = room.cp[2 - col];
        if (this.live(op)) return ee('对方已重新上线');
        if (!room.off[op] || now - room.off[op] < CLAIM_MS) return ee('对方掉线时间不够，请再等等');
        this.finish(room, col, 'offline'); await this.commit(room, true, null, true); return;
      }
      case 'undo': case 'draw': {
        if (!needRoom() || room.state !== 'play' || !col) return;
        if (room.ofr) return ee('已有一个请求在等待回应');
        if (m.t === 'undo') {
          const n = room.mv.length / 2, lastCol = (n - 1) % 2 === 0 ? 1 : 2;
          if (!n || (lastCol !== col && n < 2)) return ee('还没有可以悔的棋');
          if (room.uc[col - 1] >= 3) return ee('本局悔棋次数用完了（每人 3 次）');
        }
        room.ofr = { k: m.t, f: col }; await this.commit(room, false); return;
      }
      case 'offer': {
        if (!needRoom() || room.state !== 'play' || !col || !room.ofr || room.ofr.f === col) return;
        const o = room.ofr; room.ofr = null;
        const rw = this.wsOf(room.cp[o.f - 1]);
        if (!m.ok) { if (rw) this.send(rw, { t: 'e', m: '对方拒绝了你的' + (o.k === 'undo' ? '悔棋' : '求和') + '请求' }); await this.commit(room, false); return; }
        if (o.k === 'draw') { this.finish(room, 0, 'draw'); await this.commit(room, true, null, true); return; }
        const n = room.mv.length / 2, lastCol = (n - 1) % 2 === 0 ? 1 : 2, cut = lastCol === o.f ? 1 : 2;
        if (n >= cut) {
          room.mv = room.mv.slice(0, room.mv.length - 2 * cut); room.turn = o.f; room.uc[o.f - 1]++;
          room.dl = room.tl ? now + room.tl * 1000 : 0;
        }
        await this.commit(room, false); return;
      }
      case 'chat': {
        const txt = filt(String(m.m || '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, 60));
        if (!txt) return;
        if (now - (this.ct.get(ws) || 0) < 1200) return ee('说话太快了，歇一歇');
        this.ct.set(ws, now);
        const o = { t: 'chat', s: m.s === 'r' ? 'r' : 'l', n: a.n, u: a.u, m: txt };
        if (o.s === 'r') {
          if (!room) return ee('你不在房间里');
          o.sp = pi < 0 ? 1 : 0;
          for (const p of room.players.concat(room.specs)) { const w = this.wsOf(p.id); if (w) this.send(w, o); }
        } else this.bcast(o);
        return;
      }
      case 'match': {
        if (room) return ee('你已经在房间里了');
        if (!m.on) { a.m = 0; this.setAtt(ws, a); this.send(ws, { t: 'mq', on: 0 }); this.pu(ws); return; }
        let best = null, bd = 1e9; const mr = this.stat(a.u).r;
        for (const w of this.ctx.getWebSockets()) {
          const b = att(w);
          if (w === ws || w.readyState !== 1 || !b || !b.p || !b.m || b.rc || b.p === a.p) continue;
          const d = Math.abs(this.stat(b.u).r - mr); if (d < bd) { bd = d; best = { w, b }; }
        }
        if (!best) { a.m = 1; this.setAtt(ws, a); this.send(ws, { t: 'mq', on: 1 }); this.pu(ws); return; }
        const first = Math.random() < .5 ? a : best.b, second = first === a ? best.b : a;
        const r = await this.newRoom(first, 0, 30);
        r.players.push({ id: second.p, n: second.n, u: second.u });
        this.startGame(r);
        this.send(ws, { t: 'mq', on: 0 }); this.send(best.w, { t: 'mq', on: 0 });
        await this.commit(r, true, null, true); return;
      }
      case 'invite': {
        const tw = this.wsByU(String(m.u || '')); if (!tw) return ee('对方不在线');
        const ta = att(tw); if (ta.p === a.p) return;
        if (ta.rc || ta.m) return ee('对方正忙（在房间里或正在匹配）');
        if (!room) { room = await this.newRoom(a, 0, 0); a.rc = room.code; a.R = room; this.setAtt(ws, a); await this.commit(room, true, null, true); }
        else if (pi < 0 || room.state === 'play' || room.players.length >= 2) return ee('现在不能邀请（房间已满或对局中）');
        this.send(tw, { t: 'inv', f: { u: a.u, n: a.n }, c: room.code });
        ee('已向 ' + ta.n + ' 发出邀请'); return;
      }
      case 'dec': { const tw = this.wsByU(String(m.u || '')); if (tw) this.send(tw, { t: 'e', m: a.n + ' 拒绝了你的邀请' }); return; }
      case 'prof': {
        const u = String(m.u || ''), r = this.sql.exec('SELECT * FROM pl WHERE u=?', u).toArray();
        if (!r.length) return ee('没有找到这个玩家的战绩');
        this.send(ws, { t: 'prof', p: r[0] }); return;
      }
    }
  }
  async webSocketClose(ws) { try { ws.close(); } catch (_) {} await this.gone(ws); }
  async webSocketError(ws) { await this.gone(ws); }
  async gone(ws) {
    this.boot();
    const a = att(ws); if (!a || !a.p) return;
    if (this.live(a.p, ws)) return;
    this.bcast({ t: 'pd', u: a.u }, ws);
    if (a.rc) {
      const room = await this.getRoom(a.rc);
      if (room) {
        if (room.players.some(p => p.id === a.p)) room.off[a.p] = Date.now();
        else { const si = room.specs.findIndex(p => p.id === a.p); if (si >= 0) room.specs.splice(si, 1); }
        await this.commit(room, true, ws, false);
      }
    }
    this.pushRooms();
  }
}
