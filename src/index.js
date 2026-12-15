// 五子棋对决 · Cloudflare Workers 版   六年六班 蒋佳浩 制作
// 页面是静态资源（免费、不计请求）；联机走 WebSocket + Durable Object（休眠模式）。
import { DurableObject } from 'cloudflare:workers';

const GN = 15, TTL = 6 * 3600 * 1000, CLAIM_MS = 40000, PRUNE_MS = 120000, MAX_SPEC = 6;

export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname === '/ws') {
      if (req.headers.get('Upgrade') !== 'websocket') return new Response('需要 WebSocket', { status: 426 });
      const c = u.searchParams.get('c') || '';
      if (!/^\d{6}$/.test(c)) return new Response('bad code', { status: 400 });
      return env.ROOM.get(env.ROOM.idFromName(c)).fetch(req);
    }
    return new Response('Not found', { status: 404 });
  }
};

function clean(s) {
  s = String(s || '').replace(/[\u0000-\u001f\u007f<>&"']/g, '').trim();
  return Array.from(s).slice(0, 8).join('');
}
function boardOf(mv) {
  const b = new Array(GN * GN).fill('0');
  for (let i = 0; i < mv.length; i += 2) {
    b[parseInt(mv[i + 1], 16) * GN + parseInt(mv[i], 16)] = (i / 2) % 2 === 0 ? '1' : '2';
  }
  return b;
}
function checkWin(b, x, y) {
  const c = b[y * GN + x];
  const dirs = [[1, 0], [0, 1], [1, 1], [1, -1]];
  for (const d of dirs) {
    const back = [], fwd = [];
    let bx = x - d[0], by = y - d[1];
    while (bx >= 0 && by >= 0 && bx < GN && by < GN && b[by * GN + bx] === c) { back.unshift([bx, by]); bx -= d[0]; by -= d[1]; }
    let fx = x + d[0], fy = y + d[1];
    while (fx >= 0 && fy >= 0 && fx < GN && fy < GN && b[fy * GN + fx] === c) { fwd.push([fx, fy]); fx += d[0]; fy += d[1]; }
    const line = back.concat([[x, y]], fwd), o = back.length;
    if (line.length >= 5) {
      const a = Math.max(0, Math.min(o - 2, line.length - 5));
      return line.slice(a, a + 5);
    }
  }
  return null;
}

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.room = undefined; // undefined=未加载  null=没有房间
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }

  // 唤醒后先从各连接的附件里恢复最新状态，没有再读存储
  async load() {
    if (this.room !== undefined) return this.room;
    let best = null;
    for (const ws of this.ctx.getWebSockets()) {
      let a = null; try { a = ws.deserializeAttachment(); } catch (e) {}
      if (a && a.r && (!best || a.r.v > best.v)) best = a.r;
    }
    if (!best) best = (await this.ctx.storage.get('room')) || null;
    this.room = best;
    return best;
  }
  live(pid, except) {
    return this.ctx.getWebSockets(pid).some(s => s !== except && s.readyState === 1);
  }
  view(room, pid, except) {
    const now = Date.now();
    const pi = room.players.findIndex(p => p.id === pid);
    const role = pi >= 0 ? 'p' : (room.specs.some(p => p.id === pid) ? 's' : 'x');
    let col = 0;
    if (room.state !== 'wait') col = pid === room.cp[0] ? 1 : (pid === room.cp[1] ? 2 : 0);
    let ofs = -1;
    if (room.state === 'play' && col) {
      const op = room.cp[2 - col];
      if (!this.live(op, except) && room.off[op]) ofs = Math.floor((now - room.off[op]) / 1000);
    }
    const n = room.mv.length;
    return {
      t: 's', v: room.v, code: room.code, st: room.state, gn: room.gn, role, host: pi === 0 ? 1 : 0, col,
      pl: room.players.map(p => ({ n: p.n, on: this.live(p.id, except) ? 1 : 0, me: p.id === pid ? 1 : 0 })),
      sp: room.specs.map(p => p.n),
      cn: room.pn, co: [this.live(room.cp[0], except) ? 1 : 0, this.live(room.cp[1], except) ? 1 : 0], ofs,
      b: boardOf(room.mv).join(''), turn: room.turn, moves: n / 2,
      last: n ? [parseInt(room.mv[n - 2], 16), parseInt(room.mv[n - 1], 16)] : null,
      winner: room.winner, win: room.win, reason: room.reason
    };
  }
  // 提交改动：升版本、写入各连接附件（免费）、广播；只有关键节点才写存储
  async commit(room, persist, except) {
    room.v++; room.ts = Date.now(); this.room = room;
    let big = false;
    for (const ws of this.ctx.getWebSockets()) {
      if (ws.readyState !== 1) continue;
      let a = null; try { a = ws.deserializeAttachment(); } catch (e) {}
      if (!a || !a.p) continue;
      try { ws.serializeAttachment({ p: a.p, r: room }); } catch (e) { big = true; }
      try { ws.send(JSON.stringify(this.view(room, a.p, except))); } catch (e) {}
    }
    if (persist || big) await this.ctx.storage.put('room', room);
  }
  async destroy() {
    this.room = null;
    await this.ctx.storage.deleteAll();
  }

  async fetch(req) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('expected websocket', { status: 426 });
    const u = new URL(req.url);
    const pid = u.searchParams.get('p') || '', mode = u.searchParams.get('m') || '', code = u.searchParams.get('c') || '';
    const name = clean(u.searchParams.get('n'));
    if (!/^[a-f0-9]{16,32}$/.test(pid) || !/^\d{6}$/.test(code) || !/^(create|join|resume)$/.test(mode)) return new Response('bad', { status: 400 });

    const pair = new WebSocketPair(), client = pair[0], server = pair[1];
    this.ctx.acceptWebSocket(server, [pid]);
    server.serializeAttachment({ p: pid, r: null });
    const done = () => new Response(null, { status: 101, webSocket: client });
    const bad = e => { try { server.send(JSON.stringify({ t: 'err', e })); server.close(1000, 'e'); } catch (_) {} return done(); };

    let room = await this.load();
    if (room && Date.now() - room.ts > TTL && !this.ctx.getWebSockets().some(s => s !== server)) {
      await this.destroy(); room = null;
    }
    const isMember = r => r && (r.players.some(p => p.id === pid) || r.specs.some(p => p.id === pid));
    let persist = false;

    if (mode === 'create') {
      if (room && !isMember(room)) return bad('taken');
      if (!room) {
        if (!name) return bad('name');
        room = { code, v: 0, ts: Date.now(), players: [{ id: pid, n: name }], specs: [], state: 'wait', gn: 0, mv: '', turn: 1,
          winner: 0, win: [], reason: '', cp: ['', ''], pn: ['', ''], off: {} };
        persist = true;
      }
    } else {
      if (!room) return bad('nf');
      if (!isMember(room)) {
        if (mode === 'resume') return bad('nm');
        if (!name) return bad('name');
        const now = Date.now();
        if (room.state !== 'play') {
          room.players = room.players.filter(p => this.live(p.id) || !(room.off[p.id] && now - room.off[p.id] > PRUNE_MS));
        }
        room.specs = room.specs.filter(p => this.live(p.id));
        const me = { id: pid, n: name };
        if (room.players.length < 2 && room.state !== 'play') room.players.push(me);
        else if (room.specs.length < MAX_SPEC) room.specs.push(me);
        else return bad('full');
        persist = true;
      }
    }
    delete room.off[pid];
    await this.commit(room, persist);
    return done();
  }

  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string' || msg.length > 200) return;
    let m; try { m = JSON.parse(msg); } catch (e) { return; }
    let a = null; try { a = ws.deserializeAttachment(); } catch (e) {}
    if (!a || !a.p) return;
    const pid = a.p, room = await this.load();
    const send = o => { try { ws.send(JSON.stringify(o)); } catch (_) {} };
    if (!room) { send({ t: 'err', e: 'nf' }); return; }
    const ee = txt => { send({ t: 'e', m: txt }); send(this.view(room, pid)); };
    const pi = room.players.findIndex(p => p.id === pid);
    const col = room.state === 'wait' ? 0 : (pid === room.cp[0] ? 1 : (pid === room.cp[1] ? 2 : 0));
    const finish = (w, reason, win) => { room.state = 'over'; room.winner = w; room.reason = reason; room.win = win || []; };

    switch (m.t) {
      case 'move': {
        const x = m.x | 0, y = m.y | 0;
        if (room.state !== 'play') return ee('对局没有在进行');
        if (!col) return ee('观战者不能落子');
        if (col !== room.turn) return ee('还没轮到你');
        const b = boardOf(room.mv);
        if (x < 0 || y < 0 || x >= GN || y >= GN || b[y * GN + x] !== '0') return ee('这里不能落子');
        room.mv += x.toString(16) + y.toString(16);
        b[y * GN + x] = String(col);
        const w = checkWin(b, x, y);
        let over = false;
        if (w) { finish(col, 'five', w); over = true; }
        else if (room.mv.length / 2 >= GN * GN) { finish(0, 'draw'); over = true; }
        else room.turn = 3 - col;
        await this.commit(room, over);
        return;
      }
      case 'start': {
        if (pi < 0) return ee('只有玩家可以开始对局');
        if (room.state === 'play') { send(this.view(room, pid)); return; }
        if (room.players.length < 2) return ee('至少需要两位玩家才能开始');
        if (room.state === 'wait' && pi !== 0) return ee('请等待房主开始');
        room.gn++;
        const bi = room.gn % 2 === 1 ? 0 : 1;
        room.cp = [room.players[bi].id, room.players[1 - bi].id];
        room.pn = [room.players[bi].n, room.players[1 - bi].n];
        room.mv = ''; room.turn = 1; room.winner = 0; room.win = []; room.reason = ''; room.state = 'play';
        await this.commit(room, true);
        return;
      }
      case 'resign':
        if (room.state !== 'play') return;
        if (!col) return ee('观战者不能认输');
        finish(3 - col, 'resign');
        await this.commit(room, true);
        return;
      case 'claim': {
        if (room.state !== 'play') return;
        if (!col) return ee('观战者不能操作');
        const op = room.cp[2 - col];
        if (this.live(op)) return ee('对方已重新上线');
        if (!room.off[op] || Date.now() - room.off[op] < CLAIM_MS) return ee('对方掉线时间不够，请再等等');
        finish(col, 'offline');
        await this.commit(room, true);
        return;
      }
      case 'leave': {
        if (pi >= 0) {
          if (room.state === 'play') finish(3 - col, 'leave');
          room.players.splice(pi, 1);
        } else {
          const si = room.specs.findIndex(p => p.id === pid);
          if (si >= 0) room.specs.splice(si, 1);
        }
        delete room.off[pid];
        while (room.players.length < 2 && room.specs.length && room.state !== 'play') room.players.push(room.specs.shift());
        ws.serializeAttachment({ p: '', r: null });
        try { ws.close(1000, 'leave'); } catch (_) {}
        if (!room.players.length && !room.specs.length) { await this.destroy(); return; }
        await this.commit(room, true, ws);
        return;
      }
    }
  }

  async webSocketClose(ws) { try { ws.close(); } catch (_) {} await this.gone(ws); }
  async webSocketError(ws) { await this.gone(ws); }
  async gone(ws) {
    let a = null; try { a = ws.deserializeAttachment(); } catch (e) {}
    if (!a || !a.p) return;
    const pid = a.p, room = await this.load();
    if (!room || this.live(pid, ws)) return;
    if (room.players.some(p => p.id === pid)) room.off[pid] = Date.now();
    else {
      const si = room.specs.findIndex(p => p.id === pid);
      if (si < 0) return;
      room.specs.splice(si, 1);
    }
    await this.commit(room, true, ws);
  }
}
