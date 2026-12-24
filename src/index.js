// Arka Boxing - room + relay server on Cloudflare Workers (free plan) using Durable Objects.
// One Durable Object = one room. It pairs two players with a 6-letter code and relays their messages.
// The game connects with:  wss://<worker>/?m=create | ?m=join&code=X | ?m=resume&code=X&token=Y
import { DurableObject } from 'cloudflare:workers';

const ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const MAX_MSG = 8192;
const LIMITS = { s: 6000, in: 400, pick: 120, bye: 60 };
const RATE_PER_SEC = 100, RATE_BURST = 160;
const GRACE_MS = 30000, LOBBY_MAX_MS = 30 * 60 * 1000;

const rndInt = n => { const b = new Uint32Array(1); crypto.getRandomValues(b); return b[0] % n; };
const newCode = () => { let c = ''; for (let i = 0; i < 6; i++) c += ALPHABET[rndInt(ALPHABET.length)]; return c; };
const newToken = () => { const b = new Uint8Array(12); crypto.getRandomValues(b); return [...b].map(x => x.toString(16).padStart(2, '0')).join(''); };

function originAllowed(origin, env) {
  if (!origin) return env.DEV === '1';
  if (origin === 'null') return env.DEV === '1';
  let u; try { u = new URL(origin); } catch (e) { return false; }
  const h = u.hostname;
  const extra = String(env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
  if (extra.includes(origin)) return true;
  if (u.protocol === 'https:' && (h === 'itch.io' || h.endsWith('.itch.io') || h === 'itch.zone' || h.endsWith('.itch.zone'))) return true;
  if ((h === 'localhost' || h === '127.0.0.1') && env.DEV === '1') return true;
  return false;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const cors = { 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };
    if (url.pathname === '/health') return new Response('ok', { headers: cors });
    if (request.headers.get('Upgrade') !== 'websocket') return new Response('Arka Boxing server', { headers: cors });
    if (!originAllowed(request.headers.get('Origin'), env)) return new Response('forbidden', { status: 403 });
    const mode = url.searchParams.get('m');
    if (mode === 'create') {
      for (let i = 0; i < 6; i++) {                      // pick a free code
        const code = newCode();
        const stub = env.ROOM.get(env.ROOM.idFromName(code));
        const r = await stub.fetch(new Request(`https://room/?m=create&code=${code}`, { headers: request.headers }));
        if (r.status !== 409) return r;
      }
      return new Response('busy', { status: 503 });
    }
    if (mode === 'join' || mode === 'resume') {
      const code = String(url.searchParams.get('code') || '').toUpperCase();
      if (!/^[A-Z0-9]{4,10}$/.test(code)) return new Response('bad code', { status: 400 });
      const stub = env.ROOM.get(env.ROOM.idFromName(code));
      return stub.fetch(new Request(`https://room/?m=${mode}&code=${code}&token=${encodeURIComponent(url.searchParams.get('token') || '')}`, { headers: request.headers }));
    }
    return new Response('bad request', { status: 400 });
  }
};

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.created = 0; this.code = null; this.host = null; this.guest = null;
    this.lobbyTimer = null;
  }
  send(ws, obj) { if (!ws) return; try { ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj)); } catch (e) { /* closed */ } }
  other(role) { return role === 'host' ? this.guest : this.host; }

  async fetch(request) {
    const url = new URL(request.url);
    const mode = url.searchParams.get('m'), code = url.searchParams.get('code'), token = url.searchParams.get('token') || '';
    if (mode === 'create' && this.created) return new Response('exists', { status: 409 });
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    server.accept();
    const sock = { ws: server, role: null, tokens: RATE_BURST, tAt: Date.now(), bad: 0 };
    server.addEventListener('message', ev => this.onMessage(sock, ev));
    // answer the browser's close frame so its side finishes closing right away
    server.addEventListener('close', ev => { try { server.close(ev.code && ev.code !== 1005 && ev.code !== 1006 ? ev.code : 1000, 'bye'); } catch (e) { /* already closed */ } this.onDrop(sock); });
    server.addEventListener('error', () => this.onDrop(sock));
    this.start(sock, mode, code, token);
    return new Response(null, { status: 101, webSocket: client });
  }

  start(sock, mode, code, token) {
    const ws = sock.ws;
    if (mode === 'create') {
      this.created = Date.now(); this.code = code;
      const t = newToken();
      this.host = { ws, token: t, timer: null, down: false }; sock.role = 'host';
      this.lobbyTimer = setTimeout(() => { if (!this.guest) this.closeRoom(); }, LOBBY_MAX_MS);
      return this.send(ws, { c: 'created', code, token: t });
    }
    if (!this.created) { this.send(ws, { c: 'err', m: mode === 'resume' ? 'gone' : 'nocode' }); try { ws.close(1000, 'x'); } catch (e) {} return; }
    if (mode === 'join') {
      if (this.guest) { this.send(ws, { c: 'err', m: 'full' }); try { ws.close(1000, 'x'); } catch (e) {} return; }
      if (!this.host || this.host.down) { this.send(ws, { c: 'err', m: 'nocode' }); try { ws.close(1000, 'x'); } catch (e) {} return; }
      const t = newToken();
      this.guest = { ws, token: t, timer: null, down: false }; sock.role = 'guest';
      this.send(ws, { c: 'joined', code: this.code, token: t });
      return this.send(this.host.ws, { c: 'peer', up: true });
    }
    if (mode === 'resume') {
      const role = this.host && this.host.token === token ? 'host' : this.guest && this.guest.token === token ? 'guest' : null;
      if (!role) { this.send(ws, { c: 'err', m: 'gone' }); try { ws.close(1000, 'x'); } catch (e) {} return; }
      const p = this[role];
      if (p.ws && p.ws !== ws) { try { p.ws.close(4000, 'replaced'); } catch (e) {} }
      clearTimeout(p.timer); p.ws = ws; p.down = false; sock.role = role;
      this.send(ws, { c: 'resumed', role });
      const o = this.other(role); if (o && !o.down) this.send(o.ws, { c: 'peer', up: true });
      return;
    }
    this.send(ws, { c: 'err', m: 'bad' }); try { ws.close(1000, 'x'); } catch (e) {}
  }

  onMessage(sock, ev) {
    const now = Date.now();
    sock.tokens = Math.min(RATE_BURST, sock.tokens + (now - sock.tAt) / 1000 * RATE_PER_SEC); sock.tAt = now;
    if (sock.tokens < 1) { if (++sock.bad > 300) try { sock.ws.close(1008, 'rate'); } catch (e) {} return; }
    sock.tokens -= 1;
    const str = ev.data;
    if (typeof str !== 'string' || str.length > MAX_MSG) { if (++sock.bad > 20) try { sock.ws.close(1008, 'bad'); } catch (e) {} return; }
    let m; try { m = JSON.parse(str); } catch (e) { if (++sock.bad > 20) try { sock.ws.close(1008, 'bad'); } catch (e2) {} return; }
    if (!m || typeof m !== 'object' || Array.isArray(m)) { if (++sock.bad > 20) try { sock.ws.close(1008, 'bad'); } catch (e) {} return; }
    if (typeof m.c === 'string') {
      if (m.c === 'ping') return this.send(sock.ws, { c: 'pong' });
      if (m.c === 'leave') return this.closeRoom();
      return this.send(sock.ws, { c: 'err', m: 'bad' });
    }
    if (!sock.role) return;
    const t = m.t, lim = LIMITS[t];
    if (!lim || str.length > lim) { if (++sock.bad > 20) try { sock.ws.close(1008, 'bad'); } catch (e) {} return; }
    if (t === 's' && sock.role !== 'host') return;
    if ((t === 'in' || t === 'pick') && sock.role !== 'guest') return;
    const o = this.other(sock.role);
    if (o && !o.down) this.send(o.ws, str);
  }

  onDrop(sock) {
    const role = sock.role; if (!role) return;
    const p = this[role];
    if (!p || p.ws !== sock.ws || p.down) return;
    p.down = true;
    const o = this.other(role);
    if (o && !o.down) this.send(o.ws, { c: 'peer', up: false });
    p.timer = setTimeout(() => { if (p.down) this.closeRoom(); }, role === 'host' && !this.guest ? 10000 : GRACE_MS);
  }

  closeRoom() {
    clearTimeout(this.lobbyTimer);
    for (const role of ['host', 'guest']) {
      const p = this[role]; if (!p) continue;
      clearTimeout(p.timer);
      if (!p.down) { this.send(p.ws, { c: 'closed' }); try { p.ws.close(1000, 'closed'); } catch (e) {} }
      this[role] = null;
    }
    this.created = 0;
  }
}
