'use strict';
/*
  Arka Boxing - room + relay server (WebSocket, Node.js).
  The server does NOT run the game. It creates rooms, pairs two players by a 6-character code,
  and forwards their messages (host -> guest: game snapshots, guest -> host: button presses).
  Everything is validated, size-limited and rate-limited. No data is stored on disk.
*/
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

// ---------- settings (all overridable with environment variables on Render) ----------
const PORT = Number(process.env.PORT) || 8080;      // Render sets PORT for you
const HOST = '0.0.0.0';
const DEV = process.env.DEV === '1';                 // local testing only (allows no Origin / file://)
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
const GRACE_MS = Number(process.env.GRACE_MS) || 30000;   // how long a dropped player's seat is held
const MAX_ROOMS = Number(process.env.MAX_ROOMS) || 200;
const LOBBY_MAX_MS = 30 * 60 * 1000;                 // an empty lobby is closed after 30 minutes
const MAX_MSG = 8192;                                // hard limit for any incoming message (bytes)
const LIMITS = { s: 6000, in: 400, pick: 120, bye: 60 };   // per-type size limits (characters)
const RATE_PER_SEC = 100, RATE_BURST = 160;          // messages per socket
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';

// ---------- state ----------
const rooms = new Map();        // code -> room
const ipStats = new Map();      // ip -> {create:[ts], join:[ts]}
const stats = { bytesOut: 0, msgsIn: 0, msgsOut: 0, started: Date.now() };
const seenOrigins = new Set();

// ---------- helpers ----------
const log = (...a) => console.log(new Date().toISOString(), ...a);
const rnd = n => crypto.randomInt(n);
function newCode() {
  for (let k = 0; k < 20; k++) {
    let c = '';
    for (let i = 0; i < 6; i++) c += CODE_ALPHABET[rnd(CODE_ALPHABET.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}
const newToken = () => crypto.randomBytes(12).toString('hex');
function originAllowed(origin) {
  if (!origin) return DEV;                               // browsers always send one
  if (origin === 'null') return DEV;                     // file:// pages (local testing)
  let u; try { u = new URL(origin); } catch (e) { return false; }
  const h = u.hostname;
  if (ALLOWED_ORIGINS.includes(origin)) return true;
  if (u.protocol === 'https:' && (h === 'itch.io' || h.endsWith('.itch.io') || h === 'itch.zone' || h.endsWith('.itch.zone'))) return true;
  if ((h === 'localhost' || h === '127.0.0.1') && DEV) return true;
  return false;
}
function clientIp(req) {
  const x = req.headers['x-forwarded-for'];
  return (x ? String(x).split(',')[0].trim() : req.socket.remoteAddress) || '?';
}
function allow(ip, kind, max, windowMs) {            // simple per-IP limiter
  const now = Date.now();
  let st = ipStats.get(ip); if (!st) { st = { create: [], join: [] }; ipStats.set(ip, st); }
  const a = st[kind].filter(t => now - t < windowMs);
  if (a.length >= max) { st[kind] = a; return false; }
  a.push(now); st[kind] = a; return true;
}
function send(ws, obj) {
  if (!ws || ws.readyState !== 1) return;
  const s = typeof obj === 'string' ? obj : JSON.stringify(obj);
  stats.bytesOut += s.length; stats.msgsOut++;
  try { ws.send(s); } catch (e) { /* ignore */ }
}
const other = (room, role) => room[role === 'host' ? 'guest' : 'host'];

// ---------- http (health check for Render + "wake-up" pings) ----------
const server = http.createServer((req, res) => {
  const headers = { 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { ...headers, 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (req.url === '/stats' && DEV) {
    res.writeHead(200, { ...headers, 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ rooms: rooms.size, ...stats }));
  } else {
    res.writeHead(404, headers); res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_MSG, perMessageDeflate: false });
server.on('upgrade', (req, socket, head) => {
  const origin = req.headers.origin;
  if (!originAllowed(origin)) {
    log('rejected origin', origin);
    socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n'); socket.destroy(); return;
  }
  if (origin && !seenOrigins.has(origin)) { seenOrigins.add(origin); log('origin', origin); }
  wss.handleUpgrade(req, socket, head, ws => { ws.ip = clientIp(req); wss.emit('connection', ws, req); });
});

// ---------- rooms ----------
function closeRoom(code, notifyMsg) {
  const room = rooms.get(code); if (!room) return;
  rooms.delete(code);
  for (const role of ['host', 'guest']) {
    const p = room[role]; if (!p) continue;
    clearTimeout(p.timer);
    if (p.ws && p.ws.readyState === 1) { if (notifyMsg) send(p.ws, notifyMsg); p.ws.room = null; }
  }
}
function playerDropped(ws) {
  const room = ws.room; if (!room) return;
  const role = ws.role, p = room[role];
  if (!p || p.ws !== ws) return;                       // already replaced by a resume
  p.ws = null; p.down = Date.now();
  const o = other(room, role);
  if (o && o.ws) send(o.ws, { c: 'peer', up: false });
  p.timer = setTimeout(() => {                          // seat held for GRACE_MS, then the room ends
    if (rooms.get(room.code) === room && !p.ws) closeRoom(room.code, { c: 'closed' });
  }, role === 'host' && !room.guest ? 10000 : GRACE_MS);
}

function handleControl(ws, m) {
  switch (m.c) {
    case 'ping': return send(ws, { c: 'pong' });
    case 'create': {
      if (ws.room) return send(ws, { c: 'err', m: 'busy' });
      if (!allow(ws.ip, 'create', 12, 60000)) return send(ws, { c: 'err', m: 'rate' });
      if (rooms.size >= MAX_ROOMS) return send(ws, { c: 'err', m: 'serverfull' });
      const code = newCode(); if (!code) return send(ws, { c: 'err', m: 'serverfull' });
      const token = newToken();
      const room = { code, created: Date.now(), host: { ws, token, timer: null }, guest: null };
      rooms.set(code, room); ws.room = room; ws.role = 'host';
      log('room created', code, 'rooms', rooms.size);
      return send(ws, { c: 'created', code, token });
    }
    case 'join': {
      if (ws.room) return send(ws, { c: 'err', m: 'busy' });
      if (!allow(ws.ip, 'join', 30, 60000)) return send(ws, { c: 'err', m: 'rate' });
      const code = String(m.code || '').toUpperCase();
      if (!/^[A-Z0-9]{4,10}$/.test(code)) return send(ws, { c: 'err', m: 'nocode' });
      const room = rooms.get(code);
      if (!room) return send(ws, { c: 'err', m: 'nocode' });
      if (room.guest) return send(ws, { c: 'err', m: 'full' });
      if (!room.host.ws) return send(ws, { c: 'err', m: 'nocode' });
      const token = newToken();
      room.guest = { ws, token, timer: null }; ws.room = room; ws.role = 'guest';
      log('room joined', code);
      send(ws, { c: 'joined', code, token });
      return send(room.host.ws, { c: 'peer', up: true });
    }
    case 'resume': {
      const code = String(m.code || '').toUpperCase(), token = String(m.token || '');
      const room = rooms.get(code);
      const role = room && (room.host && room.host.token === token ? 'host' : room.guest && room.guest.token === token ? 'guest' : null);
      if (!room || !role) return send(ws, { c: 'err', m: 'gone' });
      const p = room[role];
      if (p.ws && p.ws !== ws) { p.ws.room = null; try { p.ws.close(4000, 'replaced'); } catch (e) {} }
      clearTimeout(p.timer); p.ws = ws; p.down = 0; ws.room = room; ws.role = role;
      log('resumed', code, role);
      send(ws, { c: 'resumed', role });
      const o = other(room, role); if (o && o.ws) send(o.ws, { c: 'peer', up: true });
      return;
    }
    case 'leave': {
      if (ws.room) closeRoom(ws.room.code, { c: 'closed' });
      return;
    }
    default: return send(ws, { c: 'err', m: 'bad' });
  }
}

wss.on('connection', (ws, req) => {
  ws.isAlive = true; ws.room = null; ws.role = null; ws.tokens = RATE_BURST; ws.tAt = Date.now(); ws.bad = 0;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (data, isBinary) => {
    stats.msgsIn++;
    ws.isAlive = true;
    // rate limit (token bucket)
    const now = Date.now();
    ws.tokens = Math.min(RATE_BURST, ws.tokens + (now - ws.tAt) / 1000 * RATE_PER_SEC); ws.tAt = now;
    if (ws.tokens < 1) { if (++ws.bad > 300) ws.close(1008, 'rate'); return; }
    ws.tokens -= 1;
    if (isBinary) { if (++ws.bad > 20) ws.close(1008, 'bad'); return; }
    const str = data.toString();
    if (str.length > MAX_MSG) return;
    let m;
    try { m = JSON.parse(str); } catch (e) { if (++ws.bad > 20) ws.close(1008, 'bad'); return; }
    if (!m || typeof m !== 'object' || Array.isArray(m)) { if (++ws.bad > 20) ws.close(1008, 'bad'); return; }
    if (typeof m.c === 'string') return handleControl(ws, m);
    // game message: only relayed between the two players of a room
    const room = ws.room; if (!room) return;
    const t = m.t, lim = LIMITS[t];
    if (!lim || str.length > lim) { if (++ws.bad > 20) ws.close(1008, 'bad'); return; }
    if (t === 's' && ws.role !== 'host') return;                                  // only the host sends snapshots
    if ((t === 'in' || t === 'pick') && ws.role !== 'guest') return;                  // only the guest sends inputs
    const o = other(room, ws.role);
    if (o && o.ws) send(o.ws, str);                                                  // forward the original text
  });
  ws.on('close', () => playerDropped(ws));
  ws.on('error', () => {});
  // the game connects with  /?m=create | /?m=join&code=X | /?m=resume&code=X&token=Y  (same as sending the message)
  try {
    const q = new URL(req.url, 'http://x').searchParams, mode = q.get('m');
    if (mode === 'create' || mode === 'join' || mode === 'resume') handleControl(ws, { c: mode, code: q.get('code') || '', token: q.get('token') || '' });
  } catch (e) { /* ignore */ }
});

// keep-alive for dead sockets + cleanup of old lobbies and limiter memory
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) { try { ws.terminate(); } catch (e) {} return; }
    ws.isAlive = false; try { ws.ping(); } catch (e) {}
  });
  const now = Date.now();
  for (const [code, room] of rooms) if (!room.guest && now - room.created > LOBBY_MAX_MS) closeRoom(code, { c: 'closed' });
  for (const [ip, st] of ipStats) { st.create = st.create.filter(t => now - t < 60000); st.join = st.join.filter(t => now - t < 60000); if (!st.create.length && !st.join.length) ipStats.delete(ip); }
}, 25000);

function shutdown() {
  log('shutting down');
  wss.clients.forEach(ws => { try { ws.close(1012, 'restart'); } catch (e) {} });
  setTimeout(() => process.exit(0), 500);
}
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);

server.listen(PORT, HOST, () => log(`Arka server listening on ${HOST}:${PORT}${DEV ? ' (DEV mode)' : ''}`));
