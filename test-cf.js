// Tests the room server through the same URL style the game uses. Usage: node test-cf.js ws://127.0.0.1:8787
const WebSocket = require('ws');
const BASE = process.argv[2] || 'ws://127.0.0.1:8787';
const sleep = ms => new Promise(r => setTimeout(r, ms));
let fails = 0; const ok = (c, n) => { console.log((c ? 'PASS ' : 'FAIL ') + n); if (!c) fails++; };
function connect(qs, origin) {
  return new Promise((res, rej) => {
    const ws = new WebSocket(BASE + '/' + qs, origin ? { headers: { Origin: origin } } : {});
    ws.inbox = []; ws.closed = false; ws.on('message', d => ws.inbox.push(JSON.parse(d.toString()))); ws.on('close', () => ws.closed = true);
    ws.on('open', () => res(ws)); ws.on('error', rej); ws.on('unexpected-response', (q, r) => rej(new Error('HTTP ' + r.statusCode)));
    ws.sendj = o => ws.send(JSON.stringify(o));
    ws.wait = async (f, ms = 2000) => { const t = Date.now(); while (Date.now() - t < ms) { const m = ws.inbox.find(f); if (m) return m; await sleep(25); } return null; };
  });
}
(async () => {
  const h = await fetch(BASE.replace('ws', 'http') + '/health').then(r => r.text()); ok(h === 'ok', '/health');
  let rej = false; try { await connect('?m=create', 'https://evil.example'); } catch (e) { rej = true; } ok(rej, 'foreign Origin rejected');
  const A = await connect('?m=create'); const cr = await A.wait(m => m.c === 'created'); ok(cr && /^[A-Z0-9]{6}$/.test(cr.code), 'create -> 6-char code ' + (cr && cr.code));
  const W = await connect('?m=join&code=ZZZZZZ'); ok(!!(await W.wait(m => m.c === 'err' && m.m === 'nocode')), 'wrong code -> nocode');
  const B = await connect('?m=join&code=' + cr.code.toLowerCase()); const bj = await B.wait(m => m.c === 'joined'); ok(!!bj, 'join works');
  ok(!!(await A.wait(m => m.c === 'peer' && m.up)), 'host told friend joined');
  const C = await connect('?m=join&code=' + cr.code); ok(!!(await C.wait(m => m.c === 'err' && m.m === 'full')), 'third player -> room full');
  A.sendj({ t: 's', S: { x: 1 } }); ok(!!(await B.wait(m => m.t === 's')), 'host snapshot reaches guest');
  B.sendj({ t: 'in', h: [1, 0, 0, 0] }); ok(!!(await A.wait(m => m.t === 'in')), 'guest input reaches host');
  A.inbox.length = 0; B.sendj({ t: 's', S: {} }); await sleep(250); ok(!A.inbox.some(m => m.t === 's'), 'guest cannot send snapshots');
  B.inbox.length = 0; A.sendj({ t: 'in', h: [] }); await sleep(250); ok(!B.inbox.some(m => m.t === 'in'), 'host cannot send inputs');
  A.sendj({ t: 'evil' }); A.sendj({ t: 's', pad: 'x'.repeat(7000) }); await sleep(250); ok(!B.inbox.length, 'unknown type + oversize dropped');
  A.send('not json'); await sleep(100); ok(A.readyState === 1, 'garbage ignored');
  A.inbox.length = 0; B.terminate();
  ok(!!(await A.wait(m => m.c === 'peer' && m.up === false)), 'host told friend dropped');
  const B2 = await connect('?m=resume&code=' + cr.code + '&token=wrong'); ok(!!(await B2.wait(m => m.c === 'err' && m.m === 'gone')), 'resume wrong token refused');
  const B3 = await connect('?m=resume&code=' + cr.code + '&token=' + bj.token); ok(!!(await B3.wait(m => m.c === 'resumed')), 'resume right token works');
  ok(!!(await A.wait(m => m.c === 'peer' && m.up === true)), 'host told friend is back');
  A.sendj({ t: 's', S: { y: 2 } }); ok(!!(await B3.wait(m => m.t === 's')), 'snapshots flow after resume');
  B3.sendj({ c: 'ping' }); ok(!!(await B3.wait(m => m.c === 'pong')), 'ping/pong');
  // flood
  const D = await connect('?m=create'); const dc = await D.wait(m => m.c === 'created'); const E = await connect('?m=join&code=' + dc.code); await E.wait(m => m.c === 'joined');
  for (let i = 0; i < 2000; i++) { try { E.sendj({ t: 'in', h: [0, 0, 0, 0] }); } catch (e) {} } await sleep(800);
  const got = D.inbox.filter(m => m.t === 'in').length; ok(got < 400 && got > 100, 'flood limited (forwarded ' + got + ' of 2000)');
  // leave
  const F = await connect('?m=create'); const fc = await F.wait(m => m.c === 'created'); const G = await connect('?m=join&code=' + fc.code); await G.wait(m => m.c === 'joined');
  F.sendj({ c: 'leave' }); ok(!!(await G.wait(m => m.c === 'closed')), 'leave closes room for the other player');
  const H2 = await connect('?m=join&code=' + fc.code); ok(!!(await H2.wait(m => m.c === 'err' && m.m === 'nocode')), 'closed room can no longer be joined');
  console.log(fails ? fails + ' FAILED' : 'ALL PASSED'); process.exit(fails ? 1 : 0);
})().catch(e => { console.log('ERROR', e); process.exit(1); });
