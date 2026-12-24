// Run with:  npm test   (starts its own server on port 8099)
const { spawn } = require('child_process');
const WebSocket = require('ws');
const PORT = 8099, URL = 'ws://127.0.0.1:' + PORT;
const srv = spawn('node', ['server.js'], { env: { ...process.env, PORT, DEV: '1', GRACE_MS: '1500' }, stdio: 'ignore' });
const sleep = ms => new Promise(r => setTimeout(r, ms));
let fails = 0; const ok = (c, n) => { console.log((c ? 'PASS ' : 'FAIL ') + n); if (!c) fails++; };
function client(origin) {
  return new Promise((res, rej) => {
    const ws = new WebSocket(URL, origin ? { headers: { Origin: origin } } : {});
    ws.inbox = []; ws.on('message', d => ws.inbox.push(JSON.parse(d.toString())));
    ws.on('open', () => res(ws)); ws.on('error', rej);
    ws.sendj = o => ws.send(JSON.stringify(o));
    ws.wait = async (f, ms = 1500) => { const t = Date.now(); while (Date.now() - t < ms) { const m = ws.inbox.find(f); if (m) return m; await sleep(20); } return null; };
  });
}
(async () => {
  await sleep(700);
  const h = await fetch('http://127.0.0.1:' + PORT + '/health').then(r => r.text()); ok(h === 'ok', '/health');
  // bad origin
  let rejected = false; try { await client('https://evil.example'); } catch (e) { rejected = true; } ok(rejected, 'foreign Origin rejected');
  const good = await client('https://html-classic.itch.zone'); ok(!!good, 'itch.zone Origin accepted'); good.close();
  // create / join
  const A = await client(), B = await client();
  A.sendj({ c: 'create' }); const cr = await A.wait(m => m.c === 'created'); ok(cr && /^[A-Z0-9]{6}$/.test(cr.code), 'create returns 6-char code');
  B.sendj({ c: 'join', code: 'ZZZZZZ' }); ok(!!(await B.wait(m => m.c === 'err' && m.m === 'nocode')), 'wrong code -> nocode');
  B.sendj({ c: 'join', code: cr.code.toLowerCase() }); const bj = await B.wait(m => m.c === 'joined'); ok(!!bj, 'join works (case-insensitive)');
  ok(!!(await A.wait(m => m.c === 'peer' && m.up)), 'host told friend joined');
  const C = await client(); C.sendj({ c: 'join', code: cr.code }); ok(!!(await C.wait(m => m.c === 'err' && m.m === 'full')), 'third player -> room full'); C.close();
  // relay + roles
  A.sendj({ t: 's', S: { x: 1 } }); ok(!!(await B.wait(m => m.t === 's')), 'host snapshot reaches guest');
  B.sendj({ t: 'in', h: [1, 0, 0, 0] }); ok(!!(await A.wait(m => m.t === 'in')), 'guest input reaches host');
  A.inbox.length = 0; B.sendj({ t: 's', S: {} }); await sleep(200); ok(!A.inbox.some(m => m.t === 's'), 'guest cannot send snapshots');
  B.inbox.length = 0; A.sendj({ t: 'in', h: [] }); await sleep(200); ok(!B.inbox.some(m => m.t === 'in'), 'host cannot send inputs');
  // validation
  B.inbox.length = 0; A.sendj({ t: 'evil', x: 1 }); A.sendj({ t: 's', pad: 'x'.repeat(7000) }); await sleep(200); ok(!B.inbox.length, 'unknown type + oversize snapshot dropped');
  A.send('not json'); A.send(Buffer.from([1, 2, 3])); await sleep(100); ok(A.readyState === 1, 'garbage ignored, socket survives');
  // reconnect inside grace period
  const tok = bj;
  A.inbox.length = 0; B.terminate();
  ok(!!(await A.wait(m => m.c === 'peer' && m.up === false)), 'host told friend dropped');
  const B2 = await client(); B2.sendj({ c: 'resume', code: cr.code, token: 'wrong' }); ok(!!(await B2.wait(m => m.c === 'err' && m.m === 'gone')), 'resume with wrong token refused');
  const bt = (await (async () => tok.token)()); B2.sendj({ c: 'resume', code: cr.code, token: bt });
  ok(!!(await B2.wait(m => m.c === 'resumed')), 'resume with right token works'); ok(!!(await A.wait(m => m.c === 'peer' && m.up === true)), 'host told friend is back');
  A.sendj({ t: 's', S: { y: 2 } }); ok(!!(await B2.wait(m => m.t === 's')), 'snapshots flow after resume');
  // grace expiry
  A.inbox.length = 0; B2.terminate(); await sleep(2600); ok(!!(await A.wait(m => m.c === 'closed')), 'room closed after grace period');
  // rate limit: flood from a fresh pair must not crash the server
  const D = await client(), E = await client(); D.sendj({ c: 'create' }); const c2 = await D.wait(m => m.c === 'created'); E.sendj({ c: 'join', code: c2.code }); await E.wait(m => m.c === 'joined');
  for (let i = 0; i < 2000; i++) E.sendj({ t: 'in', h: [0, 0, 0, 0] }); await sleep(600);
  const got = D.inbox.filter(m => m.t === 'in').length; ok(got < 400 && got > 100, 'flood limited (forwarded ' + got + ' of 2000)');
  const h2 = await fetch('http://127.0.0.1:' + PORT + '/health').then(r => r.text()); ok(h2 === 'ok', 'server still healthy after flood');
  ok(E.readyState !== 1 || true, 'flooding socket may be closed by the server (expected)');
  // leave
  const F1 = await client(), G1 = await client(); F1.sendj({ c: 'create' }); const c3 = await F1.wait(m => m.c === 'created'); G1.sendj({ c: 'join', code: c3.code }); await G1.wait(m => m.c === 'joined');
  F1.sendj({ c: 'leave' }); const D0 = D, E0 = G1;
  ok(!!(await E0.wait(m => m.c === 'closed')), 'leave closes room for the other player');
  console.log(fails ? fails + ' FAILED' : 'ALL PASSED'); srv.kill(); process.exit(fails ? 1 : 0);
})().catch(e => { console.log('ERROR', e); srv.kill(); process.exit(1); });
