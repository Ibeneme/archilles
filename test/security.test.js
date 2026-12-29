// Each test is an attack that worked, or nearly worked, on version 0.2.0.
const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http = require('node:http');
const { createServer } = require('../index.js');

const opts = { timeout: 20000 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (check) => { while (!check()) await sleep(10); };

async function start(t, options = {}) {
  const io = await createServer({ port: 0, host: '127.0.0.1', ...options });
  t.after(() => io.close());
  return io;
}
// A WebSocket client that can refuse to read.
async function attacker(t, io, path = '/', headers = '') {
  const s = net.connect(io.port, '127.0.0.1');
  t.after(() => s.destroy());
  s.on('error', () => {});
  s.write(`GET ${path} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n${headers}\r\n`);
  await new Promise((r) => s.once('data', r));
  const frame = (op, body) => {
    const size = body.length < 126 ? [0x80 | body.length] : [0x80 | 126, body.length >> 8, body.length & 255];
    return Buffer.concat([Buffer.from([0x80 | op, ...size, 0, 0, 0, 0]), body]); // a mask of zeros changes nothing
  };
  s.text = (text) => s.write(frame(1, Buffer.from(text)));
  s.ping = (n) => s.write(Buffer.concat(Array(n).fill(frame(9, Buffer.alloc(125)))));
  return s;
}

test('a banned client cannot keep acting by refusing to read', opts, async (t) => {
  const io = await start(t);
  let socket, after = 0, gone = false, banned = false;
  io.on('connection', (s) => {
    socket = s;
    s.on('m', () => { if (banned) after++; });
    s.on('disconnect', () => { gone = true; });
  });
  const a = await attacker(t, io);
  await until(() => socket);
  a.pause();
  for (let i = 0; i < 100; i++) socket.emit('fill', 'x'.repeat(60000)); // the close message waits behind this
  await sleep(100);
  a.text('["m"]');
  banned = true;
  socket.disconnect();
  for (let i = 0; i < 20; i++) { a.text('["m"]'); await sleep(20); }
  assert.equal(after, 0);
  await until(() => gone);
});

test('pings from a client that never reads do not pile up in memory', opts, async (t) => {
  const io = await start(t, { maxMessagesPerSecond: 1e6 });
  let socket, gone = false;
  io.on('connection', (s) => { socket = s; s.on('disconnect', () => { gone = true; }); });
  const a = await attacker(t, io);
  await until(() => socket);
  a.pause();
  const before = process.memoryUsage.rss();
  for (let i = 0; i < 400 && !gone; i++) { a.ping(2000); if (a.writableNeedDrain) await Promise.race([new Promise((r) => a.once('drain', r)), sleep(2000)]); }
  const grown = (process.memoryUsage.rss() - before) / 1e6;
  assert.ok(grown < 60, `memory grew by ${grown.toFixed(0)} MB`); // 100 MB of pings
});

test('messages waiting for a slow client are limited in bytes, not only in number', opts, async (t) => {
  const io = await start(t, { maxQueueBytes: 2e6 });
  let socket, gone = false;
  io.on('connection', (s) => { socket = s; s.on('disconnect', () => { gone = true; }); });
  const a = await attacker(t, io);
  await until(() => socket);
  a.pause();
  let sent = 0;
  while (!gone && sent < 200) { socket.emit('m', 'x'.repeat(1e6)); sent++; await sleep(2); }
  assert.ok(sent < 30, `the server held ${sent} MB for one client`);
});

test('a page of saved messages has a limited size', opts, async (t) => {
  const { connect } = await import('../client/index.js');
  const rows = Array.from({ length: 100 }, (_, i) => [i + 1, 'x'.repeat(60000)]);
  const store = { append: () => 101, read: (_, after, limit) => rows.slice(after, after + limit) };
  const io = await start(t, { store, authorizeStream: () => true });
  let largest = 0;
  class Spy extends WebSocket { set onmessage(fn) { super.onmessage = (e) => { largest = Math.max(largest, e.data.length); fn(e); }; } }
  const c = connect(`ws://127.0.0.1:${io.port}/`, { WebSocketImpl: Spy });
  t.after(() => c.close());
  const got = [];
  c.subscribe('s', (_, seq) => got.push(seq));
  await until(() => got.length === 100);
  assert.deepEqual(got, rows.map(([seq]) => seq));
  assert.ok(largest < 1.2e6, `${largest} bytes in one message`);
});

test('a client flood cannot outrun JavaScript and fill the memory', opts, async (t) => {
  const io = await start(t, { maxMessagesPerSecond: 1e6 });
  let seen = 0;
  io.on('connection', (s) => s.on('m', () => { seen++; }));
  const child = require('node:child_process').spawn(process.execPath, ['-e', `
    const m = Buffer.concat([Buffer.from([0x81, 0xfe, 0xea, 0x60, 0, 0, 0, 0]), Buffer.from('["m","' + 'x'.repeat(59992) + '"]')]);
    for (let c = 0; c < 4; c++) {
      const s = require('node:net').connect(${io.port}, '127.0.0.1'); s.on('error', () => {}); s.resume();
      s.write('GET / HTTP/1.1\\r\\nHost: x\\r\\nUpgrade: websocket\\r\\nConnection: Upgrade\\r\\nSec-WebSocket-Version: 13\\r\\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\\r\\n\\r\\n');
      const go = () => { while (s.write(m)); s.once('drain', go); }; setTimeout(go, 300);
    }`]);
  t.after(() => child.kill('SIGKILL'));
  await until(() => seen > 0);
  const end = Date.now() + 3000;
  let most = 0; // what waits for JavaScript, because process memory depends on when garbage is collected
  while (Date.now() < end) {
    const busy = Date.now() + 200;
    while (Date.now() < busy); // slow JavaScript
    most = Math.max(most, (io.stats().received - seen) * 60000 / 1e6);
    await new Promise(setImmediate);
  }
  assert.ok(most < 200, `${most.toFixed(0)} MB waiting`);
});

test('an odd path cannot reach a namespace that a proxy blocks', opts, async (t) => {
  const io = await start(t);
  const reached = [];
  io.of('/admin').on('connection', () => reached.push('admin'));
  io.on('connection', () => reached.push('main'));
  await attacker(t, io, '//x/admin');
  await until(() => reached.length);
  assert.deepEqual(reached, ['main']);
});

test('losing permission for a stream stops its live messages', opts, async (t) => {
  let allowed = true, seq = 0;
  const io = await start(t, { store: { append: () => ++seq, read: () => [] }, authorizeStream: () => allowed });
  const ws = new WebSocket(`ws://127.0.0.1:${io.port}/`);
  t.after(() => ws.close());
  const got = [];
  ws.onmessage = ({ data }) => got.push(data);
  await until(() => got.length === 1);
  ws.send('[5,"s",0]');
  await until(() => got.length === 2);
  allowed = false;
  ws.send('[5,"s",0]');
  await until(() => got.length === 3);
  await io.append('s', 'secret');
  await sleep(200);
  assert.equal(got.length, 3);
});

test('a handler that throws nothing at all does not crash the server', opts, async (t) => {
  t.mock.method(console, 'error', () => {});
  const io = await start(t);
  io.on('connection', (s) => { s.on('bad', () => Promise.reject()); s.on('echo', (d, reply) => reply(d)); });
  const { connect } = await import('../client/index.js');
  const c = connect(`ws://127.0.0.1:${io.port}/`);
  t.after(() => c.close());
  await new Promise((r) => c.on('connect', r));
  await assert.rejects(c.request('bad'), /server failed/);
  assert.equal(await c.request('echo', 1), 1);
});

test('random and malformed input never stops the server', opts, async (t) => {
  t.mock.method(console, 'error', () => {});
  const io = await start(t, { maxMessagesPerSecond: 1e6, store: { append: () => 1, read: () => [] }, authorizeStream: () => true });
  io.on('connection', (s) => { s.join('r'); s.on('echo', (d, reply) => { reply(d); io.to('r').emit('all', d); }); });
  const deep = '['.repeat(30000) + ']'.repeat(30000);
  const parts = ['[', ']', '{', '"', ',', 'null', '-1', '1e999', '"__proto__"', '"constructor"', '"echo"', '\\u0000', '\\ud800', '2', '5', '6', '8', '{"b":1}'];
  const pick = () => parts[Math.floor(Math.random() * parts.length)];
  for (let i = 0; i < 40; i++) {
    const a = await attacker(t, io);
    a.resume();
    a.text(`["echo",${deep},1]`);
    for (let j = 0; j < 50; j++) a.text((j % 2 ? '[' : '') + Array.from({ length: 6 }, pick).join(''));
    a.write(Buffer.from(Array.from({ length: 200 }, () => Math.floor(Math.random() * 256))));
  }
  const status = (method, query, body) => new Promise((r) => {
    const q = http.request({ port: io.port, host: '127.0.0.1', method, path: `/?_oxi=${query}` }, (res) => { res.resume(); r(res.statusCode); });
    q.end(method === 'POST' ? body : undefined); // a GET with a body would garble the next request on the connection
  });
  for (const [m, q] of [['POST', 'x'], ['GET', 'x.0'], ['GET', '.0'], ['PUT', 'poll'], ['GET', '%00.1'], ['POST', '.close']]) assert.equal(await status(m, q, '[]'), 404);
  const { connect } = await import('../client/index.js');
  const c = connect(`ws://127.0.0.1:${io.port}/`);
  t.after(() => c.close());
  await new Promise((r) => c.on('connect', r));
  assert.equal(await c.request('echo', 'alive'), 'alive');
});

test('one client reading large pages again and again is slowed down', opts, async (t) => {
  let reads = 0;
  const row = 'x'.repeat(60000);
  const store = { append: () => 1, read: () => { reads++; return Array.from({ length: 100 }, (_, i) => [i + 1, row]); } };
  const io = await start(t, { store, authorizeStream: () => true });
  const ws = new WebSocket(`ws://127.0.0.1:${io.port}/`);
  t.after(() => ws.close());
  ws.onmessage = () => {};
  await new Promise((r) => { ws.onopen = r; });
  for (let i = 0; i < 100; i++) ws.send('[5,"s",0]');
  await sleep(1500);
  assert.ok(reads > 5 && reads < 25, `${reads} reads in 1.5 seconds`);
});

test('authorize sees headers and address, and origins keeps other websites out', opts, async (t) => {
  const seen = [], users = [];
  const io = await start(t, {
    origins: ['https://good.example'],
    authorize: (url, { headers, ip }) => { seen.push([headers.cookie, headers['x-many'], ip]); return headers.cookie === 'a=1; b=2' && { id: 7 }; },
  });
  io.on('connection', (s) => users.push([s.user.id, s.headers.cookie, s.ip]));
  const cookies = 'Cookie: a=1\r\nCookie: b=2\r\nX-Many: 1\r\nX-Many: 2\r\n';
  const answer = (s) => new Promise((r) => s.on('data', (d) => r(d.toString())));
  for (const bad of ['Origin: https://evil.example\r\n', 'Origin: null\r\n', 'Sec-Fetch-Site: cross-site\r\n']) {
    const a = await attacker(t, io, '/', cookies + bad);
    assert.match(await answer(a), /\[4\]/);
  }
  assert.deepEqual([seen, users], [[], []]);
  await attacker(t, io, '/', `${cookies}Origin: https://good.example\r\n`);
  await until(() => users.length === 1);
  await attacker(t, io, '/', cookies); // not a browser
  await until(() => users.length === 2);
  assert.deepEqual(seen[0], ['a=1; b=2', '1, 2', '127.0.0.1']);
  assert.deepEqual(users[0], [7, 'a=1; b=2', '127.0.0.1']);
});

test('maxClients refuses newcomers and lets a dropped client back in', opts, async (t) => {
  const { connect } = await import('../client/index.js');
  const io = await start(t, { maxClients: 2, recoverMs: 5000 });
  const sockets = [];
  class Spy extends WebSocket { constructor(...a) { super(...a); sockets.push(this); } }
  const join = async (options) => { const c = connect(`ws://127.0.0.1:${io.port}/`, options); t.after(() => c.close()); await new Promise((r) => c.on('connect', r)); return c; };
  const a = await join({ WebSocketImpl: Spy });
  const b = await join();
  const status = () => new Promise((r) => http.get({ port: io.port, host: '127.0.0.1', path: '/?_oxi=poll' }, (res) => { res.resume(); r(res.statusCode); }));
  assert.equal(await status(), 503);
  const { id } = a;
  const back = new Promise((r) => a.on('connect', r));
  sockets[0].onclose(); // the client thinks the network dropped, the server still has the old connection
  await back;
  assert.deepEqual([a.id, a.recovered], [id, true]);
  b.close();
  await sleep(200);
  await join();
});

test('a server without authorize on a public address warns', opts, async (t) => {
  const warn = t.mock.method(console, 'warn', () => {});
  await start(t);
  assert.equal(warn.mock.callCount(), 0);
  await start(t, { host: '0.0.0.0' });
  assert.match(warn.mock.calls[0].arguments[0], /no authorize/);
});
