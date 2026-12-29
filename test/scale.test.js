const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http = require('node:http');
const { createServer } = require('../index.js');
const { meshAdapter } = require('../adapter/mesh.js');

const opts = { timeout: 30000 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (check) => { while (!(await check())) await sleep(10); };
const free = () => new Promise((r) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });

async function cluster(t, n, onSocket = () => {}) {
  const ports = await Promise.all(Array.from({ length: n }, free));
  const servers = [];
  for (const port of ports) {
    const adapter = await meshAdapter({ port, host: '127.0.0.1', secret: 'test only', peers: ports.filter((p) => p !== port).map((p) => `ws://127.0.0.1:${p}`) });
    const io = await createServer({ port: 0, host: '127.0.0.1', adapter });
    io.on('connection', (s) => {
      s.data = { name: s.url.searchParams.get('name') };
      s.on('join', (room, reply) => { s.join(room); reply(); });
      onSocket(s);
    });
    t.after(() => io.close());
    servers.push(io);
  }
  await until(() => servers.every((io) => io.stats().servers === n));
  return servers;
}
async function join(t, io, name, room, options) {
  const { connect } = await import('../client/index.js');
  const c = connect(`ws://127.0.0.1:${io.port}/?name=${name}`, options);
  t.after(() => c.close());
  c.got = [];
  c.on('m', (d) => c.got.push(d));
  await new Promise((r) => c.on('connect', r));
  if (room) await c.request('join', room);
  return c;
}
const names = (list) => list.map((m) => m.data.name).sort();

test('three servers act as one: everyone, members, count, broadcast, disconnect', opts, async (t) => {
  const [x, y, z] = await cluster(t, 3, (s) => s.on('others', () => s.broadcast.emit('m', 'others')));
  const [ada, ben, cy, dee] = await Promise.all([join(t, x, 'ada', 'r'), join(t, y, 'ben', 'r'), join(t, z, 'cy', 'r'), join(t, z, 'dee')]);
  const everyone = [ada, ben, cy, dee];
  for (const io of [x, y, z]) {
    assert.deepEqual(names(await io.to('r').members()), ['ada', 'ben', 'cy']);
    assert.deepEqual([await io.to('r').count(), await io.count(), await io.to('empty').count()], [3, 4, 0]);
  }
  x.emit('m', 'all');
  await until(() => everyone.every((c) => c.got.length === 1));
  ben.emit('others');
  await until(() => [ada, cy, dee].every((c) => c.got.length === 2));
  await sleep(50);
  assert.deepEqual(ben.got, ['all']);
  const left = Promise.all([ada, ben, cy].map((c) => new Promise((r) => c.on('disconnect', r))));
  y.to('r').disconnect(); // from a server that has only one of them
  await left;
  assert.ok(dee.id);
  assert.equal(await x.to('r').count(), 0);
});

test('everyone means one namespace', opts, async (t) => {
  const io = await createServer({ port: 0, host: '127.0.0.1' });
  t.after(() => io.close());
  const admin = io.of('/admin');
  const { connect } = await import('../client/index.js');
  const [a, b] = ['', 'admin'].map((path) => connect(`ws://127.0.0.1:${io.port}/${path}`));
  t.after(() => { a.close(); b.close(); });
  const got = [];
  a.on('m', () => got.push('main'));
  b.on('m', () => got.push('admin'));
  await until(() => a.id && b.id);
  admin.emit('m');
  await until(() => got.length);
  await sleep(50);
  assert.deepEqual([got, await io.count(), await admin.count()], [['admin'], 1, 1]);
});

test('being connected is not enough to send WebRTC signals to a stranger', opts, async (t) => {
  const [x, y] = await cluster(t, 2);
  const [a, near, far] = await Promise.all([join(t, x, 'a'), join(t, x, 'near'), join(t, y, 'far')]);
  const signals = [];
  for (const c of [near, far]) c.on('signal', (s) => signals.push(s));
  a.signal(near.id, 'hi');
  a.signal(far.id, 'hi');
  await a.request('join', 'later');
  await sleep(200);
  assert.deepEqual(signals, []);
});

test('a crashed server is left out of the answers instead of blocking them', opts, async (t) => {
  const [x, y] = await cluster(t, 2);
  await join(t, x, 'here', 'r');
  y.close();
  const began = Date.now();
  assert.deepEqual(names(await x.to('r').members()), ['here']);
  assert.ok(Date.now() - began < 1500);
});

test('shutdown moves clients to another server a few at a time, and health checks see it', opts, async (t) => {
  const [x, y] = await cluster(t, 2);
  const health = (io) => new Promise((r) => http.get({ port: io.port, host: '127.0.0.1', path: '/healthz', agent: false }, (res) => { res.resume(); r(res.statusCode); }).on('error', () => r('closed')));
  assert.equal(await health(x), 200);
  let port = x.port; // stands in for a load balancer
  const { connect } = await import('../client/index.js');
  class Balanced extends WebSocket { constructor(url) { super(url.replace(/:\d+\//, `:${port}/`)); } }
  const clients = Array.from({ length: 40 }, () => connect(`ws://127.0.0.1:${x.port}/`, { WebSocketImpl: Balanced, transports: ['ws'] }));
  t.after(() => clients.forEach((c) => c.close()));
  await until(() => clients.every((c) => c.id));
  const leaving = [];
  for (const c of clients) c.on('disconnect', () => leaving.push(Date.now()));
  port = y.port;
  await x.shutdown(1000);
  assert.equal(await health(x), 'closed');
  assert.equal(leaving.length, 40);
  assert.ok(leaving.at(-1) - leaving[0] > 500, 'they all left at once');
  await until(async () => (await y.count()) === 40);
  assert.equal(y.stats().servers, 1);
});

test('a server that comes back is heard by the others at once', opts, async (t) => {
  const [a, b] = [await free(), await free()];
  const boot = async (port, peer) => {
    const adapter = await meshAdapter({ port, host: '127.0.0.1', secret: 'test only', peers: [`ws://127.0.0.1:${peer}`] });
    const io = await createServer({ port: 0, host: '127.0.0.1', adapter });
    t.after(() => io.close());
    return io;
  };
  const x = await boot(a, b);
  let y = await boot(b, a);
  const c = await join(t, x, 'c');
  for (const down of [50, 1500]) { // the second is long enough for slow retries
    y.close();
    await sleep(down);
    y = await boot(b, a);
    c.got.length = 0;
    const began = performance.now();
    y.emit('m', 'back');
    await until(() => c.got.length);
    assert.ok(performance.now() - began < 100, `took ${performance.now() - began} ms`); // about 1 ms; busy test machines need room
  }
});

test('a client retries soon when the server cannot be reached', opts, async (t) => {
  const { connect } = await import('../client/index.js');
  const port = await free();
  const c = connect(`ws://127.0.0.1:${port}/`, { transports: ['ws'], maxRetryMs: 100 });
  t.after(() => c.close());
  await sleep(300);
  const io = await createServer({ port, host: '127.0.0.1' });
  t.after(() => io.close());
  const began = Date.now();
  await until(() => c.id);
  assert.ok(Date.now() - began < 2000);
});

test('text, bytes, room messages and a goodbye keep the order they were sent in', opts, async (t) => {
  const io = await createServer({ port: 0, host: '127.0.0.1' });
  t.after(() => io.close());
  io.on('connection', (s) => s.on('go', () => {
    s.join('r');
    s.emit('m', 'one\ntwo "é" 😀');
    s.emit('m', new Uint8Array([1, 10, 32]));
    s.emit('m', 3);
    io.to('r').emit('m', 4);
    s.emit('m', 'x'.repeat(300000));
    s.emit('m', 6);
    s.disconnect();
  }));
  const c = await join(t, io, 'c');
  c.emit('go');
  await new Promise((r) => c.on('disconnect', r));
  assert.deepEqual(c.got.map((d) => (typeof d === 'string' && d.length > 99 ? d.length : ArrayBuffer.isView(d) ? [...d] : d)), ['one\ntwo "é" 😀', [1, 10, 32], 3, 4, 300000, 6]);
});
