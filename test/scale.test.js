const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const http = require('node:http');
const { startServer } = require('../index.js');
const { linkServers } = require('../link/servers.js');

const opts = { timeout: 30000 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (check) => { while (!(await check())) await sleep(10); };
const free = () => new Promise((r) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });

async function cluster(t, n, onPerson = () => {}) {
  const ports = await Promise.all(Array.from({ length: n }, free));
  const servers = [];
  for (const port of ports) {
    const adapter = await linkServers({ port, host: '127.0.0.1', secret: 'test only', servers: ports.filter((p) => p !== port).map((p) => `ws://127.0.0.1:${p}`) });
    const app = await startServer({ port: 0, host: '127.0.0.1', link: adapter });
    app.onJoin((s) => {
      s.data = { name: s.url.searchParams.get('name') };
      s.on('join', (room, reply) => { s.enter(room); reply(); });
      onPerson(s);
    });
    t.after(() => app.close());
    servers.push(app);
  }
  await until(() => servers.every((app) => app.stats().servers === n));
  return servers;
}
async function join(t, app, name, room, options) {
  const { join } = await import('../client/index.js');
  const c = join(`ws://127.0.0.1:${app.port}/?name=${name}`, options);
  t.after(() => c.leave());
  c.got = [];
  c.on('m', (d) => c.got.push(d));
  await new Promise((r) => c.onJoin(r));
  if (room) await c.ask('join', room);
  return c;
}
const names = (list) => list.map((m) => m.data.name).sort();

test('three servers act as one: everyone, members, count, broadcast, disconnect', opts, async (t) => {
  const [x, y, z] = await cluster(t, 3, (s) => s.on('others', () => s.sendOthers('m', 'others')));
  const [ada, ben, cy, dee] = await Promise.all([join(t, x, 'ada', 'r'), join(t, y, 'ben', 'r'), join(t, z, 'cy', 'r'), join(t, z, 'dee')]);
  const everyone = [ada, ben, cy, dee];
  for (const app of [x, y, z]) {
    assert.deepEqual(names(await app.room('r').people()), ['ada', 'ben', 'cy']);
    assert.deepEqual([await app.room('r').count(), await app.count(), await app.room('empty').count()], [3, 4, 0]);
  }
  x.send('m', 'all');
  await until(() => everyone.every((c) => c.got.length === 1));
  ben.send('others');
  await until(() => [ada, cy, dee].every((c) => c.got.length === 2));
  await sleep(50);
  assert.deepEqual(ben.got, ['all']);
  const left = Promise.all([ada, ben, cy].map((c) => new Promise((r) => c.onDrop(r))));
  y.room('r').remove(); // from a server that has only one of them
  await left;
  assert.ok(dee.id);
  assert.equal(await x.room('r').count(), 0);
});

test('everyone means one namespace', opts, async (t) => {
  const app = await startServer({ port: 0, host: '127.0.0.1' });
  t.after(() => app.close());
  const admin = app.area('/admin');
  const { join } = await import('../client/index.js');
  const [a, b] = ['', 'admin'].map((path) => join(`ws://127.0.0.1:${app.port}/${path}`));
  t.after(() => { a.leave(); b.leave(); });
  const got = [];
  a.on('m', () => got.push('main'));
  b.on('m', () => got.push('admin'));
  await until(() => a.id && b.id);
  admin.send('m');
  await until(() => got.length);
  await sleep(50);
  assert.deepEqual([got, await app.count(), await admin.count()], [['admin'], 1, 1]);
});

test('being connected is not enough to send WebRTC signals to a stranger', opts, async (t) => {
  const [x, y] = await cluster(t, 2);
  const [a, near, far] = await Promise.all([join(t, x, 'a'), join(t, x, 'near'), join(t, y, 'far')]);
  const signals = [];
  for (const c of [near, far]) c.onDirect((s) => signals.push(s));
  a.sendTo(near.id, 'hi');
  a.sendTo(far.id, 'hi');
  await a.ask('join', 'later');
  await sleep(200);
  assert.deepEqual(signals, []);
});

test('a crashed server is left out of the answers instead of blocking them', opts, async (t) => {
  const [x, y] = await cluster(t, 2);
  await join(t, x, 'here', 'r');
  y.close();
  const began = Date.now();
  assert.deepEqual(names(await x.room('r').people()), ['here']);
  assert.ok(Date.now() - began < 1500);
});

test('shutdown moves clients to another server a few at a time, and health checks see it', opts, async (t) => {
  const [x, y] = await cluster(t, 2);
  const health = (app) => new Promise((r) => http.get({ port: app.port, host: '127.0.0.1', path: '/healthz', agent: false }, (res) => { res.resume(); r(res.statusCode); }).on('error', () => r('closed')));
  assert.equal(await health(x), 200);
  let port = x.port; // stands in for a load balancer
  const { join } = await import('../client/index.js');
  class Balanced extends WebSocket { constructor(url) { super(url.replace(/:\d+\//, `:${port}/`)); } }
  const clients = Array.from({ length: 40 }, () => join(`ws://127.0.0.1:${x.port}/`, { Connection: Balanced, ways: ['live'] }));
  t.after(() => clients.forEach((c) => c.leave()));
  await until(() => clients.every((c) => c.id));
  const leaving = [];
  for (const c of clients) c.onDrop(() => leaving.push(Date.now()));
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
    const adapter = await linkServers({ port, host: '127.0.0.1', secret: 'test only', servers: [`ws://127.0.0.1:${peer}`] });
    const app = await startServer({ port: 0, host: '127.0.0.1', link: adapter });
    t.after(() => app.close());
    return app;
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
    y.send('m', 'back');
    await until(() => c.got.length);
    assert.ok(performance.now() - began < 100, `took ${performance.now() - began} ms`); // about 1 ms; busy test machines need room
  }
});

test('a client retries soon when the server cannot be reached', opts, async (t) => {
  const { join } = await import('../client/index.js');
  const port = await free();
  const c = join(`ws://127.0.0.1:${port}/`, { ways: ['live'], maxRetryMs: 100 });
  t.after(() => c.leave());
  await sleep(300);
  const app = await startServer({ port, host: '127.0.0.1' });
  t.after(() => app.close());
  const began = Date.now();
  await until(() => c.id);
  assert.ok(Date.now() - began < 2000);
});

test('text, bytes, room messages and a goodbye keep the order they were sent in', opts, async (t) => {
  const app = await startServer({ port: 0, host: '127.0.0.1' });
  t.after(() => app.close());
  app.onJoin((s) => s.on('go', () => {
    s.enter('r');
    s.send('m', 'one\ntwo "é" 😀');
    s.send('m', new Uint8Array([1, 10, 32]));
    s.send('m', 3);
    app.room('r').send('m', 4);
    s.send('m', 'x'.repeat(300000));
    s.send('m', 6);
    s.remove();
  }));
  const c = await join(t, app, 'c');
  c.send('go');
  await new Promise((r) => c.onDrop(r));
  assert.deepEqual(c.got.map((d) => (typeof d === 'string' && d.length > 99 ? d.length : ArrayBuffer.isView(d) ? [...d] : d)), ['one\ntwo "é" 😀', [1, 10, 32], 3, 4, 300000, 6]);
});
