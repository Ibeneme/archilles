const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { fork, execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { once } = require('node:events');
const { startServer } = require('../index.js');
const { saveToFile } = require('../save/file.js');
const { linkServers } = require('../link/servers.js');

const opts = { timeout: 20000 };
const listen = (c, name, fn) => (typeof c[name] === 'function' ? c[name](fn) : c.on(name, fn));
const next = (s, name) => new Promise((resolve) => { const off = listen(s, name, (d) => { off?.(); resolve(d); }); });
const until = async (check) => { while (!check()) await new Promise((r) => setTimeout(r, 10)); };
const collect = (c, name) => { const got = []; listen(c, name, (d) => got.push(d)); return got; };
const range = (n, from = 1) => Array.from({ length: n }, (_, i) => i + from);

async function start(t, options = {}, onPerson = () => {}) {
  const app = await startServer({ port: 0, host: '127.0.0.1', ...options });
  t.after(() => app.close());
  app.onJoin((s) => {
    s.on('join', (room, reply) => { s.enter(room); reply('ok'); });
    s.on('echo', (data, reply) => reply(data));
    s.on('fail', () => { throw new Error('expected by test'); });
    onPerson(s);
  });
  return app;
}
async function client(t, port, options, query = '') {
  const { join } = await import('../client/index.js');
  const c = join(`ws://127.0.0.1:${port}${query || '/'}`, options);
  t.after(() => c.leave());
  return c;
}
async function online(...args) { const c = await client(...args); await next(c, 'onJoin'); return c; }
function tmp() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'archilles-'));
  // At exit, because Windows cannot delete a database that is still open.
  process.on('exit', () => { try { fs.rmSync(dir, { recursive: true, force: true }); } catch {} });
  return path.join(dir, 'log.db');
}
// A TCP proxy whose connections can be cut without a goodbye, like a phone losing signal.
async function proxy(t, port) {
  const pairs = new Set();
  const p = { blocked: false, cut: () => pairs.forEach((s) => s.destroy()) };
  const server = net.createServer((a) => {
    if (p.blocked) return a.destroy();
    const b = net.connect(port, '127.0.0.1');
    for (const s of [a, b]) { pairs.add(s); s.on('error', () => {}); s.on('close', () => { pairs.delete(s); a.destroy(); b.destroy(); }); }
    a.pipe(b).pipe(a);
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  t.after(() => { p.cut(); server.close(); });
  p.port = server.address().port;
  return p;
}

for (const ways of [['live'], ['http']]) {
  test(`${ways}: events, replies both ways, binary and rooms`, opts, async (t) => {
    let server;
    const app = await start(t, {}, (s) => { server = s; });
    const c = await online(t, app.port, { ways });
    c.on('question', (d, reply) => reply(d + 1));
    assert.equal(await server.ask('question', 41), 42);
    assert.equal(await c.ask('echo', 'héllo'), 'héllo');
    const bytes = Uint8Array.from(range(256, 0));
    assert.deepEqual(new Uint8Array(await c.ask('echo', bytes)), bytes);
    await c.ask('join', 'r');
    const got = collect(c, 'm');
    for (const i of range(200)) app.room('r').send('m', i);
    app.room('r').send('m', bytes.buffer);
    await until(() => got.length === 201);
    assert.deepEqual(got.slice(0, 200), range(200));
    assert.deepEqual(new Uint8Array(got[200]), bytes);
    const gone = next(server, 'onLeave');
    c.leave();
    await gone;
  });
}

test('falls back to polling when WebSocket is blocked', opts, async (t) => {
  const app = await start(t);
  class Blocked { constructor() { setTimeout(() => this.onclose()); } close() {} }
  const c = await online(t, app.port, { Connection: Blocked });
  assert.equal(await c.ask('echo', 1), 1);
});

test('a short network drop loses nothing and keeps rooms', opts, async (t) => {
  let disconnects = 0;
  const app = await start(t, { rememberMs: 5000 }, (s) => s.onLeave(() => disconnects++));
  const p = await proxy(t, app.port);
  const c = await online(t, p.port);
  const id = c.id;
  await c.ask('join', 'r');
  const got = collect(c, 'm');
  for (const i of range(50)) app.room('r').send('m', i); // may be lost in flight
  const dropped = next(c, 'onDrop');
  p.cut();
  for (const i of range(50, 51)) app.room('r').send('m', i);
  await dropped;
  c.send('echo', 'queued while offline');
  await next(c, 'onJoin');
  await c.ask('echo', 1);
  assert.deepEqual([c.id, c.remembered, disconnects], [id, true, 0]);
  assert.deepEqual(got, range(100));
});

test('a long drop ends the session', opts, async (t) => {
  let gone;
  const ended = new Promise((r) => { gone = r; });
  const app = await start(t, { rememberMs: 100 }, (s) => s.onLeave(gone));
  const p = await proxy(t, app.port);
  const c = await online(t, p.port);
  const id = c.id;
  p.blocked = true;
  p.cut();
  await ended;
  p.blocked = false;
  await next(c, 'onJoin');
  assert.equal(c.remembered, false);
  assert.notEqual(c.id, id);
});

test('messages sent while offline go out after connecting, up to the limit', opts, async (t) => {
  const got = [];
  const app = await start(t, {}, (s) => s.on('m', (d) => got.push(d)));
  const c = await client(t, app.port, { maxWaiting: 2 });
  assert.deepEqual([c.send('m', 1), c.send('m', 2), c.send('m', 3)], [true, true, false]);
  await until(() => got.length === 2);
  assert.deepEqual(got, [1, 2]);
});

test('namespaces keep rooms apart and middleware can refuse', opts, async (t) => {
  const app = await start(t);
  const admin = app.area('/admin');
  admin.check(async (s) => s.url.searchParams.get('key') === 'yes');
  admin.onJoin((s) => s.enter('r'));
  const main = await online(t, app.port);
  await main.ask('join', 'r');
  const boss = await online(t, app.port, {}, '/admin?key=yes');
  const [a, b] = [collect(main, 'm'), collect(boss, 'm')];
  app.room('r').send('m', 'main');
  admin.room('r').send('m', 'admin');
  await until(() => a.length && b.length);
  assert.deepEqual([a, b], [['main'], ['admin']]);
  const bad = await client(t, app.port, {}, '/admin?key=no');
  await next(bad, 'onRefused');
  assert.equal(bad.id, null);
  app.area('/forgot').check(() => {}); // no answer is not a yes
  await next(await client(t, app.port, {}, '/forgot'), 'onRefused');
});

test('saved messages: history in pages, live, no duplicates, permissions', opts, async (t) => {
  const store = saveToFile(tmp());
  t.after(() => store.close());
  const allowTopic = (s, stream, action) => stream === 'news' || (stream === 'readonly' && action === 'read');
  const app = await start(t, { save: store, allowTopic });
  for (const i of range(250)) await app.save('news', i);
  const c = await online(t, app.port);
  const got = [];
  c.follow('news', (d, seq) => got.push([d, seq]), { after: 10 });
  await until(() => got.length === 240);
  assert.equal(await c.save('news', 251, { id: 'same' }), 251);
  assert.equal(await c.save('news', 251, { id: 'same' }), 251);
  await app.save('news', 252);
  await until(() => got.length >= 242);
  await c.ask('echo', 1);
  assert.deepEqual(got, range(242, 11).map((i) => [i, i]));
  await assert.rejects(c.save('readonly', 1), /refused/);
  const refused = next(c, 'onRefused');
  c.follow('secret', () => assert.fail('must not deliver'));
  assert.equal(await refused, 'secret');
});

test('pruning old saved messages does not break readers or numbering', opts, async (t) => {
  const store = saveToFile(tmp());
  t.after(() => store.close());
  const app = await start(t, { save: store, allowTopic: () => true });
  for (const i of range(20)) await app.save('s', i);
  store.keepNewest('s', 5);
  const c = await online(t, app.port);
  const got = [];
  c.follow('s', (d) => got.push(d), { after: 3 });
  await until(() => got.length === 5);
  assert.equal(await app.save('s', 21), 21);
  await until(() => got.length === 6);
  assert.deepEqual(got, range(6, 16));
});

test('publishing many messages at once stays under the rate limit', opts, async (t) => {
  const store = saveToFile(tmp());
  t.after(() => store.close());
  const app = await start(t, { save: store, allowTopic: () => true });
  const c = await online(t, app.port);
  const { id } = c;
  assert.deepEqual(await Promise.all(range(150).map((i) => c.save('s', i))), range(150));
  assert.equal(c.id, id, 'hit the rate limit');
});

test('saved messages survive kill -9 in the middle of sending', opts, async (t) => {
  const file = tmp();
  const run = async (port) => {
    const child = fork(path.join(__dirname, 'clients', 'crash-server.js'), [file, port]);
    t.after(() => child.kill());
    const [bound] = await once(child, 'message');
    return { child, port: bound };
  };
  const first = await run(0);
  const [a, b] = [await online(t, first.port), await online(t, first.port)];
  const got = [];
  b.follow('s', (d) => got.push(d));
  const sent = range(100).map((i) => a.save('s', i));
  await sent[30];
  first.child.kill('SIGKILL');
  await next(b, 'onDrop');
  await run(first.port);
  await Promise.all(sent);
  await until(() => got.length >= 100);
  await b.ask('echo', 1);
  assert.deepEqual([...got].sort((x, y) => x - y), range(100));
});

// Set ARCHILLES_CLIENTS to run other-language clients, e.g. '{"python":["python3","test/clients/conformance.py"]}'
for (const [name, [command, ...args]] of Object.entries(JSON.parse(process.env.ARCHILLES_CLIENTS ?? '{}'))) {
  test(`${name} client`, { timeout: 30000 }, async (t) => {
    const store = saveToFile(tmp());
    t.after(() => store.close());
    let p;
    const app = await start(t, { rememberMs: 5000, save: store, allowTopic: () => true }, (s) => {
      s.on('ask me', async (_, reply) => reply(await s.ask('question', 41)));
      s.on('cut', () => { p.cut(); for (const i of range(10)) s.send('m', i); });
    });
    p = await proxy(t, app.port);
    const { stdout } = await promisify(execFile)(command, [...args, `ws://127.0.0.1:${p.port}/`]);
    assert.match(stdout, /conformance ok/);
  });
}

async function twoServers(t, adapters, options) {
  const [x, y] = await Promise.all(adapters.map((adapter, i) => start(t, { link: adapter, ...options[i] })));
  const [a, b] = await Promise.all([online(t, x.port), online(t, y.port)]);
  await Promise.all([a.ask('join', 'r'), b.ask('join', 'r')]);
  const [ga, gb] = [collect(a, 'm'), collect(b, 'm')];
  await until(() => { x.room('r').send('m', 'warm up'); return gb.length; });
  await until(() => { y.room('r').send('m', 'warm up'); return ga.includes('warm up') && ga.length > gb.length - 5; });
  x.room('r').send('m', Uint8Array.of(1, 2));
  await until(() => gb.at(-1)?.length === 2 && gb.at(-1)[1] === 2);
  a.sendTo(b.id, { candidate: 1 });
  assert.deepEqual(await next(b, 'onDirect'), { from: a.id, data: { candidate: 1 } });
  const got = [];
  b.follow('s', (d) => got.push(d));
  await Promise.all(range(20).map((i) => a.save('s', i)));
  await until(() => got.length === 20);
  assert.deepEqual([...got].sort((p, q) => p - q), range(20));
}

test('two servers linked directly share rooms, signals and saved messages', opts, async (t) => {
  const free = () => new Promise((r) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
  const ports = [await free(), await free()];
  const file = tmp();
  const stores = [saveToFile(file), saveToFile(file)];
  t.after(() => stores.forEach((s) => s.close()));
  const adapters = await Promise.all([0, 1].map((i) => linkServers({
    port: ports[i], host: '127.0.0.1', servers: [`ws://127.0.0.1:${ports[1 - i]}`], secret: 'test only',
  })));
  await twoServers(t, adapters, stores.map((store) => ({ save: store, allowTopic: () => true })));
});

test('two servers linked through Redis', { ...opts, skip: !process.env.REDIS_URL && 'set REDIS_URL' }, async (t) => {
  const { createClient } = require('redis');
  const { linkWithRedis } = require('../link/redis.js');
  const { saveToRedis } = require('../save/redis.js');
  const prefix = `archilles-test-${process.pid}`;
  const make = async () => { const c = createClient({ url: process.env.REDIS_URL }); await c.connect(); t.after(() => c.destroy()); return c; };
  const clients = await Promise.all([make(), make(), make(), make()]);
  const store = saveToRedis(clients[0], prefix);
  const again = [await store.append('x', 'id', 1), await store.append('x', 'id', 1), await store.append('x', 'id2', 2)];
  assert.deepEqual(again, [1, 1, 2]);
  assert.deepEqual(await store.read('x', 1, 10), [[2, 2]]);
  await twoServers(t, [linkWithRedis(clients[0], clients[1], prefix), linkWithRedis(clients[2], clients[3], prefix)],
    [0, 1].map(() => ({ save: store, allowTopic: () => true })));
  await clients[0].del(['x', 's'].flatMap((s) => [`${prefix}:{${s}}:log`, `${prefix}:{${s}}:ids`]));
});
