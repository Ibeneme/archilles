const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { fork, execFile } = require('node:child_process');
const { promisify } = require('node:util');
const { once } = require('node:events');
const { createServer } = require('../index.js');
const { sqliteStore } = require('../store/sqlite.js');
const { meshAdapter } = require('../adapter/mesh.js');

const opts = { timeout: 20000 };
const next = (s, name) => new Promise((resolve) => { const off = s.on(name, (d) => { off?.(); resolve(d); }); });
const until = async (check) => { while (!check()) await new Promise((r) => setTimeout(r, 10)); };
const collect = (c, name) => { const got = []; c.on(name, (d) => got.push(d)); return got; };
const range = (n, from = 1) => Array.from({ length: n }, (_, i) => i + from);

async function start(t, options = {}, onSocket = () => {}) {
  const io = await createServer({ port: 0, host: '127.0.0.1', ...options });
  t.after(() => io.close());
  io.on('connection', (s) => {
    s.on('join', (room, reply) => { s.join(room); reply('ok'); });
    s.on('echo', (data, reply) => reply(data));
    s.on('fail', () => { throw new Error('expected by test'); });
    onSocket(s);
  });
  return io;
}
async function client(t, port, options, query = '') {
  const { connect } = await import('../client/index.js');
  const c = connect(`ws://127.0.0.1:${port}${query || '/'}`, options);
  t.after(() => c.close());
  return c;
}
async function online(...args) { const c = await client(...args); await next(c, 'connect'); return c; }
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

for (const transports of [['ws'], ['poll']]) {
  test(`${transports}: events, replies both ways, binary and rooms`, opts, async (t) => {
    let server;
    const io = await start(t, {}, (s) => { server = s; });
    const c = await online(t, io.port, { transports });
    c.on('question', (d, reply) => reply(d + 1));
    assert.equal(await server.request('question', 41), 42);
    assert.equal(await c.request('echo', 'héllo'), 'héllo');
    const bytes = Uint8Array.from(range(256, 0));
    assert.deepEqual(new Uint8Array(await c.request('echo', bytes)), bytes);
    await c.request('join', 'r');
    const got = collect(c, 'm');
    for (const i of range(200)) io.to('r').emit('m', i);
    io.to('r').emit('m', bytes.buffer);
    await until(() => got.length === 201);
    assert.deepEqual(got.slice(0, 200), range(200));
    assert.deepEqual(new Uint8Array(got[200]), bytes);
    const gone = next(server, 'disconnect');
    c.close();
    await gone;
  });
}

test('falls back to polling when WebSocket is blocked', opts, async (t) => {
  const io = await start(t);
  class Blocked { constructor() { setTimeout(() => this.onclose()); } close() {} }
  const c = await online(t, io.port, { WebSocketImpl: Blocked });
  assert.equal(await c.request('echo', 1), 1);
});

test('a short network drop loses nothing and keeps rooms', opts, async (t) => {
  let disconnects = 0;
  const io = await start(t, { recoverMs: 5000 }, (s) => s.on('disconnect', () => disconnects++));
  const p = await proxy(t, io.port);
  const c = await online(t, p.port);
  const id = c.id;
  await c.request('join', 'r');
  const got = collect(c, 'm');
  for (const i of range(50)) io.to('r').emit('m', i); // may be lost in flight
  const dropped = next(c, 'disconnect');
  p.cut();
  for (const i of range(50, 51)) io.to('r').emit('m', i);
  await dropped;
  c.emit('echo', 'queued while offline');
  await next(c, 'connect');
  await c.request('echo', 1);
  assert.deepEqual([c.id, c.recovered, disconnects], [id, true, 0]);
  assert.deepEqual(got, range(100));
});

test('a long drop ends the session', opts, async (t) => {
  let gone;
  const ended = new Promise((r) => { gone = r; });
  const io = await start(t, { recoverMs: 100 }, (s) => s.on('disconnect', gone));
  const p = await proxy(t, io.port);
  const c = await online(t, p.port);
  const id = c.id;
  p.blocked = true;
  p.cut();
  await ended;
  p.blocked = false;
  await next(c, 'connect');
  assert.equal(c.recovered, false);
  assert.notEqual(c.id, id);
});

test('messages sent while offline go out after connecting, up to the limit', opts, async (t) => {
  const got = [];
  const io = await start(t, {}, (s) => s.on('m', (d) => got.push(d)));
  const c = await client(t, io.port, { queue: 2 });
  assert.deepEqual([c.emit('m', 1), c.emit('m', 2), c.emit('m', 3)], [true, true, false]);
  await until(() => got.length === 2);
  assert.deepEqual(got, [1, 2]);
});

test('namespaces keep rooms apart and middleware can refuse', opts, async (t) => {
  const io = await start(t);
  const admin = io.of('/admin');
  admin.use(async (s) => s.url.searchParams.get('key') === 'yes');
  admin.on('connection', (s) => s.join('r'));
  const main = await online(t, io.port);
  await main.request('join', 'r');
  const boss = await online(t, io.port, {}, '/admin?key=yes');
  const [a, b] = [collect(main, 'm'), collect(boss, 'm')];
  io.to('r').emit('m', 'main');
  admin.to('r').emit('m', 'admin');
  await until(() => a.length && b.length);
  assert.deepEqual([a, b], [['main'], ['admin']]);
  const bad = await client(t, io.port, {}, '/admin?key=no');
  await next(bad, 'refused');
  assert.equal(bad.id, null);
});

test('saved messages: history in pages, live, no duplicates, permissions', opts, async (t) => {
  const store = sqliteStore(tmp());
  t.after(() => store.close());
  const authorizeStream = (s, stream, action) => stream === 'news' || (stream === 'readonly' && action === 'read');
  const io = await start(t, { store, authorizeStream });
  for (const i of range(250)) await io.append('news', i);
  const c = await online(t, io.port);
  const got = [];
  c.subscribe('news', (d, seq) => got.push([d, seq]), { after: 10 });
  await until(() => got.length === 240);
  assert.equal(await c.publish('news', 251, { id: 'same' }), 251);
  assert.equal(await c.publish('news', 251, { id: 'same' }), 251);
  await io.append('news', 252);
  await until(() => got.length >= 242);
  await c.request('echo', 1);
  assert.deepEqual(got, range(242, 11).map((i) => [i, i]));
  await assert.rejects(c.publish('readonly', 1), /refused/);
  const refused = next(c, 'refused');
  c.subscribe('secret', () => assert.fail('must not deliver'));
  assert.equal(await refused, 'secret');
});

test('pruning old saved messages does not break readers or numbering', opts, async (t) => {
  const store = sqliteStore(tmp());
  t.after(() => store.close());
  const io = await start(t, { store, authorizeStream: () => true });
  for (const i of range(20)) await io.append('s', i);
  store.prune('s', 5);
  const c = await online(t, io.port);
  const got = [];
  c.subscribe('s', (d) => got.push(d), { after: 3 });
  await until(() => got.length === 5);
  assert.equal(await io.append('s', 21), 21);
  await until(() => got.length === 6);
  assert.deepEqual(got, range(6, 16));
});

test('publishing many messages at once stays under the rate limit', opts, async (t) => {
  const store = sqliteStore(tmp());
  t.after(() => store.close());
  const io = await start(t, { store, authorizeStream: () => true });
  const c = await online(t, io.port);
  const { id } = c;
  assert.deepEqual(await Promise.all(range(150).map((i) => c.publish('s', i))), range(150));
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
  b.subscribe('s', (d) => got.push(d));
  const sent = range(100).map((i) => a.publish('s', i));
  await sent[30];
  first.child.kill('SIGKILL');
  await next(b, 'disconnect');
  await run(first.port);
  await Promise.all(sent);
  await until(() => got.length >= 100);
  await b.request('echo', 1);
  assert.deepEqual([...got].sort((x, y) => x - y), range(100));
});

// Set ARCHILLES_CLIENTS to run other-language clients, e.g. '{"python":["python3","test/clients/conformance.py"]}'
for (const [name, [command, ...args]] of Object.entries(JSON.parse(process.env.ARCHILLES_CLIENTS ?? '{}'))) {
  test(`${name} client`, { timeout: 30000 }, async (t) => {
    const store = sqliteStore(tmp());
    t.after(() => store.close());
    let p;
    const io = await start(t, { recoverMs: 5000, store, authorizeStream: () => true }, (s) => {
      s.on('ask me', async (_, reply) => reply(await s.request('question', 41)));
      s.on('cut', () => { p.cut(); for (const i of range(10)) s.emit('m', i); });
    });
    p = await proxy(t, io.port);
    const { stdout } = await promisify(execFile)(command, [...args, `ws://127.0.0.1:${p.port}/`]);
    assert.match(stdout, /conformance ok/);
  });
}

async function twoServers(t, adapters, options) {
  const [x, y] = await Promise.all(adapters.map((adapter, i) => start(t, { adapter, ...options[i] })));
  const [a, b] = await Promise.all([online(t, x.port), online(t, y.port)]);
  await Promise.all([a.request('join', 'r'), b.request('join', 'r')]);
  const [ga, gb] = [collect(a, 'm'), collect(b, 'm')];
  await until(() => { x.to('r').emit('m', 'warm up'); return gb.length; });
  await until(() => { y.to('r').emit('m', 'warm up'); return ga.includes('warm up') && ga.length > gb.length - 5; });
  x.to('r').emit('m', Uint8Array.of(1, 2));
  await until(() => gb.at(-1)?.length === 2 && gb.at(-1)[1] === 2);
  a.signal(b.id, { candidate: 1 });
  assert.deepEqual(await next(b, 'signal'), { from: a.id, payload: { candidate: 1 } });
  const got = [];
  b.subscribe('s', (d) => got.push(d));
  await Promise.all(range(20).map((i) => a.publish('s', i)));
  await until(() => got.length === 20);
  assert.deepEqual([...got].sort((p, q) => p - q), range(20));
}

test('two servers linked directly share rooms, signals and saved messages', opts, async (t) => {
  const free = () => new Promise((r) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => r(port)); }); });
  const ports = [await free(), await free()];
  const file = tmp();
  const stores = [sqliteStore(file), sqliteStore(file)];
  t.after(() => stores.forEach((s) => s.close()));
  const adapters = await Promise.all([0, 1].map((i) => meshAdapter({
    port: ports[i], host: '127.0.0.1', peers: [`ws://127.0.0.1:${ports[1 - i]}`], secret: 'test only',
  })));
  await twoServers(t, adapters, stores.map((store) => ({ store, authorizeStream: () => true })));
});

test('two servers linked through Redis', { ...opts, skip: !process.env.REDIS_URL && 'set REDIS_URL' }, async (t) => {
  const { createClient } = require('redis');
  const { redisAdapter } = require('../adapter/redis.js');
  const { redisStore } = require('../store/redis.js');
  const prefix = `archilles-test-${process.pid}`;
  const make = async () => { const c = createClient({ url: process.env.REDIS_URL }); await c.connect(); t.after(() => c.destroy()); return c; };
  const clients = await Promise.all([make(), make(), make(), make()]);
  const store = redisStore(clients[0], prefix);
  const again = [await store.append('x', 'id', 1), await store.append('x', 'id', 1), await store.append('x', 'id2', 2)];
  assert.deepEqual(again, [1, 1, 2]);
  assert.deepEqual(await store.read('x', 1, 10), [[2, 2]]);
  await twoServers(t, [redisAdapter(clients[0], clients[1], prefix), redisAdapter(clients[2], clients[3], prefix)],
    [0, 1].map(() => ({ store, authorizeStream: () => true })));
  await clients[0].del(['x', 's'].flatMap((s) => [`${prefix}:{${s}}:log`, `${prefix}:{${s}}:ids`]));
});
