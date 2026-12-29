const test = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const { once } = require('node:events');
const { startServer } = require('../index.js');
const { saveToFile } = require('../save/file.js');

const opts = { timeout: 15000 };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (check) => { while (!check()) await sleep(10); };
const range = (n) => Array.from({ length: n }, (_, i) => i);

async function start(t, options = {}) {
  const app = await startServer({ port: 0, host: '127.0.0.1', ...options });
  t.after(() => app.close());
  return app;
}
async function online(t, app, options) {
  const { join } = await import('../client/index.js');
  const c = join(`ws://127.0.0.1:${app.port}/`, options);
  t.after(() => c.leave());
  c.drops = 0;
  c.onDrop(() => c.drops++);
  await new Promise((r) => c.onJoin(r));
  return c;
}
function withStore(t) {
  const store = saveToFile(':memory:');
  t.after(() => store.close());
  return { save: store, allowTopic: () => true };
}
const quiet = (t) => t.mock.method(console, 'error', () => {});

test('an async connection handler that fails drops only that client', opts, async (t) => {
  quiet(t);
  const app = await start(t);
  let first = true;
  app.onJoin(async (s) => {
    s.on('echo', (d, reply) => reply(d));
    await sleep(1);
    if (first) { first = false; throw new Error('expected by test'); }
  });
  const c = await online(t, app);
  await until(() => c.drops === 1 && c.id);
  assert.equal(await c.ask('echo', 1), 1);
});

for (const ways of [['live'], ['http']]) {
  test(`${ways}: a saved message that is too large is refused and blocks nothing`, opts, async (t) => {
    const app = await start(t, { ...withStore(t), maxMessageBytes: 1000 });
    const { join } = await import('../client/index.js');
    const c = join(`ws://127.0.0.1:${app.port}/`, { ways });
    t.after(() => c.leave());
    let connects = 0;
    c.onJoin(() => connects++);
    const early = assert.rejects(c.save('s', 'é'.repeat(500)), /too large/); // 1000 bytes before the envelope
    assert.equal(await c.save('s', 'small'), 1);
    await early;
    await assert.rejects(c.save('s', 'x'.repeat(1000)), /too large/);
    const envelope = JSON.stringify([6, 's', 'id', '']).length;
    assert.equal(await c.save('s', 'x'.repeat(1000 - envelope), { id: 'id' }), 2); // exactly the limit
    assert.equal(connects, 1);
  });

  test(`${ways}: sending faster than the limit slows a client down instead of dropping it`, opts, async (t) => {
    const app = await start(t);
    const got = [];
    app.onJoin((s) => s.on('m', (d) => got.push(d)));
    const c = await online(t, app, { ways });
    const began = Date.now();
    for (const i of range(250)) c.send('m', i);
    await until(() => got.length === 250);
    assert.deepEqual(got, range(250));
    assert.equal(c.drops, 0);
    assert.ok(Date.now() - began > 1500, 'the limit must still hold');
  });
}

test('one client can follow more streams than the rate limit', opts, async (t) => {
  const app = await start(t, withStore(t));
  for (const i of range(150)) await app.save(`s${i}`, i);
  const c = await online(t, app);
  const got = new Set();
  for (const i of range(150)) c.follow(`s${i}`, (d) => got.add(d));
  await until(() => got.size === 150);
  assert.equal(c.drops, 0);
});

test('a burst larger than maxWaiting reaches a client that keeps up', opts, async (t) => {
  const app = await start(t);
  app.onJoin((s) => {
    s.enter('r');
    s.on('go', () => { for (const i of range(1000)) s.send('m', i); for (const i of range(1000)) app.room('r').send('m', 1000 + i); });
  });
  const c = await online(t, app);
  const got = [];
  c.on('m', (d) => got.push(d));
  c.send('go');
  await until(() => got.length === 2000 || c.drops);
  assert.deepEqual(got, range(2000));
});

test('a client that stops reading is still dropped', opts, async (t) => {
  const app = await start(t);
  const connected = new Promise((r) => app.onJoin(r));
  const raw = net.connect(app.port, '127.0.0.1');
  t.after(() => raw.destroy());
  raw.on('error', () => {});
  raw.pause();
  raw.write('GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\r\n');
  const s = await connected;
  let gone = false;
  s.onLeave(() => { gone = true; });
  for (let i = 0; !gone && i < 2000; i++) { s.send('m', 'x'.repeat(50000)); if (i % 100 === 0) await sleep(1); }
  await until(() => gone);
});

test('every onJoin handler runs, and misspelled options are refused', opts, async (t) => {
  const app = await start(t);
  const ran = [];
  app.onJoin(() => ran.push(1));
  app.onJoin(() => ran.push(2));
  for (const bad of [{ authorize: () => null }, { alow: () => null }]) await assert.rejects(startServer({ port: 0, ...bad }), /has no option/);
  await online(t, app);
  await until(() => ran.length === 2);
  assert.deepEqual(ran, [1, 2]);
});

test('a failing handler answers at once, without leaking the reason', opts, async (t) => {
  quiet(t);
  const app = await start(t);
  app.onJoin((s) => {
    s.on('sync', () => { throw new Error('secret'); });
    s.on('async', async () => { throw new Error('secret'); });
    s.on('late', (_, reply) => { reply('ok'); throw new Error('secret'); });
  });
  const c = await online(t, app);
  const failed = (e) => /server failed/.test(e.message) && !/secret/.test(e.message);
  await assert.rejects(c.ask('sync'), failed);
  await assert.rejects(c.ask('async'), failed);
  assert.equal(await c.ask('late'), 'ok');
});

test('a login check that never answers ends the connection', opts, async (t) => {
  quiet(t);
  let connections = 0;
  const app = await start(t, { allowMs: 200, allow: () => new Promise(() => {}) });
  app.onJoin(() => connections++);
  const ws = new WebSocket(`ws://127.0.0.1:${app.port}/`);
  await once(ws, 'close');
  assert.equal(connections, 0);
});

test('saved messages keep the order they were sent in, however long permission checks take', opts, async (t) => {
  const { save: store } = withStore(t);
  const app = await start(t, { save: store, allowTopic: () => sleep(Math.random() * 100).then(() => true) });
  const c = await online(t, app);
  assert.deepEqual(await Promise.all(range(20).map((i) => c.save('s', i))), range(20).map((i) => i + 1));
});

test('unsubscribing during the permission check stops the stream', opts, async (t) => {
  const { save: store } = withStore(t);
  const app = await start(t, { save: store, allowTopic: () => sleep(100).then(() => true) });
  const ws = new WebSocket(`ws://127.0.0.1:${app.port}/`);
  t.after(() => ws.close());
  const got = [];
  ws.onmessage = ({ data }) => got.push(data);
  await until(() => got.length === 1);
  ws.send('[5,"s",0]');
  ws.send('[7,"s"]');
  await until(() => got.length === 2);
  await sleep(50);
  await app.save('s', 1);
  await sleep(100);
  assert.equal(got.length, 2);
});

test('publish never waits forever: same id, refused client, bytes', opts, async (t) => {
  const app = await start(t, withStore(t));
  const c = await online(t, app);
  const first = c.save('a', 1, { id: 'x' });
  await assert.rejects(c.save('b', 2, { id: 'x' }), /already being saved/);
  assert.equal(await first, 1);
  await assert.rejects(c.save('a', Uint8Array.of(1)), /not bytes/);
  await assert.rejects(app.save('a', Buffer.from('x')), /not bytes/);
  const { join } = await import('../client/index.js');
  const closed = await start(t, { ...withStore(t), allow: () => null });
  const refused = join(`ws://127.0.0.1:${closed.port}/`);
  t.after(() => refused.leave());
  await assert.rejects(refused.save('a', 1), /refused/);
});

test('limits that cannot work are refused at the start', opts, async () => {
  for (const bad of [{ maxWaiting: Infinity }, { maxWaiting: 0 }, { maxWaitingBytes: 2 ** 32 + 10 }, { maxMessageBytes: NaN }, { maxMessagesPerSecond: -1 }, { allowMs: Infinity }, { rememberMs: 1.5 }]) {
    await assert.rejects(startServer({ port: 0, ...bad }), RangeError, JSON.stringify(bad));
  }
});

test('a closed server answers connections that were still open', opts, async (t) => {
  const http = require('node:http');
  const app = await start(t);
  const agent = new http.Agent({ keepAlive: true, maxSockets: 1 });
  t.after(() => agent.destroy());
  const get = (query) => new Promise((resolve, reject) => {
    http.get({ port: app.port, host: '127.0.0.1', agent, path: `/?_oxi=${query}` }, (res) => { res.resume(); res.on('end', () => resolve(res.statusCode)); }).on('error', reject);
  });
  assert.equal(await get('none.0'), 404);
  app.close();
  assert.equal(await get('poll'), 503);
});

test('a burst reaches an HTTP client too, and events in large groups keep their order', opts, async (t) => {
  const app = await start(t, { maxMessagesPerSecond: 1e6 });
  const heard = [];
  app.onJoin((s) => {
    s.on('go', () => { for (const i of range(5000)) s.send('m', i); });
    s.on('up', (i) => heard.push(i));
  });
  const c = await online(t, app, { ways: ['http'] });
  const got = [];
  c.on('m', (d) => got.push(d));
  c.send('go');
  await until(() => got.length === 5000 || c.drops);
  assert.deepEqual(got, range(5000));
  const w = await online(t, app);
  for (const i of range(20000)) w.send('up', i); // many more than one group
  const busy = Date.now() + 300;
  while (Date.now() < busy); // let them pile up
  await until(() => heard.length === 20000);
  assert.deepEqual(heard, range(20000));
});

test('no message can pretend that someone joined, dropped or left', opts, async (t) => {
  const app = await start(t);
  const ran = [];
  app.onJoin((s) => {
    s.onLeave(() => ran.push('left'));
    s.on('go', (_, reply) => { for (const name of ['onJoin', 'join', 'connect', 'drop', 'disconnect', 'refused', 'direct', '\0join']) s.send(name, 1); reply(); });
  });
  const c = await online(t, app);
  for (const on of ['onJoin', 'onDrop', 'onRefused', 'onDirect']) c[on](() => ran.push(on));
  for (const name of ['leave', 'onLeave', 'disconnect']) c.send(name);
  await c.ask('go');
  assert.deepEqual(ran, []);
});
