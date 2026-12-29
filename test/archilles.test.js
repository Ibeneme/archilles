const test = require('node:test');
const assert = require('node:assert');
const { once, EventEmitter } = require('node:events');
const { startServer } = require('../index.js');

const listen = (c, name, fn) => (typeof c[name] === 'function' ? c[name](fn) : c.on(name, fn));
const next = (person, name) => new Promise((resolve) => { const off = listen(person, name, (d) => { off(); resolve(d); }); });

async function setup(t, onPerson = () => {}) {
  const { join } = await import('../client/index.js');
  const app = await startServer({
    port: 0, host: '127.0.0.1',
    allow: (url) => (url.searchParams.get('token') === 'ok' ? { name: 'demo' } : null),
  });
  app.onJoin((s) => {
    s.on('join', (room, reply) => { s.enter(room); reply('ok'); });
    s.on('leave', (room, reply) => { s.leave(room); reply('ok'); });
    s.on('others', (room) => s.room(room).send('msg', 'others'));
    s.on('all', (room) => app.room(room).send('msg', 'all'));
    s.on('ping', (_, reply) => reply('pong'));
    s.on('boom', () => { throw new Error('expected by test'); });
    onPerson(s);
  });
  const clients = [];
  t.after(() => { clients.forEach((c) => c.leave()); app.close(); });
  const client = async () => {
    const c = join(`ws://127.0.0.1:${app.port}/?token=ok`);
    clients.push(c);
    await next(c, 'onJoin');
    return c;
  };
  return { app, client };
}
// Messages to one client stay in order, so a reply proves nothing arrived before it.
const collect = (c, name) => { const got = []; listen(c, name, (d) => got.push(d)); return got; };

test('rooms: to() skips the sender, app.room() reaches everyone, leave stops delivery', { timeout: 10000 }, async (t) => {
  const { client } = await setup(t);
  const [a, b, c] = await Promise.all([client(), client(), client()]);
  await Promise.all([a, b].map((s) => s.ask('join', 'r')));
  const [ga, gb, gc] = [a, b, c].map((s) => collect(s, 'msg'));
  a.send('others', 'r');
  a.send('all', 'r');
  await a.ask('ping');
  await Promise.all([b.ask('ping'), c.ask('ping')]);
  assert.deepEqual([ga, gb, gc], [['all'], ['others', 'all'], []]);
  await b.ask('leave', 'r');
  a.send('all', 'r');
  await a.ask('ping');
  await b.ask('ping');
  assert.equal(gb.length, 2);
});

test('signals are relayed only between clients sharing a room', { timeout: 10000 }, async (t) => {
  const { client } = await setup(t);
  const [a, b, c] = await Promise.all([client(), client(), client()]);
  await Promise.all([a, b].map((s) => s.ask('join', 'r')));
  const gb = collect(b, 'onDirect');
  c.sendTo(b.id, 'outsider');
  await c.ask('ping');
  a.sendTo(b.id, { candidate: 1 });
  await a.ask('ping');
  await b.ask('ping');
  assert.deepEqual(gb, [{ from: a.id, data: { candidate: 1 } }]);
});

test('bad token is closed without running connection code', { timeout: 10000 }, async (t) => {
  let connections = 0;
  const { app } = await setup(t, () => connections++);
  const ws = new WebSocket(`ws://127.0.0.1:${app.port}/?token=nope`);
  await once(ws, 'close');
  assert.equal(connections, 0);
});

test('server survives bad input, and clients cannot fake disconnect', { timeout: 10000 }, async (t) => {
  t.mock.method(console, 'error', () => {});
  const events = new EventEmitter();
  let disconnects = 0;
  const { app, client } = await setup(t, (s) => s.onLeave(() => { disconnects++; events.emit('gone'); throw new Error('expected by test'); }));
  const raw = new WebSocket(`ws://127.0.0.1:${app.port}/?token=ok`);
  await once(raw, 'message');
  ['not json', 'null', '{}', '[2]', '[2,', '[1,9]', '[5,"x",-1]', '[6]', '["boom"]', '["disconnect"]'].forEach((m) => raw.send(m));
  raw.send('["ping",null,7]');
  const [reply] = await once(raw, 'message');
  assert.equal(reply.data, '[1,7,"pong"]');
  assert.equal(disconnects, 0);
  const gone = once(events, 'gone');
  raw.close();
  await gone;
  assert.equal(disconnects, 1);
  assert.equal(await (await client()).ask('ping'), 'pong');
});

test('client reconnects after the server drops it', { timeout: 10000 }, async (t) => {
  const { client } = await setup(t, (s) => s.on('drop', () => s.remove()));
  const a = await client();
  const first = a.id;
  const back = next(a, 'onJoin');
  a.send('drop');
  assert.notEqual(await back, first);
  assert.equal(await a.ask('ping'), 'pong');
});

test('a client over the message rate limit is slowed down, and others are not', { timeout: 10000 }, async (t) => {
  let seen = 0;
  const { app, client } = await setup(t, (s) => s.on('none', () => seen++));
  const raw = new WebSocket(`ws://127.0.0.1:${app.port}/?token=ok`);
  t.after(() => raw.close());
  await once(raw, 'message');
  for (let i = 0; i < 1000; i++) raw.send('["none"]');
  assert.equal(await (await client()).ask('ping'), 'pong');
  await new Promise((r) => setTimeout(r, 500));
  assert.equal(seen, 100);
  assert.equal(raw.readyState, WebSocket.OPEN);
});
