const test = require('node:test');
const assert = require('node:assert');
const { once, EventEmitter } = require('node:events');
const { createServer } = require('../index.js');

const next = (socket, name) => new Promise((resolve) => { const off = socket.on(name, (d) => { off(); resolve(d); }); });

async function setup(t, onSocket = () => {}) {
  const { connect } = await import('../client/index.js');
  const io = await createServer({
    port: 0, host: '127.0.0.1',
    authorize: (url) => (url.searchParams.get('token') === 'ok' ? { name: 'demo' } : null),
  });
  io.on('connection', (s) => {
    s.on('join', (room, reply) => { s.join(room); reply('ok'); });
    s.on('leave', (room, reply) => { s.leave(room); reply('ok'); });
    s.on('others', (room) => s.to(room).emit('msg', 'others'));
    s.on('all', (room) => io.to(room).emit('msg', 'all'));
    s.on('ping', (_, reply) => reply('pong'));
    s.on('boom', () => { throw new Error('expected by test'); });
    onSocket(s);
  });
  const clients = [];
  t.after(() => { clients.forEach((c) => c.close()); io.close(); });
  const client = async () => {
    const c = connect(`ws://127.0.0.1:${io.port}/?token=ok`);
    clients.push(c);
    await next(c, 'connect');
    return c;
  };
  return { io, client };
}
// Messages to one client stay in order, so a reply proves nothing arrived before it.
const collect = (c, name) => { const got = []; c.on(name, (d) => got.push(d)); return got; };

test('rooms: to() skips the sender, io.to() reaches everyone, leave stops delivery', { timeout: 10000 }, async (t) => {
  const { client } = await setup(t);
  const [a, b, c] = await Promise.all([client(), client(), client()]);
  await Promise.all([a, b].map((s) => s.request('join', 'r')));
  const [ga, gb, gc] = [a, b, c].map((s) => collect(s, 'msg'));
  a.emit('others', 'r');
  a.emit('all', 'r');
  await a.request('ping');
  await Promise.all([b.request('ping'), c.request('ping')]);
  assert.deepEqual([ga, gb, gc], [['all'], ['others', 'all'], []]);
  await b.request('leave', 'r');
  a.emit('all', 'r');
  await a.request('ping');
  await b.request('ping');
  assert.equal(gb.length, 2);
});

test('signals are relayed only between clients sharing a room', { timeout: 10000 }, async (t) => {
  const { client } = await setup(t);
  const [a, b, c] = await Promise.all([client(), client(), client()]);
  await Promise.all([a, b].map((s) => s.request('join', 'r')));
  const gb = collect(b, 'signal');
  c.signal(b.id, 'outsider');
  await c.request('ping');
  a.signal(b.id, { candidate: 1 });
  await a.request('ping');
  await b.request('ping');
  assert.deepEqual(gb, [{ from: a.id, payload: { candidate: 1 } }]);
});

test('bad token is closed without running connection code', { timeout: 10000 }, async (t) => {
  let connections = 0;
  const { io } = await setup(t, () => connections++);
  const ws = new WebSocket(`ws://127.0.0.1:${io.port}/?token=nope`);
  await once(ws, 'close');
  assert.equal(connections, 0);
});

test('server survives bad input, and clients cannot fake disconnect', { timeout: 10000 }, async (t) => {
  t.mock.method(console, 'error', () => {});
  const events = new EventEmitter();
  let disconnects = 0;
  const { io, client } = await setup(t, (s) => s.on('disconnect', () => { disconnects++; events.emit('gone'); throw new Error('expected by test'); }));
  const raw = new WebSocket(`ws://127.0.0.1:${io.port}/?token=ok`);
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
  assert.equal(await (await client()).request('ping'), 'pong');
});

test('client reconnects after the server drops it', { timeout: 10000 }, async (t) => {
  const { client } = await setup(t, (s) => s.on('drop', () => s.disconnect()));
  const a = await client();
  const first = a.id;
  const back = next(a, 'connect');
  a.emit('drop');
  assert.notEqual(await back, first);
  assert.equal(await a.request('ping'), 'pong');
});

test('a client over the message rate limit is slowed down, and others are not', { timeout: 10000 }, async (t) => {
  let seen = 0;
  const { io, client } = await setup(t, (s) => s.on('none', () => seen++));
  const raw = new WebSocket(`ws://127.0.0.1:${io.port}/?token=ok`);
  t.after(() => raw.close());
  await once(raw, 'message');
  for (let i = 0; i < 1000; i++) raw.send('["none"]');
  assert.equal(await (await client()).request('ping'), 'pong');
  await new Promise((r) => setTimeout(r, 500));
  assert.equal(seen, 100);
  assert.equal(raw.readyState, WebSocket.OPEN);
});
