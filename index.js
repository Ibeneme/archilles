const { existsSync } = require('node:fs');
const { join } = require('node:path');
const { randomUUID } = require('node:crypto');

// A local build wins over the prebuilt add-on shipped in releases.
const local = join(__dirname, 'archilles.node');
const native = require(existsSync(local) ? local : `./prebuilds/${process.platform}-${process.arch}.node`);

const PAGE = 100; // saved messages sent per request
const log = (what) => (e) => console.error(`[archilles] ${what}:`, e);
const isStream = (s) => typeof s === 'string' && s.length > 0 && s.length <= 200;

async function createServer({
  port = 3000, host = '0.0.0.0', authorize = () => ({}),
  maxMessagesPerSecond = 100, maxMessageBytes = 64 * 1024, maxQueue = 256, recoverMs = 0,
  adapter, store, authorizeStream = () => false,
} = {}) {
  const { encode, decode, event } = await import('./client/codec.js');
  const node = randomUUID();
  const sockets = new Map();
  const namespaces = new Map();
  let server;

  const toWire = (raw) => (typeof raw === 'string' ? raw : { b: Buffer.from(raw).toString('base64') });
  const fromWire = (w) => (typeof w === 'string' ? w : Buffer.from(w.b, 'base64'));
  const bytes = (raw) => (typeof raw === 'string' ? raw : Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength));
  const share = (...message) => {
    if (adapter) Promise.resolve().then(() => adapter.publish(JSON.stringify([node, ...message]))).catch(log('adapter publish failed'));
  };
  // Once per event loop turn, so messages sent together leave in one system call per client.
  let flushing = false;
  const flush = () => {
    if (flushing) return;
    flushing = true;
    setImmediate(() => { flushing = false; server.flush(); });
  };
  const send = (id, raw) => { server.send(id, bytes(raw)); flush(); };
  const disconnect = (id) => { server.disconnect(id); flush(); };
  function publish(room, raw, except) {
    server.publish(room, bytes(raw), except);
    flush();
    share('room', room, toWire(raw), except);
  }
  function fromOtherServer(text) {
    try {
      const [from, kind, ...rest] = JSON.parse(text);
      if (from === node) return;
      if (kind === 'room') { server.publish(rest[0], fromWire(rest[1]), rest[2] ?? undefined); flush(); }
      else if (kind === 'signal') server.signal(rest[0], rest[1], rest[2], JSON.stringify(rest[3]));
    } catch (e) { log('bad message from adapter')(e); }
  }

  // Rooms are kept apart per namespace. Stream rooms have no leading slash, so they cannot collide.
  function namespace(path) {
    if (!path.startsWith('/')) throw new Error('namespace must start with /');
    if (!namespaces.has(path)) {
      const room = (name) => `${path}\0${name}`;
      const ns = {
        room, onConnection: () => {}, checks: [],
        api: {
          on: (_, fn) => { ns.onConnection = fn; },
          use: (fn) => { ns.checks.push(fn); },
          to: (name) => ({ emit: (ev, data) => publish(room(name), event(ev, data)) }),
        },
      };
      namespaces.set(path, ns);
    }
    return namespaces.get(path);
  }

  async function open(id, path) {
    const handlers = new Map();
    const acks = new Map();
    let nextAck = 1;
    const socket = {
      id,
      on: (name, fn) => { handlers.set(name, [...(handlers.get(name) ?? []), fn]); },
      off: (name, fn) => { handlers.set(name, (handlers.get(name) ?? []).filter((f) => f !== fn)); },
      emit: (name, data) => send(id, event(name, data)),
      request: (name, data, ms = 5000) => new Promise((resolve, reject) => {
        if (!sockets.has(id)) throw new Error('disconnected');
        const ackId = nextAck++;
        const raw = event(name, data, ackId);
        const done = (fn) => (v) => { clearTimeout(timer); acks.delete(ackId); fn(v); };
        const timer = setTimeout(() => done(reject)(new Error('timeout')), ms);
        acks.set(ackId, { resolve: done(resolve), reject: done(reject) });
        send(id, raw);
      }),
      disconnect: () => disconnect(id),
    };
    const state = { socket, handlers, acks, pending: [], ready: false };
    sockets.set(id, state);
    try {
      socket.url = new URL(path, 'http://x');
      const ns = namespaces.get(socket.url.pathname) ?? namespace('/');
      socket.join = (room) => server.join(id, ns.room(room));
      socket.leave = (room) => server.leave(id, ns.room(room));
      socket.to = (room) => ({ emit: (name, data) => publish(ns.room(room), event(name, data), id) });
      socket.user = await authorize(socket.url);
      let allowed = Boolean(socket.user);
      for (const check of ns.checks) allowed = allowed && (await check(socket)) !== false;
      if (!sockets.has(id)) return; // left while we were checking
      if (!allowed) {
        send(id, '[4]');
        return disconnect(id);
      }
      server.hello(id);
      flush();
      state.ready = true;
      ns.onConnection(socket);
    } catch (e) {
      log('authorize, middleware or connection handler error')(e);
      return disconnect(id);
    }
    state.pending.splice(0).forEach((raw) => receive(state, raw));
  }

  async function receive(state, raw) {
    const { socket, handlers, acks } = state;
    try {
      const msg = decode(raw);
      const [type, a, b, c] = msg;
      if (type === 1) return void acks.get(a)?.resolve(b);
      if (type === 5) return await sendSaved(socket, a, b);
      if (type === 6) return await save(socket, a, b, c);
      if (type === 7) return void (isStream(a) && server.leave(socket.id, `stream\0${a}`));
      if (typeof type !== 'string' || type === 'disconnect') return; // clients may not fake a disconnect
      let replied = b === undefined;
      const reply = (value) => {
        if (replied) return;
        replied = true;
        send(socket.id, encode([1, b, value]));
      };
      for (const fn of handlers.get(type) ?? []) await fn(a, reply);
    } catch (e) { log('bad message or handler error')(e.message); }
  }

  // Client asks for saved messages after number `after`.
  async function sendSaved(socket, stream, after) {
    if (!isStream(stream) || !Number.isSafeInteger(after) || after < 0) return;
    if (!store || !(await authorizeStream(socket, stream, 'read'))) return send(socket.id, JSON.stringify([5, stream, null]));
    server.join(socket.id, `stream\0${stream}`); // join first, so nothing falls between history and live
    const rows = await store.read(stream, after, PAGE);
    send(socket.id, JSON.stringify([5, stream, after, rows, rows.length === PAGE]));
  }
  async function save(socket, stream, id, data) {
    if (!isStream(stream) || typeof id !== 'string' || !id || id.length > 100) return;
    const ok = store && (await authorizeStream(socket, stream, 'write'));
    send(socket.id, JSON.stringify([6, id, ok ? await append(stream, data, id) : null]));
  }
  // Repeating an id returns the first number again, so retries never store twice.
  async function append(stream, data, id = randomUUID()) {
    if (!store) throw new Error('createServer needs a store to save messages');
    if (!isStream(stream)) throw new TypeError('stream must be a string of 1 to 200 characters');
    const seq = await store.append(stream, id, data ?? null);
    publish(`stream\0${stream}`, JSON.stringify([5, stream, seq - 1, [[seq, data ?? null]], false]));
    return seq;
  }

  async function closed({ socket, handlers, acks }) {
    for (const ack of [...acks.values()]) ack.reject(new Error('disconnected'));
    for (const fn of handlers.get('disconnect') ?? []) {
      try { await fn(); } catch (e) { log(`disconnect handler error (${socket.id})`)(e); }
    }
  }

  const options = { host, port, maxPerSecond: maxMessagesPerSecond, maxMessage: maxMessageBytes, maxQueue, recoverMs };
  namespace('/');
  server = await native.listen(options, ({ kind, id, data, bin }) => {
    if (kind === 'open') return void open(id, data);
    if (kind === 'signal') return share('signal', ...JSON.parse(data));
    const state = sockets.get(id);
    if (!state) return;
    if (kind === 'close') {
      sockets.delete(id);
      if (state.ready) closed(state);
    } else if (state.ready) receive(state, bin ?? data);
    else if (state.pending.length < 32) state.pending.push(bin ?? data);
  });
  try { await adapter?.subscribe(fromOtherServer); } catch (e) { server.close(); throw e; }

  return {
    port: server.port,
    ...namespace('/').api,
    of: (path) => namespace(path).api,
    append,
    close: () => { server.close(); adapter?.close?.(); },
  };
}
module.exports = { createServer };
