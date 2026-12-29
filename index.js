const { existsSync } = require('node:fs');
const { join } = require('node:path');
const { randomUUID } = require('node:crypto');

// A local build wins over the prebuilt add-on shipped in releases.
const local = join(__dirname, 'archilles.node');
const native = require(existsSync(local) ? local : `./prebuilds/${process.platform}-${process.arch}.node`);

const PAGE = 100; // saved messages sent per request
const PAGE_BYTES = 1024 * 1024; // a page stops after this much, with at least one message
const READ_BYTES_PER_MS = 10000; // saved messages one client may read, so it cannot keep the server busy
const BATCH = 1024 * 4; // items in a full batch of events, the same as in src/lib.rs
const SHARE_SIZE = 256 * 1024; // messages leave JavaScript in groups of up to about this size
const HERE_EVERY = 5000; // linked servers tell each other they are alive
const GONE_AFTER = 15000;
const ANSWER_WITHIN = 1000; // for questions to the other servers
const MAX_WAITING = 1000; // stream requests one client may have waiting
const log = (what) => (e) => console.error(`[archilles] ${what}:`, e);
// Badly formed Unicode is refused: Rust and databases would turn different names into the same one.
const isStream = (s) => typeof s === 'string' && s.length > 0 && s.length <= 200 && s.isWellFormed();
const isBytes = (d) => d instanceof ArrayBuffer || ArrayBuffer.isView(d);
const sleep = (ms) => new Promise((resolve) => { setTimeout(resolve, ms); });
function checkRange(options, min, max) {
  for (const [name, value] of Object.entries(options)) {
    if (!Number.isInteger(value) || value < min || value > max) throw new RangeError(`${name} must be a whole number from ${min} to ${max}`);
  }
}

async function startServer({
  port = 3000, host = '0.0.0.0', allow, websites,
  maxPeople = 100000, maxMessagesPerSecond = 100, maxMessageBytes = 64 * 1024, maxWaiting = 256, maxWaitingBytes = 16 * 1024 * 1024,
  rememberMs = 0, allowMs = 10000, link, save: store, allowTopic = () => false, ...unknown
} = {}) {
  // A misspelled `allow` must not leave the server open to everyone.
  for (const name in unknown) throw new TypeError(`startServer has no option "${name}"`);
  // Rust would silently turn Infinity or a larger number into a different limit.
  checkRange({ maxPeople, maxMessagesPerSecond, maxMessageBytes, maxWaiting, maxWaitingBytes }, 1, 2 ** 32 - 1);
  checkRange({ rememberMs }, 0, 2 ** 32 - 1);
  checkRange({ allowMs }, 1, 2 ** 31 - 1);
  if (!allow) {
    if (!['127.0.0.1', '::1', 'localhost'].includes(host)) console.warn('[archilles] no allow function: anyone who can reach this server can join');
    allow = () => ({});
  }
  const { encode, decode, event } = await import('./client/codec.js');
  const node = randomUUID();
  const people = new Map();
  const areas = new Map();
  const nodes = new Map(); // other server -> when we last heard from it
  const questions = new Map();
  let server;

  const toWire = (raw) => (typeof raw === 'string' ? raw : { b: Buffer.from(raw).toString('base64') });
  const fromWire = (w) => (typeof w === 'string' ? w : Buffer.from(w.b, 'base64'));
  const bytes = (raw) => (typeof raw === 'string' ? raw : Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength));
  // Tells the other servers. Grouped, because each message on its own costs every one of them far more.
  let outgoing = [], outgoingSize = 0;
  function shareNow() {
    if (!outgoing.length) return;
    const text = `[${JSON.stringify(node)},[${outgoing}]]`;
    outgoing = [];
    outgoingSize = 0;
    Promise.resolve().then(() => link.publish(text)).catch(log('could not reach the other servers'));
  }
  function share(...message) {
    if (!link) return;
    const text = JSON.stringify(message);
    if (outgoing.push(text) === 1) setImmediate(shareNow);
    outgoingSize += text.length;
    if (outgoingSize > SHARE_SIZE) shareNow();
  }
  // Once per event loop turn, so messages sent together leave in one system call per client.
  let flushing = false;
  const flush = () => {
    if (flushing) return;
    flushing = true;
    setImmediate(() => { flushing = false; inOrder().flush(); });
  };
  // Text messages wait here until something must come after them.
  let lines = [], linesSize = 0;
  const inOrder = () => {
    if (lines.length) {
      const text = lines.join('\n');
      lines = [];
      linesSize = 0;
      server.sendAll(text);
    }
    return server;
  };
  const send = (id, raw) => {
    if (typeof raw === 'string') {
      lines.push(`${id} ${raw}`);
      if ((linesSize += raw.length) > SHARE_SIZE) inOrder();
    } else inOrder().send(id, bytes(raw));
    flush();
  };
  function disconnect(id) {
    const state = people.get(id);
    if (state) state.ended = true; // ignore messages already on their way
    inOrder().disconnect(id);
    flush();
  }
  function publish(room, raw, except) {
    inOrder().publish(room, bytes(raw), except);
    flush();
    share('room', room, toWire(raw), except);
  }
  function fromOtherServer(text) {
    try {
      const [from, messages] = JSON.parse(text);
      if (from === node) return;
      if (!nodes.has(from)) share('here'); // so a new server knows us at once
      nodes.set(from, Date.now());
      for (const message of messages) receiveShared(from, message);
    } catch (e) { log('bad message from another server')(e); }
  }
  function receiveShared(from, [kind, ...rest]) {
    try {
      if (kind === 'room') { inOrder().publish(rest[0], fromWire(rest[1]), rest[2] ?? undefined); flush(); }
      else if (kind === 'signal') inOrder().signal(rest[0], rest[1], rest[2], JSON.stringify(rest[3]));
      else if (kind === 'drop') dropLocal(rest[0]);
      else if (kind === 'gone') nodes.delete(from);
      else if (kind === 'ask') share('answer', from, rest[0], rest[1] === 'count' ? server.count(rest[2]) : localMembers(rest[2]));
      else if (kind === 'answer' && rest[0] === node) questions.get(rest[1])?.(from, rest[2]);
    } catch (e) { log('bad message from another server')(e); }
  }

  const localMembers = (room) => server.members(room).flatMap((id) => (people.has(id) ? [{ id, data: people.get(id).person.data }] : []));
  const dropLocal = (room) => server.members(room).forEach(disconnect);
  // Asks every linked server. One that does not answer in time has probably crashed, and is left out.
  function ask(what, room) {
    const answers = [what === 'count' ? server.count(room) : localMembers(room)];
    const missing = new Set([...nodes].filter(([, seen]) => Date.now() - seen < GONE_AFTER).map(([id]) => id));
    if (!missing.size) return Promise.resolve(answers);
    return new Promise((resolve) => {
      const id = randomUUID();
      const done = () => { clearTimeout(timer); questions.delete(id); resolve(answers); };
      const timer = setTimeout(done, ANSWER_WITHIN);
      questions.set(id, (from, answer) => {
        if (!missing.delete(from)) return;
        answers.push(answer);
        if (!missing.size) done();
      });
      share('ask', id, what, room);
    });
  }
  const target = (room) => ({
    send: (name, data) => publish(room, event(name, data)),
    people: async () => (await ask('members', room)).flat(),
    count: async () => (await ask('count', room)).reduce((a, b) => a + b),
    remove: () => { dropLocal(room); share('drop', room); },
  });

  // Rooms are kept apart per area. Everyone in an area is in its "all" room. Stream and "all" rooms have no leading slash, so they cannot collide.
  function area(path) {
    if (!path.startsWith('/')) throw new Error('an area must start with /');
    if (!areas.has(path)) {
      const room = (name) => `${path}\0${name}`;
      const all = `all\0${path}`;
      const ns = {
        room, all, onJoin: [], checks: [],
        api: {
          onJoin: (fn) => { ns.onJoin.push(fn); },
          check: (fn) => { ns.checks.push(fn); },
          room: (name) => target(room(name)),
          ...target(all),
        },
      };
      areas.set(path, ns);
    }
    return areas.get(path);
  }

  async function open(id, request) {
    const [path, ip, headers] = JSON.parse(request);
    const handlers = new Map();
    const leaving = [];
    const acks = new Map();
    let nextAck = 1;
    const person = {
      id, ip, headers, data: {},
      on: (name, fn) => { handlers.set(name, [...(handlers.get(name) ?? []), fn]); },
      off: (name, fn) => { handlers.set(name, (handlers.get(name) ?? []).filter((f) => f !== fn)); },
      onLeave: (fn) => { leaving.push(fn); },
      send: (name, data) => send(id, event(name, data)),
      ask: (name, data, ms = 5000) => new Promise((resolve, reject) => {
        if (!people.has(id)) throw new Error('this person has left');
        const ackId = nextAck++;
        const raw = event(name, data, ackId);
        const done = (fn) => (v) => { clearTimeout(timer); acks.delete(ackId); fn(v); };
        const timer = setTimeout(() => done(reject)(new Error('timeout')), ms);
        acks.set(ackId, { resolve: done(resolve), reject: done(reject) });
        send(id, raw);
      }),
      remove: () => disconnect(id),
    };
    const state = { person, handlers, leaving, acks, pending: [], ready: false, ended: false, turns: new Map(), waiting: 0, readAt: 0 };
    people.set(id, state);
    const failed = (e) => { log('error in allow, check or onJoin')(e); disconnect(id); };
    try {
      person.url = new URL(`http://x${path}`); // not new URL(path, base): "//x/admin" would become "/admin" behind a proxy's back
      const ns = areas.get(person.url.pathname) ?? area('/');
      person.enter = (room) => server.join(id, ns.room(room));
      person.leave = (room) => server.leave(id, ns.room(room));
      person.room = (room) => ({ send: (name, data) => publish(ns.room(room), event(name, data), id) });
      person.sendOthers = (name, data) => publish(ns.all, event(name, data), id);
      const check = async () => {
        // Browsers always say which site opened a WebSocket. Other programs send no origin.
        const site = headers.origin ?? (headers['sec-fetch-site'] === 'cross-site' ? 'unknown' : undefined);
        if (websites && site !== undefined && !websites.includes(site)) return false;
        person.user = await allow(person.url, { ip, headers });
        if (!person.user) return false;
        for (const fn of ns.checks) if (!(await fn(person))) return false;
        return true;
      };
      let timer;
      const late = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`no answer within ${allowMs} ms`)), allowMs);
      });
      const allowed = await Promise.race([check(), late]).finally(() => clearTimeout(timer));
      if (!people.has(id)) return; // left while we were checking
      if (!allowed) {
        send(id, '[4]');
        return disconnect(id);
      }
      server.join(id, ns.all);
      inOrder().hello(id);
      flush();
      state.ready = true;
      for (const fn of ns.onJoin) Promise.resolve(fn(person)).catch(failed);
    } catch (e) { return failed(e); }
    state.pending.splice(0).forEach((raw) => receive(state, raw));
  }

  async function receive(state, raw) {
    const { person, handlers, acks } = state;
    if (state.ended) return;
    let refuse = () => {};
    try {
      const msg = decode(raw);
      const [type, a, b, c] = msg;
      if (type === 1) return void acks.get(a)?.resolve(b);
      if (type === 5) return inTurn(state, a, () => sendSaved(state, a, b));
      if (type === 6) return inTurn(state, a, () => save(person, a, b, c));
      if (type === 7) return inTurn(state, a, () => server.leave(person.id, `stream\0${a}`));
      if (typeof type !== 'string') return;
      let replied = b === undefined;
      const reply = (value) => {
        if (replied) return;
        replied = true;
        send(person.id, encode([1, b, value]));
      };
      refuse = () => {
        if (replied) return;
        replied = true;
        send(person.id, JSON.stringify([8, b, 'the server failed to handle this'])); // the reason stays in the log
      };
      for (const fn of handlers.get(type) ?? []) await fn(a, reply);
    } catch (e) {
      log('bad message or handler error')(e?.message ?? e); // code may throw anything, even nothing
      refuse();
    }
  }

  // Handles one client's requests for a stream one after another, however long the permission checks take.
  function inTurn(state, stream, work) {
    if (!isStream(stream)) return;
    if (++state.waiting > MAX_WAITING) return disconnect(state.person.id);
    const turn = (state.turns.get(stream) ?? Promise.resolve())
      .then(() => (state.ended ? undefined : work()))
      .catch((e) => log('stream error')(e?.message ?? e))
      .then(() => {
        state.waiting--;
        if (state.turns.get(stream) === turn) state.turns.delete(stream);
      });
    state.turns.set(stream, turn);
  }

  // Client asks for saved messages after number `after`.
  async function sendSaved(state, stream, after) {
    const { person } = state;
    if (!Number.isSafeInteger(after) || after < 0) return;
    if (!store || !(await allowTopic(person, stream, 'read'))) {
      server.leave(person.id, `stream\0${stream}`); // it may have been allowed before
      return send(person.id, JSON.stringify([5, stream, null]));
    }
    server.join(person.id, `stream\0${stream}`); // join first, so nothing falls between history and live
    for (let wait; (wait = state.readAt - Date.now()) > 0;) await sleep(wait);
    if (state.ended) return;
    const rows = await store.read(stream, after, PAGE);
    const page = [];
    let size = 0;
    for (const row of rows) {
      const text = JSON.stringify(row);
      if (page.length && size + text.length > PAGE_BYTES) break;
      size += text.length;
      page.push(text);
    }
    state.readAt = Math.max(Date.now(), state.readAt) + size / READ_BYTES_PER_MS;
    const more = page.length < rows.length || rows.length === PAGE;
    send(person.id, `[5,${JSON.stringify(stream)},${after},[${page}],${more}]`);
  }
  async function save(person, stream, id, data) {
    if (typeof id !== 'string' || !id || id.length > 100) return;
    const ok = store && (await allowTopic(person, stream, 'write'));
    send(person.id, JSON.stringify([6, id, ok ? await append(stream, data, id) : null]));
  }
  // Repeating an id returns the first number again, so retries never store twice.
  async function append(stream, data, id = randomUUID()) {
    if (!store) throw new Error('startServer needs the save option to save messages');
    if (!isStream(stream)) throw new TypeError('a topic must be a string of 1 to 200 characters');
    if (isBytes(data)) throw new TypeError('saved messages must be JSON, not bytes');
    const seq = await store.append(stream, id, data ?? null);
    publish(`stream\0${stream}`, JSON.stringify([5, stream, seq - 1, [[seq, data ?? null]], false]));
    return seq;
  }

  async function closed({ person, leaving, acks }) {
    for (const ack of [...acks.values()]) ack.reject(new Error('this person has left'));
    for (const fn of leaving) {
      try { await fn(); } catch (e) { log(`onLeave error (${person.id})`)(e); }
    }
  }

  const options = { host, port, maxPerSecond: maxMessagesPerSecond, maxMessage: maxMessageBytes, maxQueue: maxWaiting, maxQueueBytes: maxWaitingBytes, recoverMs: rememberMs, maxClients: maxPeople };
  area('/');
  const [OPEN, , SIGNAL, GONE] = [0, 1, 2, 3]; // as in src/lib.rs
  function onEvent(kind, id, data, bin) {
    if (kind === OPEN) return void open(id, data);
    if (kind === SIGNAL) return share('signal', ...JSON.parse(data));
    const state = people.get(id);
    if (!state) return;
    if (kind === GONE) {
      people.delete(id);
      state.ended = true;
      if (state.ready) closed(state);
    } else if (state.ready) receive(state, bin ?? data);
    else if (state.pending.length < 32) state.pending.push(bin ?? data);
  }
  function onEvents(batch) {
    for (let i = 0; i < batch.length; i += 4) onEvent(batch[i], batch[i + 1], batch[i + 2], batch[i + 3]);
    if (batch.length === BATCH) setImmediate(() => onEvents(server.take())); // there may be more
  }
  const early = []; // clients can connect before listen() has returned
  server = await native.listen(options, (batch) => { if (server) onEvents(batch); else early.push(batch); });
  early.splice(0).forEach(onEvents);
  try { await link?.subscribe(fromOtherServer); } catch (e) { server.close(); throw e; }
  let alive;
  if (link) {
    share('here');
    alive = setInterval(() => {
      share('here');
      for (const [id, seen] of nodes) if (Date.now() - seen > GONE_AFTER) nodes.delete(id);
    }, HERE_EVERY).unref();
  }
  function close() {
    clearInterval(alive);
    inOrder().close();
    link?.close?.();
  }
  // Sends clients away a few at a time, so they do not all reach the other servers in the same second.
  async function shutdown(ms = 10000) {
    server.drain();
    const start = Date.now();
    const total = people.size;
    let sent = 0;
    for (const id of [...people.keys()]) {
      disconnect(id);
      const early = (++sent / total) * ms - (Date.now() - start);
      if (early > 10) await sleep(early);
    }
    while (people.size) await sleep(20); // the native side drops whoever does not leave within 5 seconds
    share('gone');
    await sleep(50); // lets the message out
    close();
  }

  return {
    port: server.port,
    ...area('/').api,
    area: (path) => area(path).api,
    save: append,
    stats: () => {
      const { clients, received, sent } = server.counts();
      return { people: clients, received, sent, servers: nodes.size + 1 };
    },
    shutdown,
    close,
  };
}
module.exports = { startServer };
