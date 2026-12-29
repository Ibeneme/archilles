import { decode, encode, event } from './codec.js';
import { openPoll } from './poll.js';

const PING_EVERY = 20000;
const OPEN_WITHIN = 10000;
const RETRY_PUBLISH = 10000;
const RESYNC_EVERY = 60000; // finds a saved message whose live copy was lost between servers
const newId = () => globalThis.crypto?.randomUUID?.()
  ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}${Math.random().toString(36).slice(2)}`;

// The ways a client can talk to its server: 'live' keeps one connection open, 'http' asks again and again.
export function join(url, {
  Connection = globalThis.WebSocket, fetch = (...a) => globalThis.fetch(...a), ways = ['live', 'http'], maxWaiting = 64, maxRetryMs = 10000,
} = {}) {
  const handlers = new Map();
  const acks = new Map();
  const streams = new Map(); // name -> { last, seen, syncing, fn }
  const outbox = new Map(); // id -> { raw, sent, resolve, reject }
  const waiting = []; // sent once online
  let link, reopen, retry = 0, pick = 0, nextAck = 1, stopped = false, reconnectTimer, pumpTimer, gap = 20, nextPump = 0;
  let maxBytes = Infinity;
  let token, received = 0; // lets the server resend what a dropped connection missed

  const fire = (name, ...args) => handlers.get(name)?.forEach((fn) => fn(...args));
  function send(raw) {
    if (me.id) link.send(raw);
    else if (!stopped && waiting.length < maxWaiting) waiting.push(raw);
    else return false;
    return true;
  }

  // Symbols, so no message from the server can look like one of these.
  const [JOIN, DROP, REFUSED, DIRECT] = ['join', 'drop', 'refused', 'direct'].map(Symbol);
  const me = {
    id: null,
    remembered: false, // true when the last reconnect kept rooms and missed messages
    on(name, fn) {
      if (!handlers.has(name)) handlers.set(name, new Set());
      handlers.get(name).add(fn);
      return () => handlers.get(name).delete(fn);
    },
    onJoin: (fn) => me.on(JOIN, fn), // also after every reconnect
    onDrop: (fn) => me.on(DROP, fn),
    onRefused: (fn) => me.on(REFUSED, fn),
    onDirect: (fn) => me.on(DIRECT, fn),
    // Waits while offline. Returns false if too many are waiting.
    send: (name, data) => send(event(name, data)),
    ask(name, data, ms = 5000) {
      return new Promise((resolve, reject) => {
        const ackId = nextAck++;
        const raw = event(name, data, ackId);
        const t = setTimeout(() => { acks.delete(ackId); reject(new Error('timeout')); }, ms);
        const done = (fn) => (value) => { clearTimeout(t); acks.delete(ackId); fn(value); };
        acks.set(ackId, { resolve: done(resolve), reject: done(reject) });
        if (!send(raw)) { clearTimeout(t); acks.delete(ackId); reject(new Error('offline')); }
      });
    },
    // To one person who shares a room with you.
    sendTo(id, data) {
      if (me.id) link.send(JSON.stringify([2, id, data]));
    },
    // Delivers saved messages in order from `after`, then live ones, and fetches anything missed.
    follow(stream, fn, { after = 0 } = {}) {
      if (streams.has(stream)) throw new Error(`already following ${stream}`);
      streams.set(stream, { last: after, seen: after, syncing: false, fn });
      if (me.id) sync(stream);
      return () => {
        if (streams.delete(stream) && me.id) link.send(JSON.stringify([7, stream]));
      };
    },
    // Resolves with the message number once the server has saved it. Retries until then.
    save(stream, data, { id = newId() } = {}) {
      return new Promise((resolve, reject) => {
        if (stopped) throw new Error('closed');
        if (outbox.has(id)) throw new Error(`${id} is already being saved`);
        if (data instanceof ArrayBuffer || ArrayBuffer.isView(data)) throw new TypeError('saved messages must be JSON, not bytes');
        outbox.set(id, { raw: JSON.stringify([6, stream, id, data ?? null]), sent: 0, resolve, reject });
        pump();
      });
    },
    // For when you know the server is back. Checks the connection if there seems to be one.
    retry() {
      if (me.id) link.send('[3]'); else reopen?.();
    },
    leave() {
      stopped = true;
      clearTimeout(reconnectTimer);
      clearTimeout(pumpTimer);
      giveUp('closed');
      link.close();
    },
  };

  function giveUp(reason) {
    for (const { reject } of outbox.values()) reject(new Error(reason));
    outbox.clear();
  }
  function sync(stream) {
    const s = streams.get(stream);
    s.syncing = true;
    link.send(JSON.stringify([5, stream, s.last]));
  }
  function saved(stream, prev, rows, more) {
    const s = streams.get(stream);
    if (!s) return;
    if (prev === null) { streams.delete(stream); return fire(REFUSED, stream); }
    if (rows.length) s.seen = Math.max(s.seen, rows.at(-1)[0]);
    if (prev > s.last) { if (!s.syncing) sync(stream); return; } // something is missing
    for (const [seq, data] of rows) {
      if (seq <= s.last) continue; // already delivered
      s.last = seq;
      try { s.fn(data, seq); } catch (e) { console.error(e); }
      if (!streams.has(stream)) return;
    }
    if (more || s.last < s.seen) sync(stream); else s.syncing = false;
  }
  // One at a time, at no more than half the server's rate limit.
  function pump() {
    clearTimeout(pumpTimer);
    if (!me.id || !outbox.size) return;
    const now = Date.now();
    if (now < nextPump) { pumpTimer = setTimeout(pump, nextPump - now); return; }
    for (const [id, m] of outbox) {
      // The server would hang up, and again after every reconnect.
      if (new TextEncoder().encode(m.raw).length > maxBytes) {
        outbox.delete(id);
        m.reject(new Error(`too large: the server allows ${maxBytes} bytes`));
        continue;
      }
      if (now - m.sent < RETRY_PUBLISH) continue;
      m.sent = now;
      link.send(m.raw);
      nextPump = now + gap;
      pumpTimer = setTimeout(pump, gap);
      return;
    }
    pumpTimer = setTimeout(pump, 1000);
  }

  function open() {
    reopen = undefined;
    const polling = ways[pick % ways.length] === 'http';
    const resume = !polling && token ? `${url.includes('?') ? '&' : '?'}_oxi=${token}.${received}` : '';
    const mine = polling ? openPoll(url, fetch) : new Connection(url + resume);
    let greeted = false, over = false, heartbeat, resync, silent = false;
    link = mine;
    mine.binaryType = 'arraybuffer';
    const opening = setTimeout(kill, OPEN_WITHIN);

    function down() {
      if (over) return;
      over = true;
      clearTimeout(opening);
      clearInterval(heartbeat);
      clearInterval(resync);
      pick = greeted ? 0 : pick + 1; // never got through: try the other way
      if (me.id) { me.id = null; fire(DROP); }
      if (stopped) return;
      const wait = Math.min(maxRetryMs, 250 * 2 ** retry++) * (0.5 + Math.random() / 2);
      reopen = () => { clearTimeout(reconnectTimer); retry = 0; open(); };
      reconnectTimer = setTimeout(open, wait);
    }
    // close() can wait a long time on a dead network, so do not depend on its event.
    function kill() { mine.close(); down(); }

    function hello([, id, newToken, resumed, limit]) {
      maxBytes = Number(newToken.split('-')[1]) || Infinity;
      greeted = true;
      clearTimeout(opening);
      if (!resumed) received = 1;
      token = polling ? undefined : newToken;
      gap = 2000 / limit;
      retry = 0;
      me.id = id;
      me.remembered = Boolean(resumed);
      // Browsers hide WebSocket pings, so check the connection ourselves. Polling notices on its own.
      if (!polling) {
        heartbeat = setInterval(() => {
          if (silent) return kill();
          silent = true;
          mine.send('[3]');
        }, PING_EVERY);
      }
      fire(JOIN, id); // first, so handlers can rejoin rooms before queued messages go out
      while (waiting.length && me.id) link.send(waiting.shift());
      if (!me.id) return;
      const syncAll = () => { for (const name of streams.keys()) sync(name); };
      syncAll();
      resync = setInterval(syncAll, RESYNC_EVERY);
      for (const m of outbox.values()) m.sent = 0;
      pump();
    }

    mine.onerror = down; // Node sends no close event when the server cannot be reached
    mine.onclose = down;
    mine.onmessage = ({ data }) => {
      if (over) return;
      silent = false;
      const msg = decode(data);
      const [type, a, b, c, d] = msg;
      if (type === 0) return hello(msg);
      received++;
      if (typeof type === 'string') {
        fire(type, a, (value) => { if (b !== undefined) send(encode([1, b, value])); });
      } else if (type === 1) acks.get(a)?.resolve(b);
      else if (type === 2) fire(DIRECT, { from: a, data: b });
      else if (type === 8) acks.get(a)?.reject(new Error(b));
      else if (type === 4) { stopped = true; giveUp('refused'); fire(REFUSED); }
      else if (type === 5) saved(a, b, c, d);
      else if (type === 6) {
        const m = outbox.get(a);
        outbox.delete(a);
        if (b === null) m?.reject(new Error('refused')); else m?.resolve(b);
      }
    };
  }
  open();
  return me;
}
