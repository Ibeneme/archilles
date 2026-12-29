// HTTP long-polling with the small part of the browser's connection interface that index.js uses.
// Restores order and lost responses itself: each poll says how many messages have arrived.
const toWire = (raw) => {
  if (typeof raw === 'string') return raw;
  let s = '';
  for (const byte of raw) s += String.fromCharCode(byte);
  return { b: btoa(s) };
};
const fromWire = (w) => (typeof w === 'string' ? w : Uint8Array.from(atob(w.b), (c) => c.charCodeAt(0)));

export function openPoll(url, fetch) {
  const base = url.replace(/^ws/, 'http');
  const at = (control) => `${base}${base.includes('?') ? '&' : '?'}_oxi=${control}`;
  const out = [];
  let token, received = 0, posting = false, closed = false, abort;

  async function call(control, options, ms) {
    abort = control === 'post' ? abort : new AbortController();
    const controller = control === 'post' ? new AbortController() : abort;
    const timer = setTimeout(() => controller.abort(), ms);
    try {
      const res = await fetch(at(control === 'post' ? token : control), { ...options, signal: controller.signal });
      if (!res.ok) throw Object.assign(new Error(`HTTP ${res.status}`), { final: true });
      return await res.json();
    } finally { clearTimeout(timer); }
  }
  function fail() {
    if (closed) return;
    closed = true;
    abort?.abort();
    link.onclose?.();
  }
  async function loop() {
    let failures = 0;
    while (!closed) {
      try {
        const frames = await call(token ? `${token}.${received}` : 'poll', {}, 30000);
        failures = 0;
        for (const frame of frames) {
          if (closed) return;
          received++;
          if (!token && typeof frame === 'string' && frame.startsWith('[0,')) token = JSON.parse(frame)[2];
          link.onmessage?.({ data: fromWire(frame) });
        }
        if (!token) return fail();
      } catch (e) {
        if (!token || e.final || ++failures > 3) return fail();
        await new Promise((r) => setTimeout(r, 1000));
      }
    }
  }
  async function flush() {
    if (posting) return;
    posting = true;
    try {
      while (out.length && !closed) {
        const batch = [];
        // At most one second of messages at the default rate limit, so the request does not time out.
        for (let size = 0; out.length && size < 65536 && batch.length < 100; size += batch.at(-1).length) batch.push(out.shift());
        await call('post', { method: 'POST', body: JSON.stringify(batch.map(toWire)) }, 15000);
      }
    } catch { fail(); }
    posting = false;
  }

  const link = {
    send(raw) { out.push(raw); flush(); },
    close() {
      if (token && !closed) fetch(at(`${token}.close`), { method: 'POST', keepalive: true }).catch(() => {});
      fail();
    },
  };
  loop();
  return link;
}
