export function connect(url, { WebSocketImpl = globalThis.WebSocket } = {}) {
  const handlers = new Map();
  const acks = new Map();
  let ws, retry = 0, nextAck = 1, stopped = false, timer;
  const fire = (name, data) => handlers.get(name)?.forEach((fn) => fn(data));

  const socket = {
    id: null,
    on(name, fn) {
      if (!handlers.has(name)) handlers.set(name, new Set());
      handlers.get(name).add(fn);
      return () => handlers.get(name).delete(fn);
    },
    // Returns false while offline; nothing is queued.
    emit(name, data) {
      if (!socket.id) return false;
      ws.send(JSON.stringify(['e', name, data]));
      return true;
    },
    request(name, data, ms = 5000) {
      return new Promise((resolve, reject) => {
        if (!socket.id) return reject(new Error('offline'));
        const ackId = nextAck++;
        const t = setTimeout(() => { acks.delete(ackId); reject(new Error('timeout')); }, ms);
        acks.set(ackId, (value) => { clearTimeout(t); resolve(value); });
        ws.send(JSON.stringify(['e', name, data, ackId]));
      });
    },
    signal(to, payload) {
      if (socket.id) ws.send(JSON.stringify(['s', to, payload]));
    },
    close() {
      stopped = true;
      clearTimeout(timer);
      ws.close();
    },
  };

  function open() {
    ws = new WebSocketImpl(url);
    ws.onmessage = ({ data }) => {
      const [type, a, b] = JSON.parse(data);
      if (type === 'hello') { socket.id = a; retry = 0; fire('connect', a); }
      else if (type === 'e') fire(a, b);
      else if (type === 'a') { acks.get(a)?.(b); acks.delete(a); }
      else if (type === 's') fire('signal', { from: a, payload: b });
    };
    ws.onerror = () => {};
    ws.onclose = () => {
      if (socket.id) { socket.id = null; fire('disconnect'); }
      if (stopped) return;
      const wait = Math.min(10000, 250 * 2 ** retry++) * (0.5 + Math.random() / 2);
      timer = setTimeout(open, wait);
    };
  }
  open();
  return socket;
}
