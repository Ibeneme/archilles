const { existsSync } = require('node:fs');
const { join } = require('node:path');

// A local build wins over the prebuilt add-on shipped in releases.
const local = join(__dirname, 'archilles.node');
const native = require(existsSync(local) ? local : `./prebuilds/${process.platform}-${process.arch}.node`);

async function createServer({ port = 3000, host = '0.0.0.0', maxMessagesPerSecond = 100, authorize = () => ({}) } = {}) {
  const sockets = new Map();
  let onConnection = () => {};
  let server;

  async function open(id, path) {
    const socket = {
      id, handlers: new Map(), pending: [], ready: false,
      on: (name, fn) => socket.handlers.set(name, fn),
      emit: (name, data) => server.send(id, JSON.stringify(['e', name, data])),
      join: (room) => server.join(id, room),
      leave: (room) => server.leave(id, room),
      to: (room) => ({ emit: (name, data) => server.publish(room, JSON.stringify(['e', name, data]), id) }),
      disconnect: () => server.disconnect(id),
    };
    sockets.set(id, socket);
    try {
      const user = await authorize(new URL(path, 'http://x'));
      if (!sockets.has(id)) return; // left while we were checking
      if (!user) return server.disconnect(id);
      socket.user = user;
      onConnection(socket);
    } catch (e) {
      console.error('[archilles] authorize or connection handler error:', e);
      return server.disconnect(id);
    }
    socket.ready = true;
    server.send(id, JSON.stringify(['hello', id]));
    socket.pending.splice(0).forEach((text) => receive(socket, text));
  }

  async function receive(socket, text) {
    try {
      const [type, name, data, ackId] = JSON.parse(text);
      if (type !== 'e' || name === 'disconnect') return; // clients may not fake a disconnect
      const reply = ackId === undefined ? () => {}
        : (value) => server.send(socket.id, JSON.stringify(['a', ackId, value]));
      await socket.handlers.get(name)?.(data, reply);
    } catch (e) {
      console.error('[archilles] bad message or handler error:', e.message);
    }
  }

  async function closed(socket) {
    try { await socket.handlers.get('disconnect')?.(); } catch (e) { console.error('[archilles] disconnect handler error:', e); }
  }

  server = await native.listen(host, port, maxMessagesPerSecond, ({ kind, id, data }) => {
    if (kind === 'open') return void open(id, data);
    const socket = sockets.get(id);
    if (!socket) return;
    if (kind === 'close') {
      sockets.delete(id);
      if (socket.ready) closed(socket);
    } else if (socket.ready) receive(socket, data);
    else if (socket.pending.length < 32) socket.pending.push(data);
  });

  return {
    port: server.port,
    on: (_, fn) => { onConnection = fn; },
    to: (room) => ({ emit: (name, data) => server.publish(room, JSON.stringify(['e', name, data])) }),
    close: () => server.close(),
  };
}
module.exports = { createServer };
