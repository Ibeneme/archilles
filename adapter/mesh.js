const { createHash, timingSafeEqual } = require('node:crypto');
const { createServer } = require('../index.js');

const JOIN_WITHIN = 100; // a new server waits this long for the others before it takes clients

// Links servers directly, without Redis. Each server connects to every other one.
// Traffic is not encrypted: keep `port` on a private network, or use wss:// peers behind a proxy.
async function meshAdapter({ port, host = '0.0.0.0', peers, secret }) {
  if (!secret) throw new Error('meshAdapter needs a secret shared by all servers');
  const { connect } = await import('../client/index.js');
  const hash = (s) => createHash('sha256').update(s).digest();
  const io = await createServer({
    port, host, maxQueue: 100000, maxQueueBytes: 256 * 1024 * 1024, recoverMs: 60000,
    authorize: (url) => timingSafeEqual(hash(url.searchParams.get('secret') ?? ''), hash(secret)),
  });
  let links = [];
  io.on('connection', (socket) => {
    socket.join('all');
    links.forEach((l) => l.reconnect()); // a server is back, so do not wait to connect to it
  });
  return {
    port: io.port,
    publish: (text) => io.to('all').emit('m', text),
    async subscribe(fn) {
      links = peers.map((peer) => {
        const link = connect(`${peer}/?secret=${encodeURIComponent(secret)}`, { transports: ['ws'], maxRetryMs: 500 });
        link.on('m', fn);
        link.on('refused', () => console.error(`[archilles] ${peer} refused the mesh secret`));
        return link;
      });
      // Linked both ways means the first message already reaches everyone.
      const start = Date.now();
      const linked = async () => links.every((l) => l.id) && (await io.count()) >= links.length;
      while (Date.now() - start < JOIN_WITHIN && !(await linked())) await new Promise((r) => { setTimeout(r, 1); });
    },
    close() { links.forEach((l) => l.close()); io.close(); },
  };
}
module.exports = { meshAdapter };
