const { createHash, timingSafeEqual } = require('node:crypto');
const { createServer } = require('../index.js');

// Links servers directly, without Redis. Each server connects to every other one.
// Traffic is not encrypted: keep `port` on a private network, or use wss:// peers behind a proxy.
async function meshAdapter({ port, host = '0.0.0.0', peers, secret }) {
  if (!secret) throw new Error('meshAdapter needs a secret shared by all servers');
  const { connect } = await import('../client/index.js');
  const hash = (s) => createHash('sha256').update(s).digest();
  const io = await createServer({
    port, host, maxQueue: 100000, recoverMs: 60000,
    authorize: (url) => timingSafeEqual(hash(url.searchParams.get('secret') ?? ''), hash(secret)),
  });
  io.on('connection', (socket) => socket.join('all'));
  let links = [];
  return {
    port: io.port,
    publish: (text) => io.to('all').emit('m', text),
    subscribe(fn) {
      links = peers.map((peer) => {
        const link = connect(`${peer}/?secret=${encodeURIComponent(secret)}`, { transports: ['ws'] });
        link.on('m', fn);
        link.on('refused', () => console.error(`[archilles] ${peer} refused the mesh secret`));
        return link;
      });
    },
    close() { links.forEach((l) => l.close()); io.close(); },
  };
}
module.exports = { meshAdapter };
