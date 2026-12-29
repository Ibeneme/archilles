const { createHash, timingSafeEqual } = require('node:crypto');
const { startServer } = require('../index.js');

const JOIN_WITHIN = 100; // a new server waits this long for the others before it takes clients

// Links servers directly, without Redis. Each server connects to every other one.
// Traffic is not encrypted: keep `port` on a private network, or use wss:// addresses behind a proxy.
async function linkServers({ port, host = '0.0.0.0', servers, secret }) {
  if (!secret) throw new Error('linkServers needs a secret shared by all servers');
  const { join } = await import('../client/index.js');
  const hash = (s) => createHash('sha256').update(s).digest();
  const server = await startServer({
    port, host, maxWaiting: 100000, maxWaitingBytes: 256 * 1024 * 1024, rememberMs: 60000,
    allow: (url) => timingSafeEqual(hash(url.searchParams.get('secret') ?? ''), hash(secret)),
  });
  let links = [];
  server.onJoin((person) => {
    person.enter('all');
    links.forEach((l) => l.retry()); // a server is back, so do not wait to connect to it
  });
  return {
    port: server.port,
    publish: (text) => server.room('all').send('m', text),
    async subscribe(fn) {
      links = servers.map((address) => {
        const link = join(`${address}/?secret=${encodeURIComponent(secret)}`, { ways: ['live'], maxRetryMs: 500 });
        link.on('m', fn);
        link.onRefused(() => console.error(`[archilles] ${address} refused the secret`));
        return link;
      });
      // Linked both ways means the first message already reaches everyone.
      const start = Date.now();
      const linked = async () => links.every((l) => l.id) && (await server.count()) >= links.length;
      while (Date.now() - start < JOIN_WITHIN && !(await linked())) await new Promise((r) => { setTimeout(r, 1); });
    },
    close() { links.forEach((l) => l.leave()); server.close(); },
  };
}
module.exports = { linkServers };
