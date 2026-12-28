const { createServer } = require('../../index.js');
const { sqliteStore } = require('../../store/sqlite.js');

if (process.send) {
  const [file, port] = process.argv.slice(2);
  createServer({ port: Number(port), host: '127.0.0.1', store: sqliteStore(file), authorizeStream: () => true, maxMessagesPerSecond: 1000 })
    .then((io) => {
      io.on('connection', (s) => s.on('echo', (d, reply) => reply(d)));
      process.send(io.port);
    });
}
