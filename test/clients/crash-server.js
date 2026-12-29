const { startServer } = require('../../index.js');
const { saveToFile } = require('../../save/file.js');

if (process.send) {
  const [file, port] = process.argv.slice(2);
  startServer({ port: Number(port), host: '127.0.0.1', save: saveToFile(file), allowTopic: () => true, maxMessagesPerSecond: 1000 })
    .then((app) => {
      app.onJoin((s) => s.on('echo', (d, reply) => reply(d)));
      process.send(app.port);
    });
}
