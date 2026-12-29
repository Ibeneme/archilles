const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { startServer } = require('../../index.js');

const files = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/client/index.js': ['../../client/index.js', 'text/javascript'],
  '/client/codec.js': ['../../client/codec.js', 'text/javascript'],
  '/client/poll.js': ['../../client/poll.js', 'text/javascript'],
  '/client/call.js': ['../../client/call.js', 'text/javascript'],
};

(async () => {
  const names = new Map(); // id -> name, for everyone in the lobby
  const server = await startServer({
    port: 3001,
    host: '127.0.0.1',
    // Demo only: anyone may pick a name. Check a real login here.
    allow: (url) => ({ name: (url.searchParams.get('name') || 'guest').slice(0, 30) }),
  });
  server.onJoin((person) => {
    const { name } = person.user;
    person.on('enter', (_, reply) => {
      if (names.has(person.id)) return;
      person.enter('lobby');
      // Reply first: the newcomer must know the others before their calls arrive.
      reply([...names]);
      names.set(person.id, name);
      person.room('lobby').send('arrived', [person.id, name]);
    });
    person.on('chat', (text) => {
      if (names.has(person.id) && typeof text === 'string') server.room('lobby').send('chat', { name, text: text.slice(0, 500) });
    });
    person.onLeave(() => {
      if (names.delete(person.id)) server.room('lobby').send('left', person.id);
    });
  });

  http.createServer((req, res) => {
    const file = files[req.url];
    if (!file) return res.writeHead(404).end();
    res.writeHead(200, { 'content-type': file[1] }).end(fs.readFileSync(path.join(__dirname, file[0])));
  }).listen(8080, '127.0.0.1', () => console.log('Open http://127.0.0.1:8080 in two tabs'));
})();
