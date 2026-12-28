const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { createServer } = require('../../index.js');

const files = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/client/index.js': ['../../client/index.js', 'text/javascript'],
  '/client/codec.js': ['../../client/codec.js', 'text/javascript'],
  '/client/poll.js': ['../../client/poll.js', 'text/javascript'],
  '/client/webrtc.js': ['../../client/webrtc.js', 'text/javascript'],
};

(async () => {
  const members = new Map(); // id -> name
  const io = await createServer({
    port: 3001,
    host: '127.0.0.1',
    // Demo only: anyone may pick a name. Check a real token here.
    authorize: (url) => ({ name: (url.searchParams.get('name') || 'guest').slice(0, 30) }),
  });
  io.on('connection', (socket) => {
    const { name } = socket.user;
    socket.on('join', (_, reply) => {
      if (members.has(socket.id)) return;
      socket.join('lobby');
      // Reply first: the newcomer must know the others before their WebRTC signals arrive.
      reply([...members]);
      members.set(socket.id, name);
      socket.to('lobby').emit('peer-joined', [socket.id, name]);
    });
    socket.on('chat', (text) => {
      if (members.has(socket.id) && typeof text === 'string') io.to('lobby').emit('chat', { name, text: text.slice(0, 500) });
    });
    socket.on('disconnect', () => {
      if (members.delete(socket.id)) io.to('lobby').emit('peer-left', socket.id);
    });
  });

  http.createServer((req, res) => {
    const file = files[req.url];
    if (!file) return res.writeHead(404).end();
    res.writeHead(200, { 'content-type': file[1] }).end(fs.readFileSync(path.join(__dirname, file[0])));
  }).listen(8080, '127.0.0.1', () => console.log('Open http://127.0.0.1:8080 in two tabs'));
})();
