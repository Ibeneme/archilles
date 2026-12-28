# Oxiwire

A small real-time library. Rust handles sockets, rooms, broadcasts and WebRTC signaling; you write your app in JavaScript. Not wire-compatible with Socket.IO.

## Build and test

Needs Rust 1.85 or newer and Node 22 or newer.

```bash
npm run build
npm test
```

## Server

```js
const { createServer } = require('oxiwire');

(async () => {
  const io = await createServer({
    port: 3000,
    // Replace with a real token check. Return null to refuse.
    authorize: (url) => (process.env.TOKEN && url.searchParams.get('token') === process.env.TOKEN ? { name: 'demo' } : null),
  });
  io.on('connection', (socket) => {
    socket.on('join', (room, reply) => {
      socket.join(room); // check that this user may enter the room
      socket.to(room).emit('peer-joined', socket.id);
      reply('ok');
    });
    // check that this user is in the room before broadcasting
    socket.on('chat', ({ room, text }) => io.to(room).emit('chat', { from: socket.id, text }));
  });
})();
```

## Client

```js
import { connect } from 'oxiwire/client';

const socket = connect('wss://example.com/?token=YOUR_TOKEN');
socket.on('connect', () => socket.request('join', 'lobby'));
socket.on('chat', (message) => console.log(message));
```

The client reconnects on its own. `emit` returns `false` while offline; nothing is queued.

## WebRTC

```js
import { createPeer } from 'oxiwire/webrtc';

const peer = createPeer(socket, otherId, { polite: false }); // the other side uses polite: true
const channel = peer.fast(); // both sides must call this
```

- Both people must share a room, or the server drops their signals.
- Both sides must call `createPeer` before the first signal arrives. Have them agree they are ready through your server first.
- Production calls need your own TURN server. Large group calls need a media server.
- Expo Go has no WebRTC; use a development build with `react-native-webrtc`.

The WebRTC helper has not been tested against a real `RTCPeerConnection`.

## Before production

- Put it behind a proxy such as Caddy or Nginx so clients use `wss://`.
- Add rate limits and room permission checks. Client messages can pile up in memory if JavaScript falls behind.
- One process only: several servers need something like Redis between them.
- No HTTP long-polling fallback and no binary messages.
- A client with more than 256 waiting messages is disconnected. Messages over 64 KB are refused.
- Build the add-on on each operating system you ship to.
