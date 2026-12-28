# Archilles

A small real-time library. Rust handles sockets, rooms, broadcasts and WebRTC signaling; you write your app in JavaScript. Not wire-compatible with Socket.IO.

## Install

```bash
npm install https://github.com/Ibeneme/archilles/releases/download/v0.1.0/archilles-0.1.0.tgz
```

The release includes prebuilt add-ons for macOS (arm64, x64), Linux with glibc (arm64, x64) and Windows (x64). On anything else, such as Alpine, build from source. Needs Node 22 or newer.

## Try the demo

Chat plus a direct WebRTC message between two tabs:

```bash
npm run build
npm run example
```

Open http://127.0.0.1:8080 in two tabs.

## Build and test

Needs Rust 1.85 or newer and Node 22 or newer.

```bash
npm run build
npm test
```

## Server

```js
const { createServer } = require('archilles');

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
    // check that this user is in the room before broadcasting; see examples/chat
    socket.on('chat', ({ room, text }) => io.to(room).emit('chat', { from: socket.id, text }));
  });
})();
```

## Client

```js
import { connect } from 'archilles/client';

const socket = connect('wss://example.com/?token=YOUR_TOKEN');
socket.on('connect', () => socket.request('join', 'lobby'));
socket.on('chat', (message) => console.log(message));
```

The client reconnects on its own. `emit` returns `false` while offline; nothing is queued.

## WebRTC

```js
import { createPeer } from 'archilles/webrtc';

const peer = createPeer(socket, otherId, { polite: false }); // the other side uses polite: true
const channel = peer.fast(); // both sides must call this
```

- Both people must share a room, or the server drops their signals.
- Signals that arrive before `createPeer` is called are lost. [examples/chat](examples/chat) shows an order that works: reply to the newcomer with the people present, then announce the newcomer.
- Production calls need your own TURN server. Large group calls need a media server.
- Expo Go has no WebRTC; use a development build with `react-native-webrtc`.

## Before production

- Put it behind a proxy such as Caddy or Nginx so clients use `wss://`.
- Add room permission checks: any connected client can send any event with any data.
- A client sending more than `maxMessagesPerSecond` (default 100) is disconnected. Limit connections per IP at your proxy.
- One process only: several servers need something like Redis between them.
- No HTTP long-polling fallback and no binary messages.
- A client with more than 256 waiting messages is disconnected. Messages over 64 KB are refused.

## Benchmark

`bench/run.js` compares Archilles with Socket.IO on your own machine:

```bash
npm run build
npm install --prefix bench
node bench/run.js
```

Apple M1, Node 22, Socket.IO 4.8.4, 200 local clients, 100-character messages, median of 3 runs of 2,000 broadcasts:

| Sending pattern | Archilles | Socket.IO |
|---|---|---|
| Bursts of 50 broadcasts, messages per second | 996,000 | 362,000 |
| Bursts of 50, server CPU time | 1,024 ms | 1,096 ms |
| One broadcast at a time, messages per second | 137,000 | 221,000 |
| One at a time, server CPU time | 5,636 ms | 1,222 ms |

Archilles is faster for bursts. Socket.IO is faster and uses much less CPU for single, spaced-out broadcasts. Measure your own traffic before you switch.

## License

MIT
