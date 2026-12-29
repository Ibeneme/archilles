# Archilles

A real-time library with rooms, reconnects, saved messages and WebRTC signaling. Rust handles the connections; you write your server in JavaScript or TypeScript. Clients exist for JavaScript, Python, Go, PHP, Ruby and Swift, and because it is plain WebSocket, [any other client can connect too](PROTOCOL.md).

It is not wire-compatible with Socket.IO. It is young: version 0.2, with no known production use yet.

## Install

The server runs on Node 22.13 or newer. Prebuilt for macOS (arm64, x64), Linux with glibc (arm64, x64) and Windows (x64); on Alpine, build from source.

**JavaScript and TypeScript**, server and client:

```bash
npm install https://github.com/Ibeneme/archilles/releases/download/v0.2.0/archilles-0.2.0.tgz
```

**Python** 3.10 or newer:

```bash
pip install "git+https://github.com/Ibeneme/archilles@v0.2.0#subdirectory=clients/python"
```

**Go** 1.23 or newer:

```bash
go get github.com/Ibeneme/archilles/clients/go@v0.2.0
```

**PHP** 8.1 or newer:

```bash
composer config repositories.archilles vcs https://github.com/Ibeneme/archilles
composer require ibeneme/archilles:^0.2
```

**Ruby and Rails**, Ruby 3.1 or newer, in your Gemfile:

```ruby
gem "archilles", git: "https://github.com/Ibeneme/archilles", tag: "v0.2.0", glob: "clients/ruby/*.gemspec"
```

**Swift** (iOS 15, macOS 12): add the package `https://github.com/Ibeneme/archilles`, version 0.2.0.

| Client | WebSocket | Reconnect | HTTP fallback | Recovery | Saved messages |
|---|---|---|---|---|---|
| JavaScript | yes | yes | yes | yes | yes |
| Go | yes | yes | yes | yes | yes |
| Python | yes | yes | yes | yes | yes |
| Swift | yes | yes | no | yes | yes |
| PHP, Ruby | no, HTTP only | yes | always HTTP | brief drops | yes |

## Server

```js
const { createServer } = require('archilles');

(async () => {
  const io = await createServer({
    port: 3000,
    recoverMs: 60000, // a client that drops for up to a minute misses nothing
    // Replace with a real token check. Return null to refuse.
    authorize: (url) => (process.env.TOKEN && url.searchParams.get('token') === process.env.TOKEN ? { name: 'demo' } : null),
  });
  io.on('connection', (socket) => {
    socket.on('join', (room, reply) => {
      socket.join(room); // check that this user may enter the room
      reply('ok');
    });
    // check that this user is in the room before broadcasting; see examples/chat
    socket.on('chat', ({ room, text }) => io.to(room).emit('chat', { from: socket.id, text }));
  });
})();
```

Also available: `socket.request(name, data)` waits for a reply from the client, `io.of('/admin')` is a separate namespace, and `io.use(async (socket) => …)` can refuse a client by returning `false`. Data can be JSON or bytes.

## Clients

```js
import { connect } from 'archilles/client';

const socket = connect('wss://example.com/?token=YOUR_TOKEN');
socket.on('connect', () => socket.request('join', 'lobby')); // runs again after every reconnect
socket.on('chat', (message) => console.log(message));
socket.emit('chat', { room: 'lobby', text: 'hi' }); // queued if offline
```

```python
from archilles import Archilles

socket = Archilles("wss://example.com/?token=YOUR_TOKEN")  # inside a running event loop
socket.on("chat", print)
await socket.connected()
await socket.request("join", "lobby")
```

```go
c := archilles.Connect("wss://example.com/?token=YOUR_TOKEN", nil)
c.On("chat", func(d archilles.Data, _ func(any)) { fmt.Println(string(d.JSON)) })
_, err := c.Request(ctx, "join", "lobby")
```

```swift
let socket = Archilles(URL(string: "wss://example.com/?token=YOUR_TOKEN")!)
socket.on("chat") { data, _ in print(data) }
_ = try await socket.request("join", "lobby")
```

### Sending to rooms from Rails, PHP or any backend

Give your backend its own namespace with its own key:

```js
const io = await createServer({
  authorize: (url) => (url.pathname === '/backend'
    ? url.searchParams.get('key') === process.env.BACKEND_KEY
    : checkUser(url)),
});
io.of('/backend').on('connection', (socket) => {
  socket.on('to', ([room, name, data], reply) => { io.to(room).emit(name, data); reply(true); });
});
```

```ruby
Archilles.open("https://example.com/backend?key=#{ENV.fetch("BACKEND_KEY")}") do |io|
  io.request("to", ["order-42", "shipped", { eta: "Friday" }])
end
```

```php
$io = new Archilles\Client('https://example.com/backend?key=' . getenv('BACKEND_KEY'));
$io->request('to', ['order-42', 'shipped', ['eta' => 'Friday']]);
$io->close();
```

Each call makes about four short HTTP requests, so in Rails put it in a job.

## Saved messages

Events are sent once. For messages that must arrive, use a stream: they are saved first, numbered, and fetched again after any gap, long disconnect or server crash.

```js
const { sqliteStore } = require('archilles/sqlite-store'); // or redisStore from archilles/redis-store

const io = await createServer({
  store: sqliteStore('messages.db'),
  authorizeStream: (socket, stream, action) => stream === `orders:${socket.user.id}`, // default: nobody
});
await io.append('orders:7', { status: 'paid' });
```

```js
socket.subscribe('orders:7', (data, seq) => { show(data); localStorage.seq = seq; }, { after: Number(localStorage.seq ?? 0) });
await socket.publish('orders:7', { note: 'leave at the door' }); // resolves once saved
```

- A message is saved once, even when the client retries.
- Within one connection object, your handler gets each message once and in order. After a restart it continues from the number you kept, so a message can repeat if you crash before keeping its number.
- A `publish` that has not resolved lives in memory only. If the app is closed first, send it again with the same `id`.
- Nothing is deleted for you. With SQLite, call `store.prune(stream, keep)`. Redis streams keep growing.

## Several servers

Link servers directly, without Redis:

```js
const { meshAdapter } = require('archilles/mesh');

const adapter = await meshAdapter({
  port: 4000, // private network only: this traffic is not encrypted
  peers: ['ws://10.0.0.2:4000', 'ws://10.0.0.3:4000'],
  secret: process.env.MESH_SECRET,
});
const io = await createServer({ port: 3000, adapter });
```

Or through Redis, with `redisAdapter(client, subscriber)` from `archilles/redis-adapter`. Rooms, signals and saved messages then work across servers. Saved messages also need a store that all servers share.

WebSocket clients need no sticky sessions. Clients using the HTTP fallback do, and recovery only works when the client returns to the same server.

## WebRTC

```js
import { createPeer } from 'archilles/webrtc';

const peer = createPeer(socket, otherId, { polite: false }); // the other side uses polite: true
const channel = peer.fast(); // both sides must call this
```

- Both people must share a room, or the server drops their signals.
- Signals that arrive before `createPeer` is called are lost. [examples/chat](examples/chat) shows an order that works.
- Production calls need your own TURN server. Large group calls need a media server.
- Expo Go has no WebRTC; use a development build with `react-native-webrtc`.

## Before production

- Put it behind a proxy such as Caddy or Nginx so clients use `wss://`. Limit connections per IP there.
- Add room permission checks: any connected client can send any event with any data.
- A client is disconnected when it sends more than `maxMessagesPerSecond` (100), sends a message over `maxMessageBytes` (64 KB), or has more than `maxQueue` (256) messages waiting. The last one also means you cannot emit more than 256 messages to one client at once.

## Upgrading from 0.1

The message format changed, so upgrade servers and clients together. `emit` now queues while offline, and calling `on` twice on the server adds a second handler instead of replacing the first.

## Develop

Needs Rust 1.85 or newer.

```bash
npm install
npm run build
npm test
npm run example
```

The example is a chat at http://127.0.0.1:8080. Open it in two tabs.

## Benchmark

`npm install --prefix bench && node bench/run.js`. Apple M1, Node 22, Socket.IO 4.8.4, 200 local clients, 100-character messages, median of 3 runs of 2,000 rounds:

| Test | Archilles | Socket.IO |
|---|---|---|
| Broadcasts in bursts of 50 | 1,315,857 msg/s, 93 ms CPU | 343,776 msg/s, 1,122 ms CPU |
| One broadcast at a time | 157,144 msg/s, 1,492 ms CPU | 200,052 msg/s, 1,196 ms CPU |
| Each client sends one message and gets it back | 97,161 msg/s, 4,850 ms CPU | 67,034 msg/s, 5,585 ms CPU |
| Memory per connected client | 32 KB | 44 KB |

With one broadcast at a time, both servers spend most of their time in the operating system's send call, one per client, so neither can be much faster there. Measure your own traffic before you switch.

## Made by

[Ibeneme](https://github.com/Ibeneme) at [Boring Thinkers](https://www.boringthinkers.com), a software engineering studio.

## License

MIT
