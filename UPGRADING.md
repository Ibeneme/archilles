# Upgrading from 0.2

Version 0.3 uses plain words, so names in your code change. Messages between clients and servers did not: 0.2 clients keep working with a 0.3 server. Upgrade linked servers together, because older ones do not understand the messages between them.

An old option name is refused at the start, so a forgotten `authorize` cannot leave your server open.

## Server

| 0.2 | 0.3 |
|---|---|
| `createServer` | `startServer` |
| `io.on('connection', fn)` | `server.onJoin(fn)` |
| `io.use(fn)`, `io.of(path)` | `server.check(fn)`, `server.area(path)` |
| `io.to(room).emit(…)` | `server.room(room).send(…)` |
| `io.append(…)` | `server.save(…)` |
| `socket.emit`, `socket.request` | `person.send`, `person.ask` |
| `socket.join(room)` | `person.enter(room)` |
| `socket.to(room).emit(…)` | `person.room(room).send(…)` |
| `socket.on('disconnect', fn)` | `person.onLeave(fn)` |
| `socket.disconnect()` | `person.remove()` |
| `authorize`, `authorizeStream` | `allow`, `allowTopic` |
| `recoverMs`, `maxQueue` | `rememberMs`, `maxWaiting` |
| `adapter`, `store` | `link`, `save` |
| `meshAdapter({ peers })` from `archilles/mesh` | `linkServers({ servers })` from `archilles/link` |
| `redisAdapter` from `archilles/redis-adapter` | `linkWithRedis` from `archilles/link-redis` |
| `sqliteStore` from `archilles/sqlite-store` | `saveToFile` from `archilles/save-file` |
| `store.prune` | `store.keepNewest` |
| `redisStore` from `archilles/redis-store` | `saveToRedis` from `archilles/save-redis` |

`check` must return true to let someone in. In 0.2 only `false` refused them.

Someone who sends too fast is now slowed down instead of disconnected.

## Clients

The same words in every language, in its own style: `on_join` in Python and Ruby, `OnJoin` in Go.

| 0.2 | 0.3 |
|---|---|
| `connect(url)` | `join(url)` |
| `emit`, `request` | `send`, `ask` |
| `subscribe`, `publish` | `follow`, `save` |
| `on('connect')`, `on('disconnect')`, `on('refused')` | `onJoin`, `onDrop`, `onRefused` |
| `signal(id, data)`, `on('signal')` with `payload` | `sendTo(id, data)`, `onDirect` with `data` |
| `recovered`, `close()` | `remembered`, `leave()` |
| `transports: ['ws', 'poll']`, `queue` | `ways: ['live', 'http']`, `maxWaiting` |
| `WebSocketImpl`, `fetchImpl` | `Connection`, `fetch` |
| `createPeer(socket, id, { polite })` from `archilles/webrtc` | `startCall(me, id)` from `archilles/call` |
| `pc`, `close()`, `RTC`, `iceServers` | `connection`, `end()`, `Connection`, `relays` |

Python: `await connected()` is now `await joined()`. Ruby: `Archilles.open` is now `Archilles.join`.
