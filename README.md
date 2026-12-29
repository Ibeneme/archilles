# Archilles

**Real-time communication for your app.** Archilles sends messages between people, apps and servers the moment they happen: chat, notifications, live updates, multiplayer games and calls.

You write a few lines of JavaScript in plain words. A fast core written in Rust carries the messages.

- **Live messages** to one person, one room or everyone
- **Questions and answers**: send a message and wait for the reply
- **Who is here**: see who is online
- **Reconnects**: people who lose signal come back and catch up
- **Guaranteed messages** that arrive once and in order, even after a crash
- **Calls**: voice, video and fast game data, straight between two people
- **Many servers that act as one**, when more people join
- **Works with** JavaScript, Python, Go, PHP, Ruby and Swift

**Status:** version 0.3, with no known production use yet.

## Your first real-time app

You need [Node](https://nodejs.org) 22.13 or newer. This makes a chat in two files.

**1.** Make a folder and install Archilles:

```bash
mkdir my-chat && cd my-chat && npm init -y && npm install archilles
```

**2.** Save this as `server.js`:

```js
const { startServer } = require('archilles');

startServer({ port: 3000, host: '127.0.0.1' }).then((server) => {
  server.onJoin((person) => {
    person.on('chat', (text) => {
      server.send('chat', text); // to everyone
    });
  });
  console.log('The server is running');
});
```

**3.** Save this as `chat.mjs`:

```js
import { join } from 'archilles/client';

const me = join('ws://127.0.0.1:3000');
me.on('chat', (text) => console.log('New message:', text));
process.stdin.on('data', (text) => me.send('chat', String(text).trim()));
```

**4.** Run `node server.js`. Then open two more terminals and run `node chat.mjs` in both. Type something in one and press Enter: it shows up in the other.

For a chat in the browser, with calls, see [examples/chat](examples/chat).

## The words

| Word | Meaning |
|---|---|
| `person` | Someone connected to your server |
| `me` | You, in the browser or app |
| `send` | Send a message |
| `on` | Do something when a message arrives |
| `ask` | Send a message and wait for the answer |
| `room` | A group of people, such as one chat or one game |
| `save` and `follow` | Messages that are kept, and getting them all in order |
| `allow` | Decides who may join |

## Install

The server needs [Node](https://nodejs.org) 22.13 or newer. It is ready to run on macOS (arm64, x64), Linux with glibc (arm64, x64) and Windows (x64); on Alpine Linux, build it yourself.

**JavaScript and TypeScript**, server and client:

```bash
npm install archilles
```

**Python** 3.10 or newer:

```bash
pip install "git+https://github.com/Ibeneme/archilles@v0.3.0#subdirectory=clients/python"
```

**Go** 1.23 or newer:

```bash
go get github.com/Ibeneme/archilles/clients/go@v0.3.0
```

**PHP** 8.1 or newer:

```bash
composer config repositories.archilles vcs https://github.com/Ibeneme/archilles
composer require ibeneme/archilles:^0.3
```

**Ruby and Rails**, Ruby 3.1 or newer, in your Gemfile:

```ruby
gem "archilles", git: "https://github.com/Ibeneme/archilles", tag: "v0.3.0", glob: "clients/ruby/*.gemspec"
```

**Swift** (iOS 15, macOS 12): add the package `https://github.com/Ibeneme/archilles`, version 0.3.0.

Every client reconnects by itself and can save and follow messages. JavaScript, Python and Go keep a live connection and switch to plain HTTP when a network blocks it. Swift only uses the live connection. PHP and Ruby always use plain HTTP, which suits websites and jobs.

## On the server

```js
const { startServer } = require('archilles');

(async () => {
  const server = await startServer({
    port: 3000,
    rememberMs: 60000, // someone who drops for up to a minute misses nothing
    // Who may join? Replace this with your own login check. Return null to say no.
    allow: (url) => (process.env.TOKEN && url.searchParams.get('token') === process.env.TOKEN ? { name: 'Ada' } : null),
  });

  server.onJoin((person) => {
    person.on('enter', (room, reply) => {
      person.enter(room); // first check that this person may go in
      reply('ok');
    });
    // first check that this person is in the room; examples/chat shows how
    person.on('chat', ({ room, text }) => server.room(room).send('chat', { from: person.id, text }));
    person.onLeave(() => console.log(person.id, 'left'));
  });
})();
```

### Send

```js
person.send('hello', 'only to this person');
person.sendOthers('hello', 'to everyone else');
person.room('lobby').send('hello', 'to everyone else in the room');
server.room('lobby').send('hello', 'to the whole room');
server.send('hello', 'to everyone');

const answer = await person.ask('ready?'); // waits for this person's answer
```

You can send anything JSON can hold, or bytes such as a picture.

### See who is here

```js
person.data = { name: 'Ada' };
await server.room('lobby').people(); // [{ id, data: { name: 'Ada' } }, …]
await server.room('lobby').count();
await server.count(); // everyone
```

### Remove someone

```js
person.enter(`user:${person.user.id}`); // when they join

server.room('user:7').remove(); // on every phone and laptop they use
```

They can join again unless `allow` says no.

### Separate areas

`server.area('/admin')` is a separate part of your app with its own rooms, for people who join `wss://example.com/admin`. Refuse people there with `check`:

```js
const admin = server.area('/admin');
admin.check((person) => person.user.isAdmin); // anything but a yes keeps them out
admin.onJoin((person) => { /* … */ });
```

## In the browser or app

```js
import { join } from 'archilles/client';

const me = join('wss://example.com/?token=YOUR_TOKEN');
me.onJoin(() => me.ask('enter', 'lobby')); // runs again after every reconnect
me.onDrop(() => console.log('Offline, trying again…'));
me.on('chat', (message) => console.log(message));
me.send('chat', { room: 'lobby', text: 'hi' }); // waits if you are offline
```

An address starts with `ws://` on your own computer and `wss://` on the internet, like `http://` and `https://`.

**Python**

```python
from archilles import join

me = join("wss://example.com/?token=YOUR_TOKEN")  # inside an async function
me.on("chat", print)
await me.joined()
await me.ask("enter", "lobby")
```

**Go**

```go
me := archilles.Join("wss://example.com/?token=YOUR_TOKEN", nil)
me.On("chat", func(d archilles.Data, _ func(any)) { fmt.Println(string(d.JSON)) })
_, err := me.Ask(ctx, "enter", "lobby")
```

**Swift**

```swift
let me = Archilles(URL(string: "wss://example.com/?token=YOUR_TOKEN")!)
me.on("chat") { data, _ in print(data) }
_ = try await me.ask("enter", "lobby")
```

### Send from Rails, PHP or any backend

Give your backend its own area and its own key:

```js
const server = await startServer({
  allow: (url) => (url.pathname === '/backend'
    ? url.searchParams.get('key') === process.env.BACKEND_KEY
    : checkUser(url)),
});
server.area('/backend').onJoin((backend) => {
  backend.on('tell', ([room, name, data], reply) => { server.room(room).send(name, data); reply(true); });
});
```

```ruby
Archilles.join("https://example.com/backend?key=#{ENV.fetch("BACKEND_KEY")}") do |me|
  me.ask("tell", ["order-42", "shipped", { eta: "Friday" }])
end
```

```php
$me = new Archilles\Client('https://example.com/backend?key=' . getenv('BACKEND_KEY'));
$me->ask('tell', ['order-42', 'shipped', ['eta' => 'Friday']]);
$me->leave();
```

Each call makes about four short requests, so in Rails put it in a job.

## Live messages that must not get lost

Archilles is not a database. But some live messages must arrive, such as a paid order or a chat message. `send` sends once; for these, use `save`: the message is stored first, gets a number, and is fetched again after a long time offline or a server crash. Messages about the same thing share a *topic*, such as `orders:7`.

On the server:

```js
const { saveToFile } = require('archilles/save-file'); // or saveToRedis from archilles/save-redis

const server = await startServer({
  save: saveToFile('messages.db'),
  // Who may read or write a topic? Nobody, unless you say so here.
  allowTopic: (person, topic, action) => topic === `orders:${person.user.id}`,
});
await server.save('orders:7', { status: 'paid' });
```

In the browser:

```js
me.follow('orders:7', (data, number) => { show(data); localStorage.last = number; }, { after: Number(localStorage.last ?? 0) });
await me.save('orders:7', { note: 'leave at the door' }); // done once it is really saved
```

- A message is saved once, even when the client tries again. It must be JSON, not bytes.
- You get each message once and in order. After the app restarts it continues from the number you kept, so a message can repeat if the app stops before you keep its number.
- A `save` that has not finished lives in memory only. If the app is closed first, save it again with the same `id`.
- Nothing is deleted for you. With a file, use `store.keepNewest(topic, 1000)` on what `saveToFile` returns. Topics in Redis keep growing.

## Calls

Voice, video and game data can go straight between two people instead of through your server.

```js
import { startCall } from 'archilles/call';

const call = startCall(me, theirId); // both people do this
const line = call.fast();            // and both do this
line.onopen = () => line.send('hi');
line.onmessage = ({ data }) => console.log(data);

call.end();
```

For voice or video, add your camera to `call.connection`, which is the browser's own call object.

- Both people must be in the same room.
- Both must start the call before the first data arrives. [examples/chat](examples/chat) shows an order that works.
- Some networks block direct links. For a real product, rent a relay ("TURN") server and pass it as `relays`.
- For calls with many people you also need a media server.
- In React Native, add a calling library and pass its connection class as `Connection`. Expo Go cannot make calls.

## When one server is not enough

```js
const { linkServers } = require('archilles/link');

const link = await linkServers({
  port: 4000, // private network only: this traffic is not encrypted
  servers: ['ws://10.0.0.2:4000', 'ws://10.0.0.3:4000'], // the others
  secret: process.env.LINK_SECRET,
});
const server = await startServer({ port: 3000, link });
```

Now `send`, `people`, `count`, `remove` and saved messages work across all of them. For saved messages, all servers must save to the same place. If you already use Redis, `linkWithRedis(client, subscriber)` from `archilles/link-redis` does the same.

With `linkServers`, a server that restarts rejoins by itself: in our test the others received its messages about 0.001 seconds after it opened. Starting the program took about 0.03 seconds more.

One server uses about one processor core for your JavaScript. To use a whole machine, run one per core, each on its own port, and let a proxy share the people out:

```nginx
upstream archilles {
  ip_hash; # keeps each visitor on one process
  server 127.0.0.1:3001;
  server 127.0.0.1:3002;
}
```

Every server hears every room message, so more servers help with more people, not with more messages to the whole group.

**Update without cutting everyone off:** start the new server, then stop the old one like this. It sends its people away over 10 seconds, and they join the new one:

```js
process.on('SIGTERM', () => server.shutdown());
```

`GET /healthz` answers 200 while the server is healthy. `server.stats()` returns `{ people, received, sent, servers }`.

People on the plain HTTP fallback must keep reaching the same server, and so must anyone who should catch up after a drop.

## Before you go live

- **Always set `allow`.** Without it, anyone who can reach the server can join.
- **Use `wss://`.** Put a proxy such as Caddy or Nginx in front. Limit connections per visitor there: Archilles only limits the total, with `maxPeople` (100,000).
- **Check every message.** Anyone who joined can send any message with any data.
- **Keep tokens out of addresses if you can**, because addresses end up in logs. `allow(url, { headers, ip })` can check a cookie or an `Authorization` header. If you use cookies, also set `websites: ['https://your-site.com']`, or any other website could join as your visitor. Behind a proxy, `ip` is the proxy's; use the header your proxy sets.

Limits you can change:

| Option | Default | What happens beyond it |
|---|---|---|
| `maxMessagesPerSecond` | 100 | That person is slowed down |
| `maxMessageBytes` | 64 KB | That person is disconnected |
| `maxWaiting` | 256 messages | Someone who reads too slowly is disconnected. A client that keeps up can get bigger bursts, and one on plain HTTP may fall 64 times as far behind |
| `maxWaitingBytes` | 16 MB | The same, counted in bytes |
| `maxPeople` | 100,000 | New people are turned away |
| `allowMs` | 10 seconds | `allow` and `check` took too long, so that person is disconnected |

When your code for a message fails, `ask` fails at once with a general error. The reason is only in the server's log.

Coming from version 0.2? See [UPGRADING.md](UPGRADING.md).

## Speed

Version 0.3.0 against 0.2.0, on an Apple M1 with Node 22. The test clients ran on the same machine:

| Test | 0.2.0 | 0.3.0 |
|---|---|---|
| 200 clients send 100-character messages and get them back, median of 3 | 429,000 msg/s | 910,000 msg/s |
| Linked server restarts: until the others receive its messages | about 9 s | about 0.001 s |

The same send-and-return test on linked servers, all on that one machine: 980,000 msg/s with one, 1,211,000 with two and 1,504,000 with three. Results vary by about 20% between runs.

Measure your own app before you rely on these numbers.

## Help improve it

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Made by

[Ibeneme](https://github.com/Ibeneme) at [Boring Thinkers](https://www.boringthinkers.com), a software engineering studio.

## License

MIT
