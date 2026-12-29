# Archilles protocol, version 0.3

For people who write their own client. To use Archilles you do not need this page.

Archilles speaks standard WebSocket (RFC 6455). Any WebSocket client can connect: there is no extra handshake and no required header. This is a complete browser client:

```js
const ws = new WebSocket('wss://example.com/?token=YOUR_TOKEN');
ws.onmessage = ({ data }) => console.log(JSON.parse(data));
ws.onopen = () => ws.send(JSON.stringify(['chat', 'hello']));
```

## Messages

Every text message is a JSON array. If the first item is a string, it is an event. If it is a number, it is one of the control messages below.

| Message | Direction | Meaning |
|---|---|---|
| `["name", data]` | both | An event |
| `["name", data, ackId]` | both | An event that wants a reply |
| `[0, id, token, resumed, limit]` | server | You are connected. `limit` is the allowed messages per second. `token` ends with `-` and the largest message you may send, in bytes |
| `[1, ackId, value]` | both | The reply to `ackId` |
| `[2, target, data]` | client | A direct message to a client that shares a room. Calls use it too |
| `[2, from, data]` | server | A direct message |
| `[3]` | client | Are you there? The server answers `[3]` |
| `[4]` | server | Refused. Do not reconnect with the same credentials |
| `[5, topic, after]` | client | Send saved messages after number `after`, then live ones |
| `[5, topic, prev, [[seq, data], ...], more]` | server | Saved messages. `prev` null means not allowed |
| `[6, topic, id, data]` | client | Save this message |
| `[6, id, seq]` | server | Saved as number `seq`. `seq` null means not allowed |
| `[7, topic]` | client | Stop sending this topic |
| `[8, ackId, reason]` | server | The handler for `ackId` failed |

Ignore numbers you do not know.

Control messages must start exactly as shown, without a space after `[`.

## Bytes

An event or reply whose data is bytes is a binary WebSocket message: a 4-byte big-endian length, that many bytes of JSON array with `null` in place of the data, then the data.

## Saved messages

Numbers in a topic start at 1. Keep the last number you handled:

- If `prev` is greater than your last number, you missed something. Send `[5, topic, last]`.
- Otherwise handle the rows with a greater number and ignore the rest.
- If `more` is true, send `[5, topic, last]` for the next page.
- After reconnecting, and about once a minute, send `[5, topic, last]`.

When saving, choose a random `id` and repeat the same message until `[6, id, ...]` arrives. A repeated id is never saved twice. Do not send a message larger than the size at the end of `token`: the server hangs up, and would again after every retry.

## Resuming after a dropped connection

This works when the server sets `rememberMs`. Count every message from the server, including the first `[0, ...]`. Reconnect with `_oxi=<token>.<count>` added to the query string. If the reply is `[0, id, token, true, limit]`, you keep your id and rooms, missed messages follow, and this one message is not counted. If `resumed` is false, it is a new session: start again from a count of 1.

## HTTP fallback

Use the same URL with `http` or `https`:

| Request | Meaning |
|---|---|
| `GET ?_oxi=poll` | Start a session. Returns a JSON array of messages, starting with `[0, ...]` |
| `GET ?_oxi=<token>.<count>` | Wait up to 20 seconds for messages after `count` |
| `POST ?_oxi=<token>` | Body: a JSON array of messages to send |
| `POST ?_oxi=<token>.close` | End the session |

Each message in an array is a string, or `{"b": "<base64>"}` for a binary message. Status 404 means the session is over. If a `GET` fails, repeat it with the same count and nothing is lost. A session ends after 30 seconds without a poll.
