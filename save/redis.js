// Works with a connected client from the "redis" package.
// A message's number is its position in the list, so the list must not be trimmed.
// shortcut: streams grow forever in Redis memory, move to Redis Streams when that hurts.
const APPEND = `
local seq = redis.call('HGET', KEYS[2], ARGV[1])
if seq then return tonumber(seq) end
seq = redis.call('RPUSH', KEYS[1], ARGV[2])
redis.call('HSET', KEYS[2], ARGV[1], seq)
return seq`;

function saveToRedis(client, prefix = 'archilles') {
  const key = (stream, part) => `${prefix}:{${stream}}:${part}`;
  return {
    append: async (stream, id, data) => Number(await client.eval(APPEND, {
      keys: [key(stream, 'log'), key(stream, 'ids')], arguments: [id, JSON.stringify(data)],
    })),
    read: async (stream, after, limit) => (await client.lRange(key(stream, 'log'), after, after + limit - 1))
      .map((text, i) => [after + i + 1, JSON.parse(text)]),
  };
}
module.exports = { saveToRedis };
