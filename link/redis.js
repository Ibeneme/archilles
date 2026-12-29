// Links servers through Redis. Takes two connected clients from the "redis" package,
// because a subscribed client cannot send other commands.
function linkWithRedis(client, subscriber, channel = 'archilles') {
  return {
    publish: (text) => client.publish(channel, text),
    subscribe: (fn) => subscriber.subscribe(channel, (text) => fn(text)),
    close: () => { subscriber.unsubscribe(channel).catch(() => {}); },
  };
}
module.exports = { linkWithRedis };
