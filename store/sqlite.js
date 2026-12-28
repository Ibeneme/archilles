const { DatabaseSync } = require('node:sqlite');

// Saves messages in one file. For servers on different machines use store/redis.js.
// shortcut: nothing is deleted automatically, delete old rows yourself when the file grows too large.
function sqliteStore(file) {
  const db = new DatabaseSync(file);
  db.exec(`PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000;
    CREATE TABLE IF NOT EXISTS messages (stream TEXT, seq INTEGER, id TEXT, data TEXT,
      PRIMARY KEY (stream, seq), UNIQUE (stream, id));`);
  const insert = db.prepare(`INSERT OR IGNORE INTO messages
    SELECT ?1, COALESCE(MAX(seq), 0) + 1, ?2, ?3 FROM messages WHERE stream = ?1`);
  const find = db.prepare('SELECT seq FROM messages WHERE stream = ? AND id = ?');
  const read = db.prepare('SELECT seq, data FROM messages WHERE stream = ? AND seq > ? ORDER BY seq LIMIT ?');
  return {
    append(stream, id, data) {
      insert.run(stream, id, JSON.stringify(data));
      return find.get(stream, id).seq;
    },
    read: (stream, after, limit) => read.all(stream, after, limit).map((r) => [r.seq, JSON.parse(r.data)]),
    close: () => db.close(),
  };
}
module.exports = { sqliteStore };
