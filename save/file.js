const { DatabaseSync } = require('node:sqlite');

// Saves messages in one file. For servers on different machines use save/redis.js.
// Nothing is deleted automatically: call keepNewest() on a timer to limit the file size.
function saveToFile(file) {
  const db = new DatabaseSync(file);
  db.exec(`PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA busy_timeout = 5000;
    CREATE TABLE IF NOT EXISTS messages (stream TEXT, seq INTEGER, id TEXT, data TEXT,
      PRIMARY KEY (stream, seq), UNIQUE (stream, id));`);
  const insert = db.prepare(`INSERT OR IGNORE INTO messages
    SELECT ?1, COALESCE(MAX(seq), 0) + 1, ?2, ?3 FROM messages WHERE stream = ?1`);
  const find = db.prepare('SELECT seq FROM messages WHERE stream = ? AND id = ?');
  const read = db.prepare('SELECT seq, data FROM messages WHERE stream = ? AND seq > ? ORDER BY seq LIMIT ?');
  const trim = db.prepare(`DELETE FROM messages WHERE stream = ?1
    AND seq <= (SELECT MAX(seq) FROM messages WHERE stream = ?1) - ?2`);
  return {
    append(stream, id, data) {
      insert.run(stream, id, JSON.stringify(data));
      return find.get(stream, id).seq;
    },
    read: (stream, after, limit) => read.all(stream, after, limit).map((r) => [r.seq, JSON.parse(r.data)]),
    // Keeps the newest `keep` messages of a stream (at least one, so numbering continues).
    keepNewest: (stream, keep) => {
      if (!(keep >= 1)) throw new RangeError('keep must be at least 1');
      trim.run(stream, keep);
    },
    close: () => db.close(),
  };
}
module.exports = { saveToFile };
