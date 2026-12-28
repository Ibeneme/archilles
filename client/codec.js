// See PROTOCOL.md. Text messages are plain JSON arrays. A message carrying bytes is:
// 4-byte big-endian header length, the JSON array with null in place of the bytes, then the bytes.
const slot = (msg) => (typeof msg[0] === 'string' ? 1 : 2); // where an event or a reply holds its data

export function encode(msg) {
  const i = slot(msg);
  let data = msg[i];
  if (data instanceof ArrayBuffer) data = new Uint8Array(data);
  if (!ArrayBuffer.isView(data)) return JSON.stringify(msg);
  data = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  const head = new TextEncoder().encode(JSON.stringify(msg.map((v, k) => (k === i ? null : v))));
  const out = new Uint8Array(4 + head.length + data.length);
  new DataView(out.buffer).setUint32(0, head.length);
  out.set(head, 4);
  out.set(data, 4 + head.length);
  return out;
}

export function decode(raw) {
  if (typeof raw === 'string') return JSON.parse(raw);
  const bytes = raw instanceof ArrayBuffer ? new Uint8Array(raw) : raw;
  const end = 4 + new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0);
  const msg = JSON.parse(new TextDecoder().decode(bytes.subarray(4, end)));
  msg[slot(msg)] = bytes.slice(end);
  return msg;
}

export function event(name, data, ackId) {
  if (typeof name !== 'string') throw new TypeError('event name must be a string');
  return encode(ackId === undefined ? [name, data] : [name, data, ackId]);
}
