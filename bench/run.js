// Compares broadcast cost with the same raw WebSocket clients for both servers.
// Each round waits until every client has every message, so no queue overflows.
const { fork } = require('node:child_process');

const CLIENTS = 200;
const TOTAL = 2000; // broadcasts per measurement
const RUNS = 3;

async function serve(kind) {
  let broadcast, port;
  const text = 'x'.repeat(100);
  if (kind === 'archilles') {
    const io = await require('../index.js').createServer({ port: 0, host: '127.0.0.1', maxMessagesPerSecond: 1e9 });
    io.on('connection', (s) => { s.join('r'); s.on('echo', (d) => s.emit('m', d)); });
    broadcast = () => io.to('r').emit('m', text);
    port = io.port;
  } else {
    const http = require('node:http').createServer();
    const io = new (require('socket.io').Server)(http, { transports: ['websocket'] });
    io.on('connection', (s) => { s.join('r'); s.on('echo', (d) => s.emit('m', d)); });
    broadcast = () => io.to('r').emit('m', text);
    await new Promise((r) => http.listen(0, '127.0.0.1', r));
    port = http.address().port;
  }
  let cpu;
  process.on('message', (m) => {
    if (m === 'memory') { global.gc(); return process.send(process.memoryUsage().rss); }
    if (m === 'start') cpu = process.cpuUsage();
    else if (m === 'stop') { const c = process.cpuUsage(cpu); process.send({ cpu: (c.user + c.system) / 1000 }); }
    else for (let i = 0; i < m; i++) broadcast();
  });
  process.send({ port });
}

let child; // the server being measured
// burst: broadcasts per round, or 'echo' for every client sending one message and getting it back
async function measure(kind, burst) {
  child = fork(__filename, [kind], { execArgv: ['--expose-gc'] });
  const reply = () => new Promise((resolve, reject) => {
    child.once('message', resolve);
    child.once('exit', () => reject(new Error(`${kind} server exited`)));
  });
  const { port } = await reply();
  const memory = () => { const r = reply(); child.send('memory'); return r; };
  const before = await memory();
  let got = 0, target = Infinity, done;
  const open = () => new Promise((resolve, reject) => {
    setTimeout(() => reject(new Error('client could not connect')), 10000).unref();
    const ws = new WebSocket(`ws://127.0.0.1:${port}${kind === 'archilles' ? '/' : '/socket.io/?EIO=4&transport=websocket'}`);
    ws.onclose = () => { reject(new Error('client dropped')); if (target !== Infinity) throw new Error('client dropped mid-run'); };
    ws.onmessage = ({ data }) => {
      if (data.startsWith('["m"') || data.startsWith('42')) { if (++got === target) done(); }
      else if (data.startsWith('[0,') || data.startsWith('40')) resolve(ws);
      else if (data.startsWith('0')) ws.send('40');
      else if (data === '2') ws.send('3');
    };
  });
  // Batches: macOS queues only 128 pending connections, and the rest would hang.
  const clients = [];
  while (clients.length < CLIENTS) clients.push(...await Promise.all(Array.from({ length: 50 }, open)));
  await new Promise((r) => setTimeout(r, 200));
  const perClient = (await memory() - before) / CLIENTS / 1024;
  const size = burst === 'echo' ? 1 : burst;
  const echo = kind === 'archilles' ? `["echo","${'x'.repeat(100)}"]` : `42["echo","${'x'.repeat(100)}"]`;
  const round = () => new Promise((r) => {
    got = 0; target = CLIENTS * size; done = r;
    if (burst === 'echo') clients.forEach((ws) => ws.send(echo)); else child.send(burst);
  });
  for (let i = 0; i < 20; i++) await round(); // warm up
  child.send('start');
  const t = performance.now();
  for (let i = 0; i < TOTAL / size; i++) await round();
  const ms = performance.now() - t;
  const cpu = reply();
  child.send('stop');
  const result = { rate: (TOTAL * CLIENTS) / (ms / 1000), cpu: (await cpu).cpu, perClient };
  target = Infinity;
  clients.forEach((ws) => { ws.onclose = null; ws.close(); });
  child.kill();
  return result;
}

async function main() {
  const median = (a) => a.sort((x, y) => x - y)[a.length >> 1];
  for (const burst of [50, 1, 'echo']) {
    const results = { archilles: [], 'socket.io': [] };
    for (let i = 0; i < RUNS; i++) for (const kind in results) results[kind].push(await measure(kind, burst));
    for (const kind in results) {
      console.log(`${burst === 'echo' ? 'echo    ' : `burst ${burst}`.padEnd(8)}  ${kind.padEnd(9)}  ${Math.round(median(results[kind].map((r) => r.rate))).toLocaleString('en')} msg/s  ${Math.round(median(results[kind].map((r) => r.cpu)))} ms server CPU  ${Math.round(median(results[kind].map((r) => r.perClient)))} KB per client`);
    }
  }
}

if (process.argv[2]) serve(process.argv[2]); else main().catch((e) => { console.error(e); child?.kill(); process.exit(1); });
