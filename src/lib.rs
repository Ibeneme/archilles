use dashmap::{DashMap, DashSet};
use data_encoding::BASE64;
use futures_util::StreamExt;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::{header, Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Notify};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

const PING_EVERY: Duration = Duration::from_secs(20);
const DEAD_AFTER: Duration = Duration::from_secs(45);
const POLL_WAIT: Duration = Duration::from_secs(20);
const POLL_GRACE: Duration = Duration::from_secs(30); // allowed gap between two polls
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_WITHIN: Duration = Duration::from_secs(5); // a disconnected client gets this long to read what is left
const WRITE_CHUNK: usize = 64 * 1024;
const MAX_EVENTS: usize = 16 * 1024; // messages waiting for JavaScript, a long one counts more. Beyond it, reading stops
const BATCH: usize = 1024; // events JavaScript gets at once. index.js has the same number
const POLL_BURST: usize = 64; // an HTTP client only asks once per round trip, so it may fall this many times further behind

struct Event {
    kind: u32, // OPEN, MESSAGE, SIGNAL or GONE
    id: String,
    data: String, // open: JSON [path, ip, headers]; message and signal: JSON text
    bin: Option<Vec<u8>>,
}

const OPEN: u32 = 0;
const MESSAGE: u32 = 1;
const SIGNAL: u32 = 2;
const GONE: u32 = 3;

impl Event {
    fn weight(&self) -> usize {
        1 + (self.data.len() + self.bin.as_ref().map_or(0, |b| b.len())) / 4096
    }
}

// What waits for JavaScript. It is handed over in groups: one call per message cost more than the message.
struct Events {
    list: Mutex<Vec<Event>>,
    weight: AtomicUsize,
    drained: Notify,
}

impl Events {
    fn take(&self) -> Vec<Event> {
        let batch = {
            let mut list = self.list.lock().unwrap();
            if list.len() > BATCH {
                let rest = list.split_off(BATCH);
                std::mem::replace(&mut *list, rest)
            } else {
                std::mem::take(&mut *list)
            }
        };
        let weight = batch.iter().map(Event::weight).sum();
        if self.weight.fetch_sub(weight, Ordering::Relaxed) >= MAX_EVENTS / 2 {
            self.drained.notify_waiters();
        }
        batch
    }
}

// Becomes a flat JavaScript array, four items per event, at the moment JavaScript is ready for it.
pub struct Batch(Arc<Events>);

impl ToNapiValue for Batch {
    unsafe fn to_napi_value(env: napi::sys::napi_env, batch: Self) -> Result<napi::sys::napi_value> {
        let events = batch.0.take();
        let owner = Env::from_raw(env);
        let mut array = owner.create_array(events.len() as u32 * 4)?;
        for (i, e) in events.into_iter().enumerate() {
            let at = i as u32 * 4;
            array.set(at, e.kind)?;
            array.set(at + 1, e.id)?;
            array.set(at + 2, e.data)?;
            if let Some(bin) = e.bin {
                array.set(at + 3, Buffer::from(bin))?;
            }
        }
        unsafe { ToNapiValue::to_napi_value(env, array) }
    }
}

#[napi(object)]
pub struct Options {
    pub host: String,
    pub port: u16,
    pub max_per_second: u32,
    pub max_message: u32,
    pub max_queue: u32,
    pub max_queue_bytes: u32,
    pub recover_ms: u32,
    pub max_clients: u32,
}

type Emit = ThreadsafeFunction<Batch, (), Batch, Status, false>;

const TEXT: u8 = 1;
const BINARY: u8 = 2;
const CLOSE: u8 = 8;
const PING: u8 = 9;
const PONG: u8 = 10;

// A WebSocket frame, packed once and shared by every client that gets it.
#[derive(Clone)]
struct Frame {
    op: u8,
    head: usize,
    wire: Bytes,
}

impl Frame {
    fn new(op: u8, payload: &[u8]) -> Self {
        let mut wire = Vec::with_capacity(payload.len() + 10);
        wire.push(0x80 | op);
        match payload.len() {
            n @ 0..=125 => wire.push(n as u8),
            n @ 126..=65535 => {
                wire.push(126);
                wire.extend((n as u16).to_be_bytes());
            }
            n => {
                wire.push(127);
                wire.extend((n as u64).to_be_bytes());
            }
        }
        let head = wire.len();
        wire.extend(payload);
        Frame { op, head, wire: wire.into() }
    }

    fn text(text: impl AsRef<str>) -> Self {
        Self::new(TEXT, text.as_ref().as_bytes())
    }

    fn payload(&self) -> &[u8] {
        &self.wire[self.head..]
    }
}

struct Conn {
    _stop: oneshot::Sender<()>, // dropping it stops the connection
    socket: Option<Arc<OwnedWriteHalf>>, // None when polling
    unsent: Vec<u8>, // bytes the socket has not taken yet
    closing: bool,
}

#[derive(PartialEq)]
enum Flushed {
    Idle,
    Blocked,
    Closed,
    Failed,
}

// Messages are numbered from 0 per session. `buf` holds numbers base.., `cursor` is the next unsent one.
struct Out {
    buf: VecDeque<Frame>,
    base: u64,
    cursor: u64,
    held: usize,    // bytes in `buf`
    waiting: usize, // bytes in `buf` from `cursor` on
    epoch: u64, // changes each time a connection takes over the session
    conn: Option<Conn>,
    greeted: bool,
    dead: bool,
}

struct Peer {
    id: String,
    token: String, // secret that lets the client resume this session, then the largest message it may send
    polling: bool,
    rooms: DashSet<String>,
    out: Mutex<Out>,
    wake: Notify,
    dirty: AtomicBool, // already waiting for the sender
    banned: AtomicBool, // the server disconnected it, so nothing it sends counts any more
    rate: Mutex<(Instant, u32)>,
    posting: tokio::sync::Mutex<()>, // one POST at a time
}

impl Peer {
    fn out(&self) -> MutexGuard<'_, Out> {
        self.out.lock().unwrap()
    }

    // Starts a connection on this session. `received` is how many messages the client already has.
    fn attach(&self, received: Option<u64>, socket: Option<Arc<OwnedWriteHalf>>, greeting: impl Fn() -> Frame) -> Option<(oneshot::Receiver<()>, u64)> {
        let mut o = self.out();
        if o.dead {
            return None;
        }
        if let Some(n) = received {
            if n < o.base || n > o.cursor {
                return None; // some missed messages are gone
            }
            while o.base < n {
                o.pop();
            }
            o.cursor = n;
            o.waiting = o.held;
        }
        let (tx, rx) = oneshot::channel();
        // The greeting goes in under the same lock, so nothing can be written before it.
        let unsent = if socket.is_some() && received.is_some() { greeting().wire.to_vec() } else { Vec::new() };
        o.conn = Some(Conn { _stop: tx, socket, unsent, closing: false });
        o.epoch += 1;
        Some((rx, o.epoch))
    }

    fn take(&self, keep: Keep) -> Vec<Frame> {
        let mut o = self.out();
        let from = (o.cursor - o.base) as usize;
        let new = o.buf.range(from..).cloned().collect();
        o.cursor = o.base + o.buf.len() as u64;
        o.waiting = 0;
        o.forget(keep);
        new
    }

    // Ping, pong and the greeting of a resumed session are not numbered.
    fn control(&self, frame: Frame) {
        if let Some(conn) = &mut self.out().conn {
            // A client that pings without reading the answers must not fill the memory.
            if conn.unsent.len() < 2 * WRITE_CHUNK {
                conn.unsent.extend_from_slice(&frame.wire);
            }
        }
    }

    // Writes as much as the socket takes right now, joining small messages into one system call.
    fn flush(&self, keep: Keep) -> Flushed {
        let mut guard = self.out();
        let o = &mut *guard;
        loop {
            let Some(Conn { socket: Some(socket), unsent, closing, .. }) = &mut o.conn else { return Flushed::Idle };
            let mut single = None;
            if unsent.is_empty() {
                if *closing {
                    return Flushed::Closed;
                }
                let from = (o.cursor - o.base) as usize;
                let waiting = o.buf.len() - from;
                if waiting == 0 {
                    return Flushed::Idle;
                }
                if waiting == 1 {
                    single = Some(o.buf[from].clone()); // no copy for the common case
                    o.cursor += 1;
                    o.waiting = 0;
                } else {
                    for frame in o.buf.range(from..) {
                        unsent.extend_from_slice(&frame.wire);
                        o.cursor += 1;
                        o.waiting -= frame.wire.len();
                        if unsent.len() >= WRITE_CHUNK {
                            break;
                        }
                    }
                }
                *closing = o.buf[(o.cursor - o.base) as usize - 1].op == CLOSE;
            }
            let bytes = single.as_ref().map_or(&unsent[..], |f| &f.wire[..]);
            let result = socket.try_write(bytes);
            let written = match &result {
                Ok(n) => *n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => 0,
                Err(_) => return Flushed::Failed,
            };
            let done = written == bytes.len();
            match single {
                Some(frame) if !done => unsent.extend_from_slice(&frame.wire[written..]),
                Some(_) => {}
                None if done && unsent.capacity() > 4096 => *unsent = Vec::new(), // idle clients hold no buffer
                None => drop(unsent.drain(..written)),
            }
            o.forget(keep);
            if !done {
                return Flushed::Blocked;
            }
        }
    }
}

impl Out {
    fn push(&mut self, frame: Frame) {
        self.held += frame.wire.len();
        self.waiting += frame.wire.len();
        self.buf.push_back(frame);
    }

    fn pop(&mut self) {
        if let Some(frame) = self.buf.pop_front() {
            self.held -= frame.wire.len();
            self.base += 1;
        }
    }

    // Drops sent messages beyond the newest `keep`.
    fn forget(&mut self, keep: Keep) {
        while self.base < self.cursor && (self.buf.len() > keep.messages || self.held > keep.bytes) {
            self.pop();
        }
    }

    // One message may always wait, however large.
    fn is_full(&self, frame: &Frame, opt: &Options, polling: bool) -> bool {
        let count = self.base + self.buf.len() as u64 - self.cursor;
        count >= max_count(opt, polling) as u64 || (count > 0 && self.waiting + frame.wire.len() > opt.max_queue_bytes as usize)
    }
}

fn max_count(opt: &Options, polling: bool) -> usize {
    opt.max_queue as usize * if polling { POLL_BURST } else { 1 }
}

// How many sent messages to hold in case the client asks for them again.
#[derive(Clone, Copy)]
struct Keep {
    messages: usize,
    bytes: usize,
}

struct Hub {
    opt: Options,
    peers: DashMap<String, Arc<Peer>>,
    tokens: DashMap<String, Arc<Peer>>,
    rooms: DashMap<String, DashMap<String, Arc<Peer>>>,
    dirty: Mutex<Vec<Arc<Peer>>>,
    sender: Notify,
    emit: RwLock<Option<Emit>>, // None once the server is closed
    events: Arc<Events>,
    draining: AtomicBool, // shutting down: nobody new
    received: AtomicU64,
    sent: AtomicU64,
}

impl Hub {
    fn notify(&self, kind: u32, id: &str, data: String, bin: Option<Vec<u8>>) {
        if let Some(emit) = &*self.emit.read().unwrap() {
            let event = Event { kind, id: id.into(), data, bin };
            self.events.weight.fetch_add(event.weight(), Ordering::Relaxed);
            let first = {
                let mut list = self.events.list.lock().unwrap();
                list.push(event);
                list.len() == 1
            };
            // Otherwise a call is already on its way, or JavaScript is taking the rest of a large batch.
            if first {
                emit.call(Batch(self.events.clone()), ThreadsafeFunctionCallMode::NonBlocking);
            }
        }
    }

    fn peer(&self, id: &str) -> Option<Arc<Peer>> {
        self.peers.get(id).map(|p| p.clone())
    }

    fn recover(&self) -> Duration {
        Duration::from_millis(self.opt.recover_ms.into())
    }

    fn keep(&self, peer: &Peer) -> Keep {
        let messages = if peer.polling || self.opt.recover_ms > 0 { max_count(&self.opt, peer.polling) } else { 0 };
        Keep { messages, bytes: self.opt.max_queue_bytes as usize }
    }

    fn is_crowded(&self) -> bool {
        self.draining.load(Ordering::Relaxed) || self.peers.len() >= self.opt.max_clients as usize
    }

    fn open(&self, request: String, polling: bool) -> Arc<Peer> {
        let out = Out { buf: VecDeque::new(), base: 0, cursor: 0, held: 0, waiting: 0, epoch: 0, conn: None, greeted: false, dead: false };
        let peer = Arc::new(Peer {
            id: format!("{:016x}", rand::random::<u64>()),
            token: format!("{:032x}-{}", rand::random::<u128>(), self.opt.max_message),
            polling,
            rooms: DashSet::new(),
            out: Mutex::new(out),
            wake: Notify::new(),
            dirty: AtomicBool::new(false),
            banned: AtomicBool::new(false),
            rate: Mutex::new((Instant::now(), 0)),
            posting: tokio::sync::Mutex::new(()),
        });
        self.peers.insert(peer.id.clone(), peer.clone());
        self.tokens.insert(peer.token.clone(), peer.clone());
        self.notify(OPEN, &peer.id, request, None);
        peer
    }

    fn destroy(&self, peer: &Peer) {
        {
            let mut o = peer.out();
            o.dead = true;
            o.conn = None;
        }
        self.tokens.remove(&peer.token);
        let rooms: Vec<String> = peer.rooms.iter().map(|r| r.key().clone()).collect();
        for room in rooms {
            self.leave(peer, &room);
        }
        if self.peers.remove(&peer.id).is_some() {
            self.notify(GONE, &peer.id, String::new(), None);
        }
    }

    // The connection dropped. Keeps the session for `grace` in case the client returns.
    fn detach(self: &Arc<Self>, peer: &Arc<Peer>, epoch: u64, grace: Duration) {
        {
            let mut o = peer.out();
            if o.epoch != epoch || o.dead {
                return; // a newer connection owns the session
            }
            o.conn = None;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let (hub, peer) = (self.clone(), peer.clone());
        runtime.spawn(async move {
            tokio::time::sleep(grace).await;
            let expired = peer.out().epoch == epoch;
            if expired {
                hub.destroy(&peer);
            }
        });
    }

    // Never blocks. A client that cannot keep up is disconnected. Call `sender.notify_one()` afterwards.
    fn queue(&self, peer: &Arc<Peer>, frame: Frame) {
        let mut o = peer.out();
        if !peer.polling && o.is_full(&frame, &self.opt, false) {
            // Perhaps only a burst: write what the socket takes before giving up on the client.
            drop(o);
            peer.flush(self.keep(peer));
            peer.wake.notify_one();
            o = peer.out();
        }
        let full = {
            if o.dead {
                return;
            }
            // Nobody will ever read a close message on a dropped WebSocket session.
            let unread_close = frame.op == CLOSE && o.conn.is_none() && !peer.polling;
            let full = o.is_full(&frame, &self.opt, peer.polling) || unread_close;
            if !full {
                self.sent.fetch_add(1, Ordering::Relaxed);
                o.push(frame);
            }
            full
        };
        drop(o);
        if full {
            self.destroy(peer);
        } else if peer.polling {
            peer.wake.notify_one();
        } else if !peer.dirty.swap(true, Ordering::AcqRel) {
            self.dirty.lock().unwrap().push(peer.clone());
        }
    }

    fn push(&self, peer: &Arc<Peer>, frame: Frame) {
        self.queue(peer, frame);
        self.sender.notify_one();
    }

    fn send(&self, id: &str, frame: Frame) {
        if let Some(p) = self.peer(id) {
            self.queue(&p, frame);
        }
    }

    // One task writes to all clients: waking a task per client cost more than the writing itself.
    // Sharing large broadcasts between threads was slower: the system's send call does not get cheaper.
    async fn run_sender(&self) {
        loop {
            self.sender.notified().await;
            loop {
                let peers = std::mem::take(&mut *self.dirty.lock().unwrap());
                if peers.is_empty() {
                    break;
                }
                for (i, peer) in peers.iter().enumerate() {
                    peer.dirty.store(false, Ordering::Release);
                    if peer.flush(self.keep(peer)) != Flushed::Idle {
                        peer.wake.notify_one(); // its own task waits for the socket or ends the session
                    }
                    if i % 64 == 63 {
                        tokio::task::yield_now().await;
                    }
                }
            }
        }
    }

    fn leave(&self, peer: &Peer, room: &str) {
        peer.rooms.remove(room);
        if let Some(members) = self.rooms.get(room) {
            members.remove(&peer.id);
        }
        self.rooms.remove_if(room, |_, m| m.is_empty());
    }

    // Waits while the client is over its rate limit or JavaScript is behind. Not reading makes the client wait too.
    async fn throttle(&self, peer: &Peer) {
        loop {
            let wait = {
                let mut rate = peer.rate.lock().unwrap();
                let age = rate.0.elapsed();
                if age >= Duration::from_secs(1) {
                    *rate = (Instant::now(), 0);
                }
                if rate.1 < self.opt.max_per_second.max(1) {
                    rate.1 += 1;
                    break;
                }
                Duration::from_secs(1) - age
            };
            tokio::time::sleep(wait).await;
        }
        while self.events.weight.load(Ordering::Relaxed) >= MAX_EVENTS {
            let _ = timeout(Duration::from_secs(1), self.events.drained.notified()).await;
        }
    }

    // False means the client broke a limit and must go.
    fn incoming(&self, peer: &Arc<Peer>, msg: Message) -> bool {
        if peer.banned.load(Ordering::Relaxed) {
            return true; // the close message is on its way
        }
        self.received.fetch_add(1, Ordering::Relaxed);
        if msg.len() > self.opt.max_message as usize {
            return false;
        }
        match msg {
            Message::Text(t) if t.starts_with("[3]") => self.push(peer, Frame::text("[3]")),
            Message::Text(t) if t.starts_with("[2,") => self.signal(peer, &t),
            Message::Text(t) => self.notify(MESSAGE, &peer.id, t.to_string(), None),
            Message::Binary(b) => self.notify(MESSAGE, &peer.id, String::new(), Some(b.to_vec())),
            Message::Ping(data) => {
                peer.control(Frame::new(PONG, &data));
                peer.wake.notify_one();
            }
            _ => {}
        }
        true
    }

    // WebRTC signaling [2, target, payload]. JavaScript only sees it when the target is on another server.
    fn signal(&self, from: &Peer, text: &str) {
        let Ok(Value::Array(a)) = serde_json::from_str::<Value>(text) else { return };
        let [_, Value::String(to), payload] = a.as_slice() else { return };
        // Only rooms the application chose. Everyone shares the internal ones, which have no leading slash.
        let rooms: Vec<String> = from.rooms.iter().filter(|r| r.starts_with('/')).map(|r| r.key().clone()).collect();
        if self.peers.contains_key(to) {
            self.relay(&from.id, to, &rooms, payload);
        } else if !rooms.is_empty() {
            self.notify(SIGNAL, &from.id, json!([from.id, to, rooms, payload]).to_string(), None);
        }
    }

    // Delivers only if the target shares a room with the sender.
    fn relay(&self, from: &str, to: &str, rooms: &[String], payload: &Value) {
        if let Some(p) = self.peer(to) {
            if rooms.iter().any(|r| p.rooms.contains(r)) {
                self.push(&p, Frame::text(json!([2, from, payload]).to_string()));
            }
        }
    }

    fn hello(&self, peer: &Peer, resumed: bool) -> Frame {
        Frame::text(json!([0, peer.id, peer.token, resumed, self.opt.max_per_second]).to_string())
    }
}

// The reading side of a socket for tungstenite. All writing goes through Peer::flush.
struct ReadSide(OwnedReadHalf);

impl AsyncRead for ReadSide {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context, buf: &mut ReadBuf) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for ReadSide {
    fn poll_write(self: Pin<&mut Self>, _: &mut Context, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Poll::Ready(Ok(buf.len())) // tungstenite's own pongs; Hub::incoming sends the real ones
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

async fn run_ws(
    hub: Arc<Hub>,
    mut source: WebSocketStream<ReadSide>,
    socket: Arc<OwnedWriteHalf>,
    request: String,
    resume: Option<(String, u64)>,
) {
    let resumed = resume.and_then(|(token, n)| {
        let peer = hub.tokens.get(&token).map(|p| p.clone()).filter(|p| !p.polling)?;
        let attached = peer.attach(Some(n), Some(socket.clone()), || hub.hello(&peer, true));
        if attached.is_none() {
            hub.destroy(&peer);
        }
        attached.map(|a| (peer, a))
    });
    let (peer, (mut kicked, epoch)) = match resumed {
        Some(r) => r,
        None => {
            let peer = hub.open(request, false);
            let Some(a) = peer.attach(None, Some(socket.clone()), || hub.hello(&peer, false)) else { return };
            (peer, a)
        }
    };

    // Both return true when the session should end, false when only the connection was lost.
    let writer = async {
        let mut ping = tokio::time::interval(PING_EVERY);
        ping.tick().await; // the first tick is immediate
        loop {
            match peer.flush(hub.keep(&peer)) {
                Flushed::Closed => return true,
                Flushed::Failed => return false,
                Flushed::Blocked => {
                    if socket.writable().await.is_err() {
                        return false;
                    }
                }
                Flushed::Idle => tokio::select! {
                    _ = peer.wake.notified() => {}
                    _ = ping.tick() => peer.control(Frame::new(PING, &[])),
                },
            }
        }
    };
    let reader = async {
        loop {
            match timeout(DEAD_AFTER, source.next()).await {
                Ok(Some(Ok(Message::Close(_)))) => return true,
                Ok(Some(Ok(msg))) => {
                    hub.throttle(&peer).await;
                    if !hub.incoming(&peer, msg) {
                        return true;
                    }
                }
                _ => return false,
            }
        }
    };
    let ended = tokio::select! { e = writer => e, e = reader => e, _ = &mut kicked => return };
    let greeted = peer.out().greeted;
    if ended || !greeted || hub.recover().is_zero() {
        let current = peer.out().epoch == epoch;
        if current {
            hub.destroy(&peer);
        }
    } else {
        hub.detach(&peer, epoch, hub.recover());
    }
}

// Detaches even when the client aborts the request and this future is dropped.
struct Polling {
    hub: Arc<Hub>,
    peer: Arc<Peer>,
    epoch: u64,
}

impl Drop for Polling {
    fn drop(&mut self) {
        self.hub.detach(&self.peer, self.epoch, POLL_GRACE.max(self.hub.recover()));
    }
}

async fn poll(hub: Arc<Hub>, peer: Arc<Peer>, received: u64) -> Option<Value> {
    let (mut kicked, epoch) = peer.attach(Some(received), None, || hub.hello(&peer, true))?;
    let _guard = Polling { hub: hub.clone(), peer: peer.clone(), epoch };
    let deadline = tokio::time::Instant::now() + POLL_WAIT;
    let batch = loop {
        let batch = peer.take(hub.keep(&peer));
        if !batch.is_empty() {
            break batch;
        }
        tokio::select! {
            _ = peer.wake.notified() => {}
            _ = tokio::time::sleep_until(deadline) => break batch,
            _ = &mut kicked => return None,
        }
    };
    if batch.iter().any(|f| f.op == CLOSE) {
        hub.destroy(&peer);
    }
    let frames = batch.iter().filter(|f| f.op != CLOSE).map(|f| match f.op {
        BINARY => json!({ "b": BASE64.encode(f.payload()) }),
        _ => json!(String::from_utf8_lossy(f.payload())),
    });
    Some(frames.collect())
}

async fn receive_post(hub: &Hub, peer: &Arc<Peer>, body: Incoming) -> Option<()> {
    let _turn = peer.posting.lock().await; // before the body, so waiting requests hold no memory
    // Room for one message of the largest size after JSON escaping or base64, plus a small batch before it.
    let body = Limited::new(body, hub.opt.max_message as usize * 4 + 256 * 1024);
    let bytes = timeout(HTTP_TIMEOUT, body.collect()).await.ok()?.ok()?.to_bytes();
    let frames: Vec<Value> = serde_json::from_slice(&bytes).ok()?;
    for frame in frames {
        let msg = match &frame {
            Value::String(s) => Message::text(s.as_str()),
            other => Message::binary(BASE64.decode(other.get("b")?.as_str()?.as_bytes()).ok()?),
        };
        hub.throttle(peer).await;
        if !hub.incoming(peer, msg) {
            hub.destroy(peer);
            return None;
        }
    }
    Some(())
}

fn reply(status: StatusCode, body: String) -> Response<Full<Bytes>> {
    // Any origin may poll, as with WebSocket. Access is decided by tokens, never by cookies.
    Response::builder()
        .status(status)
        .header(header::ACCESS_CONTROL_ALLOW_ORIGIN, "*")
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(body.into()))
        .unwrap()
}

// What JavaScript needs to decide who this is: [path, ip, headers].
fn describe(req: &Request<Incoming>, path: &str, ip: &str) -> String {
    let mut headers = serde_json::Map::new();
    for name in req.headers().keys() {
        let values: Vec<_> = req.headers().get_all(name).iter().map(|v| String::from_utf8_lossy(v.as_bytes())).collect();
        headers.insert(name.as_str().into(), values.join(if name == header::COOKIE { "; " } else { ", " }).into());
    }
    json!([path, ip, headers]).to_string()
}

async fn http(hub: Arc<Hub>, mut req: Request<Incoming>, ip: String) -> Response<Full<Bytes>> {
    if hub.emit.read().unwrap().is_none() {
        return reply(StatusCode::SERVICE_UNAVAILABLE, "[]".into()); // closed, but this connection was still open
    }
    let path = req.uri().path_and_query().map_or("/", |p| p.as_str()).to_string();
    // _oxi is "poll" to start polling, or "<token>.<messages received>" to continue a session.
    let control = req.uri().query().unwrap_or("").split('&').find_map(|p| p.strip_prefix("_oxi=")).unwrap_or("").to_string();
    let (token, rest) = control.split_once('.').unwrap_or((&control, ""));
    let received = rest.parse::<u64>().ok();

    let header = |name| req.headers().get(name).and_then(|v| v.to_str().ok()).unwrap_or("");
    if header(header::UPGRADE).eq_ignore_ascii_case("websocket") {
        let key = header(header::SEC_WEBSOCKET_KEY).to_string();
        if key.is_empty() || header(header::SEC_WEBSOCKET_VERSION) != "13" {
            return reply(StatusCode::BAD_REQUEST, String::new());
        }
        let resume = received.map(|n| (token.to_string(), n));
        let returning = resume.as_ref().is_some_and(|(token, _)| hub.tokens.contains_key(token));
        if !returning && hub.is_crowded() {
            return reply(StatusCode::SERVICE_UNAVAILABLE, String::new());
        }
        let request = describe(&req, &path, &ip);
        let upgrade = hyper::upgrade::on(&mut req);
        tokio::spawn(async move {
            let Ok(Ok(upgraded)) = timeout(HTTP_TIMEOUT, upgrade).await else { return };
            let Ok(parts) = upgraded.downcast::<TokioIo<TcpStream>>() else { return };
            let max = Some(hub.opt.max_message as usize);
            let config = WebSocketConfig::default()
                // The whole buffer is zeroed on every wake-up; the 128 KB default dominated CPU use.
                .read_buffer_size(4096)
                .max_message_size(max)
                .max_frame_size(max);
            let (read, write) = parts.io.into_inner().into_split();
            let read = ReadSide(read);
            let ws = WebSocketStream::from_partially_read(read, parts.read_buf.to_vec(), Role::Server, Some(config)).await;
            run_ws(hub, ws, Arc::new(write), request, resume).await;
        });
        return Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::UPGRADE, "websocket")
            .header(header::CONNECTION, "Upgrade")
            .header(header::SEC_WEBSOCKET_ACCEPT, derive_accept_key(key.as_bytes()))
            .body(Full::default())
            .unwrap();
    }

    if req.method() == Method::GET && path == "/healthz" {
        return match hub.draining.load(Ordering::Relaxed) {
            false => reply(StatusCode::OK, "\"ok\"".into()),
            true => reply(StatusCode::SERVICE_UNAVAILABLE, "\"shutting down\"".into()),
        };
    }

    let gone = || reply(StatusCode::NOT_FOUND, "[]".into());
    if req.method() == Method::GET && control == "poll" {
        if hub.is_crowded() {
            return reply(StatusCode::SERVICE_UNAVAILABLE, "[]".into());
        }
        let peer = hub.open(describe(&req, &path, &ip), true);
        return poll(hub, peer, 0).await.map_or_else(gone, |v| reply(StatusCode::OK, v.to_string()));
    }
    let Some(peer) = hub.tokens.get(token).map(|p| p.clone()).filter(|p| p.polling) else { return gone() };
    let ok = match (req.method(), received) {
        (&Method::GET, Some(n)) => poll(hub, peer, n).await.map(|v| v.to_string()),
        (&Method::POST, _) if rest == "close" => {
            hub.destroy(&peer);
            Some("[]".into())
        }
        (&Method::POST, _) => receive_post(&hub, &peer, req.into_body()).await.map(|_| "[]".into()),
        _ => None,
    };
    ok.map_or_else(gone, |v| reply(StatusCode::OK, v))
}

#[napi(object)]
pub struct Counts {
    pub clients: u32,
    pub received: f64,
    pub sent: f64,
}

#[napi]
pub struct Server {
    hub: Arc<Hub>,
    port: u16,
    tasks: [tokio::task::JoinHandle<()>; 2],
}

#[napi_derive::module_init]
fn init() {
    // Two threads: more only fight over wake-ups on small broadcasts. The variable overrides this.
    if std::env::var_os("TOKIO_WORKER_THREADS").is_none() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build();
        create_custom_tokio_runtime(runtime.expect("could not start the Rust runtime"));
    }
}

#[napi]
pub async fn listen(opt: Options, on_event: Emit) -> Result<Server> {
    let failed = |e: std::io::Error| Error::from_reason(e.to_string());
    let listener = TcpListener::bind((opt.host.as_str(), opt.port)).await.map_err(failed)?;
    let port = listener.local_addr().map_err(failed)?.port();
    let hub = Arc::new(Hub {
        opt,
        peers: DashMap::new(),
        tokens: DashMap::new(),
        rooms: DashMap::new(),
        dirty: Mutex::new(Vec::new()),
        sender: Notify::new(),
        emit: RwLock::new(Some(on_event)),
        events: Arc::new(Events { list: Mutex::new(Vec::new()), weight: AtomicUsize::new(0), drained: Notify::new() }),
        draining: AtomicBool::new(false),
        received: AtomicU64::new(0),
        sent: AtomicU64::new(0),
    });
    let shared = hub.clone();
    let sending = hub.clone();
    let sender = tokio::spawn(async move { sending.run_sender().await });
    let accept = tokio::spawn(async move {
        loop {
            let Ok((stream, address)) = listener.accept().await else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let _ = stream.set_nodelay(true);
            let hub = shared.clone();
            let service = hyper::service::service_fn(move |req| {
                let hub = hub.clone();
                async move { Ok::<_, Infallible>(http(hub, req, address.ip().to_string()).await) }
            });
            let connection = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HTTP_TIMEOUT)
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades();
            tokio::spawn(async move {
                let _ = connection.await;
            });
        }
    });
    Ok(Server { hub, port, tasks: [accept, sender] })
}

fn frame(data: Either<String, Buffer>) -> Frame {
    match data {
        Either::A(text) => Frame::text(text),
        Either::B(bin) => Frame::new(BINARY, &bin),
    }
}

#[napi]
impl Server {
    #[napi(getter)]
    pub fn port(&self) -> u16 {
        self.port
    }

    #[napi]
    pub fn hello(&self, id: String) {
        if let Some(p) = self.hub.peer(&id) {
            p.out().greeted = true;
            self.hub.queue(&p, self.hub.hello(&p, false));
        }
    }

    #[napi]
    pub fn send(&self, id: String, data: Either<String, Buffer>) {
        self.hub.send(&id, frame(data));
    }

    // Many text messages in one call, which costs far less than a call each: "id message\nid message".
    // JSON text never holds a raw newline.
    #[napi]
    pub fn send_all(&self, lines: String) {
        for (id, text) in lines.split('\n').filter_map(|l| l.split_once(' ')) {
            self.hub.send(id, Frame::text(text));
        }
    }

    #[napi]
    pub fn join(&self, id: String, room: String) {
        if let Some(p) = self.hub.peer(&id) {
            p.rooms.insert(room.clone());
            self.hub.rooms.entry(room.clone()).or_default().insert(id, p.clone());
            // The client may have left between the two lines above.
            let dead = p.out().dead;
            if dead {
                self.hub.leave(&p, &room);
            }
        }
    }

    #[napi]
    pub fn leave(&self, id: String, room: String) {
        if let Some(p) = self.hub.peer(&id) {
            self.hub.leave(&p, &room);
        }
    }

    // One call from JavaScript; Rust does the fan-out. The bytes are shared, not copied.
    #[napi]
    pub fn publish(&self, room: String, data: Either<String, Buffer>, except: Option<String>) {
        // Collected first: dropping a slow client changes the room.
        let peers: Vec<Arc<Peer>> = match self.hub.rooms.get(&room) {
            Some(m) => m.iter().map(|p| p.clone()).collect(),
            None => return,
        };
        let frame = frame(data);
        for peer in peers {
            if Some(&peer.id) != except.as_ref() {
                self.hub.queue(&peer, frame.clone());
            }
        }
    }

    #[napi]
    pub fn members(&self, room: String) -> Vec<String> {
        self.hub.rooms.get(&room).map_or_else(Vec::new, |m| m.iter().map(|p| p.key().clone()).collect())
    }

    #[napi]
    pub fn count(&self, room: String) -> u32 {
        self.hub.rooms.get(&room).map_or(0, |m| m.len() as u32)
    }

    #[napi]
    pub fn counts(&self) -> Counts {
        let read = |n: &AtomicU64| n.load(Ordering::Relaxed) as f64;
        Counts { clients: self.hub.peers.len() as u32, received: read(&self.hub.received), sent: read(&self.hub.sent) }
    }

    // Takes no new clients. The ones here stay connected.
    #[napi]
    pub fn drain(&self) {
        self.hub.draining.store(true, Ordering::Relaxed);
        self.tasks[0].abort();
    }

    // The next events, when a batch was full.
    #[napi(ts_return_type = "unknown[]")]
    pub fn take(&self) -> Batch {
        Batch(self.hub.events.clone())
    }

    // Starts writing what hello, send, publish and disconnect have queued.
    #[napi]
    pub fn flush(&self) {
        self.hub.sender.notify_one();
    }

    // A signal that arrived from another server.
    #[napi]
    pub fn signal(&self, from: String, to: String, rooms: Vec<String>, payload: String) {
        if let Ok(payload) = serde_json::from_str(&payload) {
            self.hub.relay(&from, &to, &rooms, &payload);
        }
    }

    #[napi]
    pub fn disconnect(&self, id: String) {
        let Some(p) = self.hub.peer(&id) else { return };
        p.banned.store(true, Ordering::Relaxed);
        self.hub.queue(&p, Frame::new(CLOSE, &[]));
        // The close message waits behind the rest, so a client that does not read would never get it.
        let hub = self.hub.clone();
        napi::bindgen_prelude::spawn(async move {
            tokio::time::sleep(CLOSE_WITHIN).await;
            hub.destroy(&p);
        });
    }

    #[napi]
    pub fn close(&self) {
        let peers: Vec<Arc<Peer>> = self.hub.peers.iter().map(|p| p.clone()).collect();
        for p in peers {
            self.hub.destroy(&p);
        }
        self.tasks.iter().for_each(|t| t.abort());
        // Lets Node exit; queued events are still delivered.
        self.hub.emit.write().unwrap().take();
    }
}
