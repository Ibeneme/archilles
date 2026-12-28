use dashmap::{DashMap, DashSet};
use data_encoding::BASE64;
use futures_util::{SinkExt, StreamExt};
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
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Notify};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};
use tokio_tungstenite::WebSocketStream;

const PING_EVERY: Duration = Duration::from_secs(20);
const DEAD_AFTER: Duration = Duration::from_secs(45);
const POLL_WAIT: Duration = Duration::from_secs(20);
const POLL_GRACE: Duration = Duration::from_secs(30); // allowed gap between two polls
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

#[napi(object)]
pub struct Event {
    pub kind: String, // "open" | "message" | "signal" | "close"
    pub id: String,
    pub data: String, // open: request path; message and signal: JSON text
    pub bin: Option<Buffer>,
}

#[napi(object)]
pub struct Options {
    pub host: String,
    pub port: u16,
    pub max_per_second: u32,
    pub max_message: u32,
    pub max_queue: u32,
    pub recover_ms: u32,
}

type Emit = ThreadsafeFunction<Event, (), Event, Status, false>;

// Messages are numbered from 0 per session. `buf` holds numbers base.., `cursor` is the next unsent one.
struct Out {
    buf: VecDeque<Message>,
    base: u64,
    cursor: u64,
    epoch: u64,                       // changes each time a connection takes over the session
    conn: Option<oneshot::Sender<()>>, // dropping it stops the current connection
    greeted: bool,
    dead: bool,
}

struct Peer {
    id: String,
    token: String, // secret that lets the client resume this session
    polling: bool,
    rooms: DashSet<String>,
    out: Mutex<Out>,
    wake: Notify,
    rate: Mutex<(Instant, u32)>,
}

impl Peer {
    fn out(&self) -> MutexGuard<'_, Out> {
        self.out.lock().unwrap()
    }

    // Starts a connection on this session. `received` is how many messages the client already has.
    fn attach(&self, received: Option<u64>) -> Option<(oneshot::Receiver<()>, u64)> {
        let mut o = self.out();
        if o.dead {
            return None;
        }
        if let Some(n) = received {
            if n < o.base || n > o.cursor {
                return None; // some missed messages are gone
            }
            while o.base < n {
                o.buf.pop_front();
                o.base += 1;
            }
            o.cursor = n;
        }
        let (tx, rx) = oneshot::channel();
        o.conn = Some(tx);
        o.epoch += 1;
        Some((rx, o.epoch))
    }

    fn take(&self, keep: Option<usize>) -> Vec<Message> {
        let mut o = self.out();
        let from = (o.cursor - o.base) as usize;
        o.cursor = o.base + o.buf.len() as u64;
        match keep {
            None => {
                o.base = o.cursor;
                o.buf.drain(..).collect()
            }
            Some(max) => {
                let new = o.buf.range(from..).cloned().collect();
                while o.buf.len() > max {
                    o.buf.pop_front();
                    o.base += 1;
                }
                new
            }
        }
    }
}

struct Hub {
    opt: Options,
    peers: DashMap<String, Arc<Peer>>,
    tokens: DashMap<String, Arc<Peer>>,
    rooms: DashMap<String, DashSet<String>>,
    emit: RwLock<Option<Emit>>, // None once the server is closed
}

impl Hub {
    fn notify(&self, kind: &str, id: &str, data: String, bin: Option<Buffer>) {
        if let Some(emit) = &*self.emit.read().unwrap() {
            let event = Event { kind: kind.into(), id: id.into(), data, bin };
            emit.call(event, ThreadsafeFunctionCallMode::NonBlocking);
        }
    }

    fn peer(&self, id: &str) -> Option<Arc<Peer>> {
        self.peers.get(id).map(|p| p.clone())
    }

    fn recover(&self) -> Duration {
        Duration::from_millis(self.opt.recover_ms.into())
    }

    fn keep(&self, peer: &Peer) -> Option<usize> {
        (peer.polling || self.opt.recover_ms > 0).then_some(self.opt.max_queue as usize)
    }

    fn open(&self, path: &str, polling: bool) -> Arc<Peer> {
        let out = Out { buf: VecDeque::new(), base: 0, cursor: 0, epoch: 0, conn: None, greeted: false, dead: false };
        let peer = Arc::new(Peer {
            id: format!("{:016x}", rand::random::<u64>()),
            token: format!("{:032x}", rand::random::<u128>()),
            polling,
            rooms: DashSet::new(),
            out: Mutex::new(out),
            wake: Notify::new(),
            rate: Mutex::new((Instant::now(), 0)),
        });
        self.peers.insert(peer.id.clone(), peer.clone());
        self.tokens.insert(peer.token.clone(), peer.clone());
        self.notify("open", &peer.id, path.into(), None);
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
            self.notify("close", &peer.id, String::new(), None);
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

    // Never blocks. A client that cannot keep up is disconnected.
    fn push(&self, peer: &Peer, msg: Message) {
        let full = {
            let mut o = peer.out();
            if o.dead {
                return;
            }
            let waiting = o.base + o.buf.len() as u64 - o.cursor;
            // Nobody will ever read a close message on a dropped WebSocket session.
            let unread_close = msg.is_close() && o.conn.is_none() && !peer.polling;
            let full = waiting >= self.opt.max_queue.into() || unread_close;
            if !full {
                o.buf.push_back(msg);
            }
            full
        };
        if full {
            self.destroy(peer);
        } else {
            peer.wake.notify_one();
        }
    }

    fn send(&self, id: &str, msg: Message) {
        if let Some(p) = self.peer(id) {
            self.push(&p, msg);
        }
    }

    fn leave(&self, peer: &Peer, room: &str) {
        peer.rooms.remove(room);
        if let Some(members) = self.rooms.get(room) {
            members.remove(&peer.id);
        }
        self.rooms.remove_if(room, |_, m| m.is_empty());
    }

    // False means the client broke a limit and must go.
    fn incoming(&self, peer: &Peer, msg: Message) -> bool {
        {
            let mut rate = peer.rate.lock().unwrap();
            if rate.0.elapsed() >= Duration::from_secs(1) {
                *rate = (Instant::now(), 0);
            }
            rate.1 += 1;
            if rate.1 > self.opt.max_per_second {
                return false;
            }
        }
        if msg.len() > self.opt.max_message as usize {
            return false;
        }
        match msg {
            Message::Text(t) if t.starts_with("[3]") => self.push(peer, Message::text("[3]")),
            Message::Text(t) if t.starts_with("[2,") => self.signal(peer, &t),
            Message::Text(t) => self.notify("message", &peer.id, t.to_string(), None),
            Message::Binary(b) => self.notify("message", &peer.id, String::new(), Some(b.to_vec().into())),
            _ => {}
        }
        true
    }

    // WebRTC signaling [2, target, payload]. JavaScript only sees it when the target is on another server.
    fn signal(&self, from: &Peer, text: &str) {
        let Ok(Value::Array(a)) = serde_json::from_str::<Value>(text) else { return };
        let [_, Value::String(to), payload] = a.as_slice() else { return };
        let rooms: Vec<String> = from.rooms.iter().map(|r| r.key().clone()).collect();
        if self.peers.contains_key(to) {
            self.relay(&from.id, to, &rooms, payload);
        } else if !rooms.is_empty() {
            self.notify("signal", &from.id, json!([from.id, to, rooms, payload]).to_string(), None);
        }
    }

    // Delivers only if the target shares a room with the sender.
    fn relay(&self, from: &str, to: &str, rooms: &[String], payload: &Value) {
        if let Some(p) = self.peer(to) {
            if rooms.iter().any(|r| p.rooms.contains(r)) {
                self.push(&p, Message::text(json!([2, from, payload]).to_string()));
            }
        }
    }

    fn hello(&self, peer: &Peer, resumed: bool) -> Message {
        Message::text(json!([0, peer.id, peer.token, resumed, self.opt.max_per_second]).to_string())
    }
}

async fn run_ws(hub: Arc<Hub>, ws: WebSocketStream<TcpStream>, path: String, resume: Option<(String, u64)>) {
    let resumed = resume.and_then(|(token, n)| {
        let peer = hub.tokens.get(&token).map(|p| p.clone()).filter(|p| !p.polling)?;
        let attached = peer.attach(Some(n));
        if attached.is_none() {
            hub.destroy(&peer);
        }
        attached.map(|a| (peer, a))
    });
    let is_resumed = resumed.is_some();
    let (peer, (mut kicked, epoch)) = match resumed {
        Some(r) => r,
        None => {
            let peer = hub.open(&path, false);
            let Some(a) = peer.attach(None) else { return };
            (peer, a)
        }
    };

    let (mut sink, mut source) = ws.split();
    // Both return true when the session should end, false when only the connection was lost.
    let writer = async {
        if is_resumed && sink.send(hub.hello(&peer, true)).await.is_err() {
            return false;
        }
        let mut ping = tokio::time::interval(PING_EVERY);
        ping.tick().await; // the first tick is immediate
        loop {
            let batch = peer.take(hub.keep(&peer));
            if batch.is_empty() {
                tokio::select! {
                    _ = peer.wake.notified() => {}
                    _ = ping.tick() => if sink.send(Message::Ping(Bytes::new())).await.is_err() { return false },
                }
                continue;
            }
            // Write everything already waiting, then flush once (fewer system calls).
            for msg in batch {
                let last = msg.is_close();
                if sink.feed(msg).await.is_err() {
                    return false;
                }
                if last {
                    let _ = sink.flush().await;
                    return true;
                }
            }
            if sink.flush().await.is_err() {
                return false;
            }
        }
    };
    let reader = async {
        loop {
            match timeout(DEAD_AFTER, source.next()).await {
                Ok(Some(Ok(Message::Close(_)))) => return true,
                Ok(Some(Ok(msg))) => {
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
    let (mut kicked, epoch) = peer.attach(Some(received))?;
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
    if batch.iter().any(|m| m.is_close()) {
        hub.destroy(&peer);
    }
    let frames = batch.iter().filter_map(|m| match m {
        Message::Text(t) => Some(json!(t.as_str())),
        Message::Binary(b) => Some(json!({ "b": BASE64.encode(b) })),
        _ => None,
    });
    Some(frames.collect())
}

async fn receive_post(hub: &Hub, peer: &Peer, body: Incoming) -> Option<()> {
    // Room for one message of the largest size after JSON escaping or base64, plus a small batch before it.
    let body = Limited::new(body, hub.opt.max_message as usize * 4 + 256 * 1024);
    let bytes = timeout(HTTP_TIMEOUT, body.collect()).await.ok()?.ok()?.to_bytes();
    let frames: Vec<Value> = serde_json::from_slice(&bytes).ok()?;
    for frame in frames {
        let msg = match &frame {
            Value::String(s) => Message::text(s.as_str()),
            other => Message::binary(BASE64.decode(other.get("b")?.as_str()?.as_bytes()).ok()?),
        };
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

async fn http(hub: Arc<Hub>, mut req: Request<Incoming>) -> Response<Full<Bytes>> {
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
            let stream = parts.io.into_inner();
            let ws = WebSocketStream::from_partially_read(stream, parts.read_buf.to_vec(), Role::Server, Some(config)).await;
            run_ws(hub, ws, path, resume).await;
        });
        return Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::UPGRADE, "websocket")
            .header(header::CONNECTION, "Upgrade")
            .header(header::SEC_WEBSOCKET_ACCEPT, derive_accept_key(key.as_bytes()))
            .body(Full::default())
            .unwrap();
    }

    let gone = || reply(StatusCode::NOT_FOUND, "[]".into());
    if req.method() == Method::GET && control == "poll" {
        let peer = hub.open(&path, true);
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

#[napi]
pub struct Server {
    hub: Arc<Hub>,
    port: u16,
    accept: tokio::task::JoinHandle<()>,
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
        emit: RwLock::new(Some(on_event)),
    });
    let shared = hub.clone();
    let accept = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let _ = stream.set_nodelay(true);
            let hub = shared.clone();
            let service = hyper::service::service_fn(move |req| {
                let hub = hub.clone();
                async move { Ok::<_, Infallible>(http(hub, req).await) }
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
    Ok(Server { hub, port, accept })
}

fn message(data: Either<String, Buffer>) -> Message {
    match data {
        Either::A(text) => Message::Text(Utf8Bytes::from(text)),
        Either::B(bin) => Message::Binary(Bytes::copy_from_slice(&bin)),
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
            self.hub.push(&p, self.hub.hello(&p, false));
        }
    }

    #[napi]
    pub fn send(&self, id: String, data: Either<String, Buffer>) {
        self.hub.send(&id, message(data));
    }

    #[napi]
    pub fn join(&self, id: String, room: String) {
        if let Some(p) = self.hub.peer(&id) {
            p.rooms.insert(room.clone());
            self.hub.rooms.entry(room.clone()).or_default().insert(id);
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
        let ids: Vec<String> = match self.hub.rooms.get(&room) {
            Some(m) => m.iter().map(|i| i.key().clone()).collect(),
            None => return,
        };
        let msg = message(data);
        for id in ids {
            if Some(&id) != except.as_ref() {
                self.hub.send(&id, msg.clone());
            }
        }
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
        self.hub.send(&id, Message::Close(None));
    }

    #[napi]
    pub fn close(&self) {
        self.accept.abort();
        let peers: Vec<Arc<Peer>> = self.hub.peers.iter().map(|p| p.clone()).collect();
        for p in peers {
            self.hub.destroy(&p);
        }
        // Lets Node exit; queued events are still delivered.
        self.hub.emit.write().unwrap().take();
    }
}
