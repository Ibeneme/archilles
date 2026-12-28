use dashmap::{DashMap, DashSet};
use futures_util::{SinkExt, StreamExt};
use napi::bindgen_prelude::*;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::{protocol::WebSocketConfig, Message, Utf8Bytes};

const QUEUE: usize = 256; // messages waiting per client before it is dropped
const MAX_MESSAGE: usize = 64 * 1024;
const PING_EVERY: Duration = Duration::from_secs(20);
const DEAD_AFTER: Duration = Duration::from_secs(45);

#[napi(object)]
pub struct Event {
    pub kind: String, // "open" | "message" | "close"
    pub id: String,
    pub data: String, // open: request path; message: JSON text
}

type Emit = ThreadsafeFunction<Event, (), Event, Status, false>;

struct Peer {
    tx: mpsc::Sender<Message>,
    kill: mpsc::Sender<()>,
    rooms: DashSet<String>,
}

#[derive(Default)]
struct Hub {
    peers: DashMap<String, Arc<Peer>>,
    rooms: DashMap<String, DashSet<String>>,
    next: AtomicU64,
}

impl Hub {
    fn peer(&self, id: &str) -> Option<Arc<Peer>> {
        self.peers.get(id).map(|p| p.clone())
    }

    // Never blocks. A client that cannot keep up is disconnected.
    fn send(&self, id: &str, msg: Message) {
        if let Some(p) = self.peer(id) {
            if p.tx.try_send(msg).is_err() {
                let _ = p.kill.try_send(());
            }
        }
    }

    fn leave(&self, id: &str, room: &str) {
        if let Some(p) = self.peer(id) {
            p.rooms.remove(room);
        }
        if let Some(members) = self.rooms.get(room) {
            members.remove(id);
        }
        self.rooms.remove_if(room, |_, m| m.is_empty());
    }

    fn share_room(&self, a: &str, b: &str) -> bool {
        match (self.peer(a), self.peer(b)) {
            (Some(a), Some(b)) => a.rooms.iter().any(|r| b.rooms.contains(r.key())),
            _ => false,
        }
    }

    // WebRTC signaling ["s", target, payload] is relayed here and never reaches JavaScript.
    fn relay_signal(&self, from: &str, text: &str) -> bool {
        if !text.starts_with("[\"s\",") {
            return false;
        }
        if let Ok(Value::Array(a)) = serde_json::from_str::<Value>(text) {
            if let [_, Value::String(to), payload] = a.as_slice() {
                if self.share_room(from, to) {
                    self.send(to, Message::text(json!(["s", from, payload]).to_string()));
                }
            }
        }
        true
    }
}

async fn client(hub: Arc<Hub>, emit: Arc<Emit>, stream: TcpStream, max_per_second: u32) {
    let _ = stream.set_nodelay(true);
    let mut path = String::new();
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE));
    #[allow(clippy::result_large_err)]
    let callback = |req: &tokio_tungstenite::tungstenite::handshake::server::Request, res| {
        path = req.uri().to_string();
        Ok(res)
    };
    let handshake = tokio_tungstenite::accept_hdr_async_with_config(stream, callback, Some(config));
    let Ok(Ok(ws)) = tokio::time::timeout(Duration::from_secs(10), handshake).await else {
        return;
    };

    let id = format!("c{}", hub.next.fetch_add(1, Ordering::Relaxed));
    let (tx, mut rx) = mpsc::channel(QUEUE);
    let (kill, mut killed) = mpsc::channel(1);
    hub.peers.insert(id.clone(), Arc::new(Peer { tx, kill, rooms: DashSet::new() }));
    let notify = |kind: &str, data: String| {
        let event = Event { kind: kind.into(), id: id.clone(), data };
        emit.call(event, ThreadsafeFunctionCallMode::NonBlocking);
    };
    notify("open", path);

    let (mut sink, mut source) = ws.split();
    let writer = async {
        let mut ping = tokio::time::interval(PING_EVERY);
        loop {
            let msg = tokio::select! {
                m = rx.recv() => match m { Some(m) => m, None => break },
                _ = ping.tick() => Message::Ping(Default::default()),
            };
            // Write everything already waiting, then flush once (fewer system calls).
            let mut next = Some(msg);
            while let Some(msg) = next {
                let last = matches!(msg, Message::Close(_));
                if sink.feed(msg).await.is_err() || last {
                    let _ = sink.flush().await;
                    return;
                }
                next = rx.try_recv().ok();
            }
            if sink.flush().await.is_err() {
                return;
            }
        }
    };
    let reader = async {
        let (mut window, mut count) = (Instant::now(), 0);
        while let Ok(Some(Ok(msg))) = tokio::time::timeout(DEAD_AFTER, source.next()).await {
            if window.elapsed() >= Duration::from_secs(1) {
                (window, count) = (Instant::now(), 0);
            }
            count += 1;
            if count > max_per_second {
                break;
            }
            match msg {
                Message::Text(t) => {
                    if !hub.relay_signal(&id, &t) {
                        notify("message", t.to_string());
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    };
    tokio::select! { _ = writer => {}, _ = reader => {}, _ = killed.recv() => {} }

    let rooms: Vec<String> = hub
        .peer(&id)
        .map(|p| p.rooms.iter().map(|r| r.key().clone()).collect())
        .unwrap_or_default();
    for room in rooms {
        hub.leave(&id, &room);
    }
    hub.peers.remove(&id);
    notify("close", String::new());
}

#[napi]
pub struct Server {
    hub: Arc<Hub>,
    port: u16,
    accept: tokio::task::JoinHandle<()>,
}

#[napi]
pub async fn listen(host: String, port: u16, max_per_second: u32, on_event: Emit) -> Result<Server> {
    let listener = TcpListener::bind((host.as_str(), port))
        .await
        .map_err(|e| Error::from_reason(e.to_string()))?;
    let port = listener.local_addr().map_err(|e| Error::from_reason(e.to_string()))?.port();
    let hub = Arc::new(Hub::default());
    let emit = Arc::new(on_event);
    let shared = hub.clone();
    let accept = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    tokio::spawn(client(shared.clone(), emit.clone(), stream, max_per_second));
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    });
    Ok(Server { hub, port, accept })
}

#[napi]
impl Server {
    #[napi(getter)]
    pub fn port(&self) -> u16 {
        self.port
    }

    #[napi]
    pub fn send(&self, id: String, text: String) {
        self.hub.send(&id, Message::text(text));
    }

    #[napi]
    pub fn join(&self, id: String, room: String) {
        if let Some(p) = self.hub.peer(&id) {
            p.rooms.insert(room.clone());
            self.hub.rooms.entry(room).or_default().insert(id);
        }
    }

    #[napi]
    pub fn leave(&self, id: String, room: String) {
        self.hub.leave(&id, &room);
    }

    // One call from JavaScript; Rust does the fan-out. The bytes are shared, not copied.
    #[napi]
    pub fn publish(&self, room: String, text: String, except: Option<String>) {
        let ids: Vec<String> = match self.hub.rooms.get(&room) {
            Some(m) => m.iter().map(|i| i.key().clone()).collect(),
            None => return,
        };
        let text = Utf8Bytes::from(text);
        for id in ids {
            if Some(&id) != except.as_ref() {
                self.hub.send(&id, Message::Text(text.clone()));
            }
        }
    }

    #[napi]
    pub fn disconnect(&self, id: String) {
        self.hub.send(&id, Message::Close(None));
    }

    #[napi]
    pub fn close(&self) {
        self.accept.abort();
        for p in self.hub.peers.iter() {
            let _ = p.kill.try_send(());
        }
    }
}
