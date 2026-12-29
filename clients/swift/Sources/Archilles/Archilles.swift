import Foundation

public enum ArchillesError: Error { case offline, timeout, refused, closed, failed, tooLarge, notJSON, duplicate }

/// Client for Archilles servers. See PROTOCOL.md. Connects and reconnects on its own.
/// Data is what JSONSerialization accepts, or `Data` for bytes. Handlers run on the main queue.
public final class Archilles: @unchecked Sendable {
    public typealias Reply = (Any?) -> Void

    private final class Stream {
        var last: Int, seen: Int, syncing = false
        let fn: (Any, Int) -> Void
        init(_ after: Int, _ fn: @escaping (Any, Int) -> Void) { last = after; seen = after; self.fn = fn }
    }
    private struct Unsaved { let raw: URLSessionWebSocketTask.Message; var sent: Date; let done: (Result<Int, Error>) -> Void }

    // Everything below is only touched on `q`.
    private let q = DispatchQueue(label: "archilles")
    private let url: URL, maxWaiting: Int
    private var handlers: [String: [(Any, @escaping Reply) -> Void]] = [:]
    private var acks: [Int: (Result<Any, Error>) -> Void] = [:]
    private var streams: [String: Stream] = [:]
    private var outbox: [String: Unsaved] = [:], order: [String] = []
    private var waiting: [URLSessionWebSocketTask.Message] = []
    private var task: URLSessionWebSocketTask?
    private var currentId: String?, wasRecovered = false, token: String?
    private var received = 0, nextAck = 1, retry = 0, gap = 0.02, maxBytes = Int.max, stopped = false, pumping = false

    public init(_ url: URL, maxWaiting: Int = 64) {
        self.url = url
        self.maxWaiting = maxWaiting
        q.async { self.open() }
    }

    /// nil while offline.
    public var id: String? { q.sync { currentId } }
    /// True when the last reconnect kept rooms and missed messages.
    public var remembered: Bool { q.sync { wasRecovered } }

    public func on(_ name: String, _ fn: @escaping (Any, @escaping Reply) -> Void) {
        q.sync { handlers[name, default: []].append(fn) }
    }

    /// Runs when connected, also after every reconnect.
    public func onJoin(_ fn: @escaping () -> Void) { on("\0join") { _, _ in fn() } }
    /// Runs when the connection drops. It reconnects on its own.
    public func onDrop(_ fn: @escaping () -> Void) { on("\0drop") { _, _ in fn() } }
    /// Runs when the server says no. The topic is nil when it refused the whole client.
    public func onRefused(_ fn: @escaping (String?) -> Void) { on("\0refused") { topic, _ in fn(topic as? String) } }
    /// Runs for a message from one person in the same room.
    public func onDirect(_ fn: @escaping (_ from: String, _ data: Any) -> Void) {
        on("\0direct") { d, _ in if let m = d as? [String: Any], let from = m["from"] as? String { fn(from, m["data"] ?? NSNull()) } }
    }

    /// Waits while offline. Returns false if too many are waiting or the data is not JSON, such as Double.nan.
    @discardableResult public func send(_ name: String, _ data: Any? = nil) -> Bool {
        guard let raw = Self.encode([name, data ?? NSNull()]) else { return false }
        return q.sync { sendOrWait(raw) }
    }

    public func ask(_ name: String, _ data: Any? = nil, timeout: Double = 5) async throws -> Any {
        try await withCheckedThrowingContinuation { done in
            q.async {
                let ack = self.nextAck
                self.nextAck += 1
                guard let raw = Self.encode([name, data ?? NSNull(), ack]) else { return done.resume(throwing: ArchillesError.notJSON) }
                self.acks[ack] = { self.acks[ack] = nil; done.resume(with: $0) }
                if !self.sendOrWait(raw) { self.acks[ack]?(.failure(ArchillesError.offline)) }
                self.q.asyncAfter(deadline: .now() + timeout) { self.acks[ack]?(.failure(ArchillesError.timeout)) }
            }
        }
    }

    /// Calls fn(data, number) for saved messages after `after`, then for live ones. Follow each topic once.
    public func follow(_ stream: String, after: Int = 0, _ fn: @escaping (Any, Int) -> Void) {
        q.async {
            self.streams[stream] = Stream(after, fn)
            if self.currentId != nil { self.sync(stream) }
        }
    }

    public func unfollow(_ stream: String) {
        q.async {
            if self.streams.removeValue(forKey: stream) != nil, self.currentId != nil { self.write(Self.encode([7, stream])!) }
        }
    }

    /// Returns the message number once the server has saved it. Retries until then.
    @discardableResult public func save(_ stream: String, _ data: Any, id: String = UUID().uuidString) async throws -> Int {
        try await withCheckedThrowingContinuation { done in
            q.async {
                if self.stopped { return done.resume(throwing: ArchillesError.closed) }
                if self.outbox[id] != nil { return done.resume(throwing: ArchillesError.duplicate) }
                guard let raw = Self.encode([6, stream, id, data]) else { return done.resume(throwing: ArchillesError.notJSON) }
                self.outbox[id] = Unsaved(raw: raw, sent: .distantPast) { done.resume(with: $0) }
                self.order.append(id)
                self.pump()
            }
        }
    }

    public func leave() {
        q.async {
            self.stopped = true
            self.task?.cancel(with: .normalClosure, reason: nil)
            self.giveUp(.closed)
        }
    }

    private func giveUp(_ error: ArchillesError) {
        let unsaved = outbox.values
        outbox = [:]
        order = [] // together with outbox: pump() relies on it
        unsaved.forEach { $0.done(.failure(error)) }
        for ack in Array(acks.values) { ack(.failure(error)) }
    }

    private func sendOrWait(_ raw: URLSessionWebSocketTask.Message) -> Bool {
        if currentId != nil { write(raw) } else if !stopped, waiting.count < maxWaiting { waiting.append(raw) } else { return false }
        return true
    }
    private func write(_ raw: URLSessionWebSocketTask.Message) { task?.send(raw) { _ in } }

    private func fire(_ name: String, _ data: Any = NSNull(), _ reply: @escaping Reply = { _ in }) {
        for fn in handlers[name] ?? [] { DispatchQueue.main.async { fn(data, reply) } }
    }

    private func open() {
        if stopped { return }
        var full = url.absoluteString
        if let token { full += "\(full.contains("?") ? "&" : "?")_oxi=\(token).\(received)" }
        let mine = URLSession.shared.webSocketTask(with: URL(string: full)!)
        mine.maximumMessageSize = 64 << 20
        task = mine
        var greeted = false
        mine.resume()
        read(mine) { greeted = true }
        q.asyncAfter(deadline: .now() + 10) { if !greeted { self.down(mine) } }
    }

    private func read(_ mine: URLSessionWebSocketTask, greeted: @escaping () -> Void) {
        mine.receive { result in
            self.q.async {
                guard mine === self.task else { return }
                guard case .success(let raw) = result, let msg = Self.decode(raw) else { return self.down(mine) }
                if msg.first as? Int == 0 { greeted() }
                self.receive(msg, mine)
                self.read(mine, greeted: greeted)
            }
        }
    }

    private func down(_ mine: URLSessionWebSocketTask) {
        guard mine === task else { return }
        task = nil
        mine.cancel()
        if currentId != nil { currentId = nil; fire("\0drop") }
        let wait = min(10, 0.25 * pow(2, Double(min(retry, 6)))) * Double.random(in: 0.5...1)
        retry += 1
        q.asyncAfter(deadline: .now() + wait) { self.open() }
    }

    private func heartbeat(_ mine: URLSessionWebSocketTask) {
        q.asyncAfter(deadline: .now() + 20) {
            guard mine === self.task else { return }
            var alive = false
            mine.sendPing { error in self.q.async { alive = error == nil } }
            self.q.asyncAfter(deadline: .now() + 15) { if !alive { self.down(mine) } }
            self.heartbeat(mine)
        }
    }

    // Finds a saved message whose live copy was lost between servers.
    private func resync(_ mine: URLSessionWebSocketTask) {
        guard mine === task else { return }
        for name in streams.keys { sync(name) }
        q.asyncAfter(deadline: .now() + 60) { self.resync(mine) }
    }

    private func receive(_ msg: [Any], _ mine: URLSessionWebSocketTask) {
        if let name = msg[0] as? String {
            received += 1
            let ack = msg.count > 2 ? msg[2] : nil
            var replied = ack == nil
            return fire(name, msg.count > 1 ? msg[1] : NSNull()) { value in
                self.q.async {
                    if replied { return }
                    replied = true
                    if let raw = Self.encode([1, ack!, value ?? NSNull()]) { _ = self.sendOrWait(raw) } else { print("[archilles] reply is not JSON") }
                }
            }
        }
        let kind = msg[0] as? Int
        if kind == 0 {
            wasRecovered = msg[3] as? Bool ?? false
            if !wasRecovered { received = 1 }
            token = msg[2] as? String
            gap = 2 / (msg[4] as? Double ?? 100)
            maxBytes = token?.split(separator: "-").dropFirst().first.flatMap { Int($0) } ?? .max
            retry = 0
            currentId = msg[1] as? String
            // Handlers run first on the main queue, so they can rejoin rooms before queued messages go out.
            fire("\0join")
            DispatchQueue.main.async {
                self.q.async {
                    guard mine === self.task else { return }
                    self.waiting.forEach(self.write)
                    self.waiting = []
                    for id in self.outbox.keys { self.outbox[id]!.sent = .distantPast }
                    self.resync(mine)
                    self.heartbeat(mine)
                    self.pump()
                }
            }
            return
        }
        received += 1
        switch kind {
        case 1: if let ack = msg[1] as? Int { acks[ack]?(.success(msg.count > 2 ? msg[2] : NSNull())) }
        case 8: if let ack = msg[1] as? Int { acks[ack]?(.failure(ArchillesError.failed)) }
        case 2: fire("\0direct", ["from": msg[1], "data": msg[2]])
        case 4: stopped = true; giveUp(.refused); fire("\0refused")
        case 5: saved(msg)
        case 6:
            guard let id = msg[1] as? String, let item = outbox.removeValue(forKey: id) else { return }
            order.removeAll { $0 == id }
            if let seq = msg[2] as? Int { item.done(.success(seq)) } else { item.done(.failure(ArchillesError.refused)) }
        default: break
        }
    }

    private func sync(_ name: String) {
        guard let s = streams[name] else { return }
        s.syncing = true
        write(Self.encode([5, name, s.last])!)
    }

    private func saved(_ msg: [Any]) {
        guard let name = msg[1] as? String, let s = streams[name] else { return }
        guard let prev = msg[2] as? Int, let rows = msg[3] as? [[Any]] else {
            streams[name] = nil
            return fire("\0refused", name)
        }
        if let newest = rows.last?[0] as? Int { s.seen = max(s.seen, newest) }
        if prev > s.last { if !s.syncing { sync(name) }; return } // something is missing
        for row in rows {
            guard let seq = row[0] as? Int, seq > s.last else { continue }
            s.last = seq
            DispatchQueue.main.async { s.fn(row[1], seq) }
        }
        if msg[4] as? Bool == true || s.last < s.seen { sync(name) } else { s.syncing = false }
    }

    // One at a time, at no more than half the server's rate limit.
    private func pump() {
        if pumping || currentId == nil { return }
        // The server would hang up, and again after every reconnect.
        for id in order {
            guard case .string(let text) = outbox[id]!.raw, text.utf8.count > maxBytes else { continue }
            order.removeAll { $0 == id }
            outbox.removeValue(forKey: id)!.done(.failure(ArchillesError.tooLarge))
        }
        let due = order.first { Date().timeIntervalSince(outbox[$0]!.sent) > 10 }
        if order.isEmpty { return }
        if let due { outbox[due]!.sent = Date(); write(outbox[due]!.raw) }
        pumping = true
        q.asyncAfter(deadline: .now() + (due == nil ? 1 : gap)) { self.pumping = false; self.pump() }
    }

    // Bytes go after a 4-byte header length and the JSON array, which has null in their place.
    private static func encode(_ msg: [Any]) -> URLSessionWebSocketTask.Message? {
        var head = msg
        let slot = msg[0] is String ? 1 : 2
        let data = msg.count > slot ? msg[slot] as? Data : nil
        if data != nil { head[slot] = NSNull() }
        guard JSONSerialization.isValidJSONObject(head) else { return nil } // the next line would crash the app
        let json = try! JSONSerialization.data(withJSONObject: head)
        guard let data else { return .string(String(decoding: json, as: UTF8.self)) }
        return .data(withUnsafeBytes(of: UInt32(json.count).bigEndian) { Data($0) } + json + data)
    }

    private static func decode(_ raw: URLSessionWebSocketTask.Message) -> [Any]? {
        switch raw {
        case .string(let text): return try? JSONSerialization.jsonObject(with: Data(text.utf8)) as? [Any]
        case .data(let bytes):
            guard bytes.count >= 4 else { return nil }
            let end = 4 + bytes.prefix(4).reduce(0) { $0 << 8 | Int($1) }
            guard bytes.count >= end, var msg = try? JSONSerialization.jsonObject(with: Data(bytes[4..<end])) as? [Any] else { return nil }
            msg[msg[0] is String ? 1 : 2] = Data(bytes[end...])
            return msg
        @unknown default: return nil
        }
    }
}
