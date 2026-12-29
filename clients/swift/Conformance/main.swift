import Foundation
import Archilles

func check(_ ok: Bool, _ what: String) { if !ok { print("FAILED: \(what)"); exit(1) } }

@MainActor final class Seen { var saved: [Int] = [], live: [Int] = [], back = false }

@MainActor func run() async throws {
    let seen = Seen()
    let c = Archilles(URL(string: CommandLine.arguments[1])!)
    c.on("question") { d, reply in reply((d as! Int) + 1) }
    check(c.send("echo", "queued before connecting"), "queue")
    check(try await c.ask("echo", ["a": ["é", NSNull()]]) as? NSDictionary == ["a": ["é", NSNull()]], "json echo")
    let bytes = Data(0...255)
    check(try await c.ask("echo", bytes) as? Data == bytes, "binary echo")
    check(try await c.ask("ask me") as? Int == 42, "server request")
    do { _ = try await c.ask("fail"); check(false, "failing handler") } catch ArchillesError.failed {}
    do { try await c.save("s", String(repeating: "x", count: 70000)); check(false, "too large") } catch ArchillesError.tooLarge {}
    check(!c.send("echo", Double.nan), "NaN is refused")
    do { try await c.save("s", Data([1])); check(false, "bytes") } catch ArchillesError.notJSON {}
    for _ in 0..<20 { // closing while messages are being saved
        let other = Archilles(URL(string: CommandLine.arguments[1])!)
        while other.id == nil { try await Task.sleep(nanoseconds: 1_000_000) }
        let saves = (0..<5).map { i in Task { try await other.save("closing", i) } }
        try await Task.sleep(nanoseconds: 5_000_000)
        other.leave()
        for save in saves { _ = await save.result }
    }
    c.follow("s") { d, seq in MainActor.assumeIsolated { check(d as? Int == seq, "saved data"); seen.saved.append(seq) } }
    for i in 1...20 { check(try await c.save("s", i) == i, "publish \(i)") }
    c.on("m") { d, _ in MainActor.assumeIsolated { seen.live.append(d as! Int) } }
    c.onJoin { MainActor.assumeIsolated { seen.back = true } }
    seen.back = false
    let first = c.id
    c.send("cut")
    while !seen.back { try await Task.sleep(nanoseconds: 10_000_000) }
    check(c.remembered && c.id == first, "recovery")
    check(try await c.save("s", 21) == 21, "publish after recovery")
    check(try await c.ask("echo", 1) as? Int == 1, "echo after recovery")
    try await Task.sleep(nanoseconds: 50_000_000)
    check(seen.live == Array(1...10), "missed messages \(seen.live)")
    check(seen.saved == Array(1...21), "saved messages \(seen.saved)")
    print("conformance ok")
    exit(0)
}
Task { do { try await run() } catch { check(false, "\(error)") } }
DispatchQueue.main.asyncAfter(deadline: .now() + 15) { check(false, "timed out") }
RunLoop.main.run()
