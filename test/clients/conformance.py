import asyncio
import http.server
import sys
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2] / "clients/python"))
from archilles import Archilles, _Poll  # noqa: E402


async def main():
    polling = sys.argv[1] == "poll"
    c = Archilles(sys.argv[-1], transports=("poll",) if polling else ("ws",))
    c.on("question", lambda d: d + 1)
    assert c.emit("echo", "queued before connecting")
    await c.connected()
    assert await c.request("echo", {"a": ["é", None]}) == {"a": ["é", None]}
    assert await c.request("echo", bytes(range(256))) == bytes(range(256))
    assert await c.request("ask me") == 42
    for bad, error in ((c.request("fail"), RuntimeError), (c.publish("s", "x" * 70000), ValueError)):
        try:
            await bad
        except error:
            continue
        raise AssertionError(f"expected {error}")
    same = await asyncio.gather(*(c.publish("same", 1, id="x") for _ in range(2)), return_exceptions=True)
    assert same[0] == 1 and isinstance(same[1], ValueError), same
    saved = []
    c.subscribe("s", lambda d, seq: saved.append((d, seq)))
    assert await asyncio.gather(*(c.publish("s", i, id=str(i)) for i in range(1, 21))) == list(range(1, 21))
    if polling:
        await c.request("echo", 1)
        assert saved == [(i, i) for i in range(1, 21)], saved
        return await c.close()
    live, back = [], asyncio.Event()
    c.on("m", live.append)
    c.on("connect", back.set)
    first = c.id
    c.emit("cut")
    await back.wait()
    assert (c.recovered, c.id) == (True, first)
    assert await c.publish("s", 21) == 21
    assert await c.request("echo", 1) == 1
    assert live == list(range(1, 11)), live
    assert saved == [(i, i) for i in range(1, 22)], saved
    await c.close()


class ErrorPage(http.server.BaseHTTPRequestHandler):
    hits = 0

    def do_GET(self):
        ErrorPage.hits += 1
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"<html>Try again later</html>")

    def log_message(self, *_):
        pass


async def polling():
    # The token must not go to another host because the name contains "ws".
    assert _Poll("https://news.example/?token=x")._url == "https://news.example/?token=x"
    assert _Poll("wss://ws.example/")._url == "https://ws.example/"
    # A proxy's error page is a failed attempt, not the end of the client.
    with http.server.HTTPServer(("127.0.0.1", 0), ErrorPage) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        c = Archilles(f"ws://127.0.0.1:{server.server_port}/", transports=("poll",))
        while ErrorPage.hits < 2:
            await asyncio.sleep(0.05)
        await c.close()
        server.shutdown()
    # Many clients in one program must not wait for each other's threads.
    many = [Archilles(sys.argv[-1], transports=("poll",)) for _ in range(40)]
    await asyncio.gather(*(c.connected() for c in many))
    assert await asyncio.gather(*(c.request("echo", 1) for c in many)) == [1] * 40
    await asyncio.gather(*(c.close() for c in many))


asyncio.run(asyncio.wait_for(main(), 15))
if sys.argv[1] == "poll":
    asyncio.run(asyncio.wait_for(polling(), 15))
print("conformance ok")
