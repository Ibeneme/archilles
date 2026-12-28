import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[2] / "clients/python"))
from archilles import Archilles  # noqa: E402


async def main():
    polling = sys.argv[1] == "poll"
    c = Archilles(sys.argv[-1], transports=("poll",) if polling else ("ws",))
    c.on("question", lambda d: d + 1)
    assert c.emit("echo", "queued before connecting")
    await c.connected()
    assert await c.request("echo", {"a": ["é", None]}) == {"a": ["é", None]}
    assert await c.request("echo", bytes(range(256))) == bytes(range(256))
    assert await c.request("ask me") == 42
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


asyncio.run(asyncio.wait_for(main(), 15))
print("conformance ok")
