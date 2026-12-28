# Archilles for Python

Asyncio client for [Archilles](https://github.com/Ibeneme/archilles) real-time servers: rooms, reconnects, saved messages and an HTTP fallback.

```python
import asyncio
from archilles import Archilles

async def main():
    socket = Archilles("wss://example.com/?token=YOUR_TOKEN")
    socket.on("chat", print)
    await socket.connected()
    await socket.request("join", "lobby")
    await asyncio.sleep(60)
    await socket.close()

asyncio.run(main())
```
