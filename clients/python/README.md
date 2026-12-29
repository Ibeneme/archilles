# Archilles for Python

Asyncio client for [Archilles](https://github.com/Ibeneme/archilles) real-time servers: rooms, reconnects, saved messages and an HTTP fallback.

```python
import asyncio
from archilles import join

async def main():
    me = join("wss://example.com/?token=YOUR_TOKEN")
    me.on("chat", print)
    await me.joined()
    await me.ask("enter", "lobby")
    await asyncio.sleep(60)
    await me.leave()

asyncio.run(main())
```
