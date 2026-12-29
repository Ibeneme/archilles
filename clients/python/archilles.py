"""Asyncio client for Archilles servers. See PROTOCOL.md."""
import asyncio
import base64
import concurrent.futures
import http.client
import inspect
import json
import logging
import random
import urllib.error
import urllib.request
import uuid

import websockets

log = logging.getLogger("archilles")
RESYNC_EVERY = 60
RETRY_PUBLISH = 10
# ValueError: a proxy can answer with a page that is not JSON.
_NETWORK_ERRORS = (OSError, ValueError, http.client.HTTPException, asyncio.TimeoutError, websockets.WebSocketException)


def _encode(msg):
    slot = 1 if isinstance(msg[0], str) else 2
    data = msg[slot] if len(msg) > slot else None
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return json.dumps(msg, separators=(",", ":"))
    head = json.dumps([None if i == slot else v for i, v in enumerate(msg)]).encode()
    return len(head).to_bytes(4, "big") + head + bytes(data)


def _decode(raw):
    if isinstance(raw, str):
        return json.loads(raw)
    end = 4 + int.from_bytes(raw[:4], "big")
    msg = json.loads(raw[4:end])
    msg[1 if isinstance(msg[0], str) else 2] = raw[end:]
    return msg


class _Poll:
    """HTTP long-polling with the part of the websockets interface used below.

    Each poll says how many messages have arrived, so the server sends lost ones again.
    """

    def __init__(self, url):
        self._url = "http" + url[2:] if url.startswith("ws") else url
        # Its own threads: in the shared pool, waiting polls of other clients would block sending.
        self._threads = concurrent.futures.ThreadPoolExecutor(3)  # a poll, a send and a close
        self._token, self._received, self._inbox = None, 0, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.close()
        self._token = None
        self._threads.shutdown(wait=False)

    async def _call(self, control, body=None, timeout=30):
        url = f"{self._url}{'&' if '?' in self._url else '?'}_oxi={control}"
        data = None if body is None else json.dumps(body).encode()

        def fetch():
            request = urllib.request.Request(url, data, {"Content-Type": "text/plain"})
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.load(response)

        return await asyncio.get_running_loop().run_in_executor(self._threads, fetch)

    async def recv(self):
        failures = 0
        while not self._inbox:
            try:
                self._inbox = await self._call(f"{self._token}.{self._received}" if self._token else "poll")
            except urllib.error.HTTPError:
                raise  # the session is over
            except _NETWORK_ERRORS:
                failures += 1
                if not self._token or failures > 3:
                    raise
                await asyncio.sleep(1)
                continue
            failures = 0
            self._received += len(self._inbox)
            if not self._token:
                if not self._inbox:
                    raise OSError("no greeting")
                self._token = json.loads(self._inbox[0])[2]
        raw = self._inbox.pop(0)
        return raw if isinstance(raw, str) else base64.b64decode(raw["b"])

    async def send(self, raw):
        await self._call(self._token, [raw if isinstance(raw, str) else {"b": base64.b64encode(raw).decode()}], 15)

    async def close(self):
        """Ends the session, which also ends a poll still waiting in its thread."""
        if self._token:
            try:
                await self._call(f"{self._token}.close", [], 2)
            except _NETWORK_ERRORS:
                pass


class Archilles:
    """Create it inside a running event loop. It connects and reconnects on its own."""

    def __init__(self, url, max_waiting=64, ways=("live", "http")):
        self.id = None
        self.remembered = False  # True when the last reconnect kept rooms and missed messages
        self._url, self._max_waiting, self._ways = url, max_waiting, ways
        self._handlers, self._acks, self._streams, self._outbox = {}, {}, {}, {}
        self._waiting, self._next_ack, self._ws = [], 1, None
        self._token, self._received, self._limit, self._max = None, 0, 100, 0
        self._online, self._more, self._tasks = asyncio.Event(), asyncio.Event(), set()
        self._writes = asyncio.Queue()
        self._ended = None  # why no more messages can be published
        self._main = asyncio.create_task(self._run())

    def on(self, name, fn):
        """fn(data) may be async. What it returns is the reply if the server asked for one."""
        self._handlers.setdefault(name, []).append(fn)

    # The keys below are tuples, so no message from the server can look like one of them.
    def on_join(self, fn):
        """Runs when connected, also after every reconnect."""
        self.on(("join",), fn)

    def on_drop(self, fn):
        """Runs when the connection drops. It reconnects on its own."""
        self.on(("drop",), fn)

    def on_refused(self, fn):
        """Runs fn(topic) when the server says no. topic is None when it refused the whole client."""
        self.on(("refused",), fn)

    def on_direct(self, fn):
        """Runs fn({"from": id, "data": data}) for a message from one person in the same room."""
        self.on(("direct",), fn)

    async def joined(self):
        await self._online.wait()

    def send(self, name, data=None):
        """Waits while offline. Returns False if too many are waiting."""
        return self._send(_encode([name, data]))

    async def ask(self, name, data=None, timeout=5):
        """Sends a message and returns the answer."""
        ack_id, self._next_ack = self._next_ack, self._next_ack + 1
        future = self._acks[ack_id] = asyncio.get_running_loop().create_future()
        try:
            if not self._send(_encode([name, data, ack_id])):
                raise ConnectionError("offline")
            return await asyncio.wait_for(future, timeout)
        finally:
            self._acks.pop(ack_id, None)

    def follow(self, stream, fn, after=0):
        """Calls fn(data, seq) for saved messages after `after`, then for live ones."""
        if stream in self._streams:
            raise ValueError(f"already following {stream}")
        self._streams[stream] = {"last": after, "seen": after, "syncing": False, "fn": fn}
        if self.id:
            self._sync(stream)

    def unfollow(self, stream):
        if self._streams.pop(stream, None) and self.id:
            self._writes.put_nowait(_encode([7, stream]))

    async def save(self, stream, data=None, id=None):
        """Returns the message number once the server has saved it. Retries until then."""
        id = id or str(uuid.uuid4())
        if self._ended:
            raise self._ended
        if id in self._outbox:
            raise ValueError(f"{id} is already being saved")
        future = asyncio.get_running_loop().create_future()
        self._outbox[id] = [json.dumps([6, stream, id, data]), 0, future]
        self._more.set()
        try:
            return await future
        finally:
            self._outbox.pop(id, None)

    async def leave(self):
        self._main.cancel()
        await asyncio.gather(self._main, return_exceptions=True)
        self._give_up(ConnectionError("closed"))

    def _give_up(self, error):
        self._ended = error
        for item in self._outbox.values():
            if not item[2].done():
                item[2].set_exception(error)

    def _send(self, raw):
        if self.id:
            self._writes.put_nowait(raw)
        elif len(self._waiting) < self._max_waiting:
            self._waiting.append(raw)
        else:
            return False
        return True

    def _spawn(self, coroutine):
        task = asyncio.create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _fire(self, name, *args, ack_id=None):
        for fn in self._handlers.get(name, []):
            self._call(fn, args, ack_id)

    def _call(self, fn, args, ack_id=None):
        try:
            result = fn(*args)
        except Exception:
            return log.exception("handler failed")
        if inspect.isawaitable(result):
            self._spawn(self._finish(result, ack_id))
        elif ack_id is not None:
            self._send(_encode([1, ack_id, result]))

    async def _finish(self, awaitable, ack_id):
        try:
            result = await awaitable
        except Exception:
            return log.exception("handler failed")
        if ack_id is not None:
            self._send(_encode([1, ack_id, result]))

    def _link(self, polling):
        if polling:
            return _Poll(self._url)
        url = self._url
        if self._token:
            url += f"{'&' if '?' in url else '?'}_oxi={self._token}.{self._received}"
        return websockets.connect(url, max_size=None, open_timeout=10)

    async def _run(self):
        retry = pick = 0
        while True:
            polling = self._ways[pick % len(self._ways)] == "http"
            pick += 1  # never got through: try the other way
            jobs = []
            try:
                async with self._link(polling) as self._ws:
                    raw = await asyncio.wait_for(self._ws.recv(), 10)
                    while True:
                        msg = _decode(raw)
                        if msg[0] == 0:
                            retry = pick = 0
                            self._writes = asyncio.Queue()
                            self._hello(msg)
                            if polling:
                                self._token = None
                            jobs = [asyncio.create_task(job()) for job in (self._write, self._pump, self._resync)]
                        elif msg[0] == 4:
                            self._give_up(PermissionError("refused"))
                            return self._fire(("refused",), None)
                        else:
                            self._received += 1
                            self._receive(msg)
                        raw = await self._ws.recv()
            except _NETWORK_ERRORS:
                pass
            finally:
                for job in jobs:
                    job.cancel()
                if self.id:
                    self.id = None
                    self._online.clear()
                    self._fire(("drop",))
            await asyncio.sleep(min(10, 0.25 * 2 ** min(retry, 6)) * random.uniform(0.5, 1))
            retry += 1

    def _hello(self, msg):
        self.id, self._token, self.remembered, self._limit = msg[1:5]
        self._max = int(self._token.partition("-")[2] or 0)
        if not self.remembered:
            self._received = 1
        self._fire(("join",))  # first, so handlers can rejoin rooms before queued messages go out
        for raw in self._waiting:
            self._writes.put_nowait(raw)
        self._waiting = []
        for item in self._outbox.values():
            item[1] = 0
        self._online.set()

    def _receive(self, msg):
        kind = msg[0]
        if isinstance(kind, str):
            self._fire(kind, msg[1], ack_id=msg[2] if len(msg) > 2 else None)
        elif kind == 1:
            future = self._acks.get(msg[1])
            if future and not future.done():
                future.set_result(msg[2] if len(msg) > 2 else None)
        elif kind == 8:
            future = self._acks.get(msg[1])
            if future and not future.done():
                future.set_exception(RuntimeError(msg[2]))
        elif kind == 2:
            self._fire(("direct",), {"from": msg[1], "data": msg[2]})
        elif kind == 5:
            self._saved(*msg[1:])
        elif kind == 6 and msg[1] in self._outbox:
            future = self._outbox.pop(msg[1])[2]
            if not future.done():
                if msg[2] is None:
                    future.set_exception(PermissionError("refused"))
                else:
                    future.set_result(msg[2])

    def _sync(self, stream):
        s = self._streams[stream]
        s["syncing"] = True
        self._writes.put_nowait(_encode([5, stream, s["last"]]))

    def _saved(self, stream, prev, rows=(), more=False):
        s = self._streams.get(stream)
        if s is None:
            return
        if prev is None:
            del self._streams[stream]
            return self._fire(("refused",), stream)
        if rows:
            s["seen"] = max(s["seen"], rows[-1][0])
        if prev > s["last"]:  # something is missing
            if not s["syncing"]:
                self._sync(stream)
            return
        for seq, data in rows:
            if seq > s["last"]:
                s["last"] = seq
                self._call(s["fn"], (data, seq))
        if stream not in self._streams:
            return
        if more or s["last"] < s["seen"]:
            self._sync(stream)
        else:
            s["syncing"] = False

    async def _write(self):
        while True:
            try:
                await self._ws.send(await self._writes.get())
            except (*_NETWORK_ERRORS, RuntimeError):  # RuntimeError: the threads are already gone
                return await self._ws.close()  # makes _run reconnect

    async def _resync(self):
        while True:
            for stream in list(self._streams):
                self._sync(stream)
            await asyncio.sleep(RESYNC_EVERY)

    async def _pump(self):
        """Sends unsaved messages one at a time, at no more than half the server's rate limit."""
        while True:
            for item in list(self._outbox.values()):
                # The server would hang up, and again after every reconnect.
                if self._max and len(item[0].encode()) > self._max and not item[2].done():
                    item[2].set_exception(ValueError(f"too large: the server allows {self._max} bytes"))
            now = asyncio.get_running_loop().time()
            due = next((m for m in self._outbox.values() if not m[2].done() and (not m[1] or now - m[1] > RETRY_PUBLISH)), None)
            if due:
                due[1] = now
                self._writes.put_nowait(due[0])
                await asyncio.sleep(2 / self._limit)
            else:
                self._more.clear()
                try:
                    await asyncio.wait_for(self._more.wait(), 1)
                except asyncio.TimeoutError:
                    pass


join = Archilles  # me = join("wss://example.com")
