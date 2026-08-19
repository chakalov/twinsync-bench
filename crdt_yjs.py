"""Yjs-based CRDT twin replica using pycrdt (production CRDT engine).

Cloud role runs the stock pycrdt.websocket.WebsocketServer (the y-websocket
protocol server used by JupyterLab et al.). Edge role is a thin y-websocket
client built on pycrdt's own sync helpers: SYNC_STEP1/STEP2 handshake on
(re)connect ships exactly the missing updates in both directions, then live
updates stream incrementally — the delta-sync behavior under test.

Twin model inside one Doc:
  - "tel":     Array, append-only telemetry (single writer: edge)
  - "props":   Map, twin properties (Yjs LWW map semantics on conflict)
  - "counter": Map, G-Counter as per-node slots (edge increments counter["edge"],
               cloud increments counter["cloud"]; digest reports the sum)

Durability: every applied update (local or remote) is appended, length-prefixed,
to an update log; on start the log is replayed. A SIGKILL therefore loses no
acknowledged writes (S3).
"""
import argparse
import asyncio
import hashlib
import threading

import psutil
import websockets
from pycrdt import Array, Doc, Map, YMessageType, create_sync_message, handle_sync_message

from common import UpdateLog, admin_server


class YjsReplica:
    """Edge-role in-process replica: owns the local Yjs doc, the durability
    log, and the y-websocket client loop.

    `_out_queue` is created inside the asyncio loop (see `client()`), not at
    construction time, since it must be bound to that loop; it holds
    local-origin updates awaiting delivery to the peer.
    """

    def __init__(self, node: str, log_path: str):
        self.node = node
        self.doc = Doc()
        self.tel = self.doc.get("tel", type=Array)
        self.props = self.doc.get("props", type=Map)
        self.counter = self.doc.get("counter", type=Map)
        self.connected = threading.Event()
        self.loop = None
        self._applying = False
        self._out_queue = None
        self._log = UpdateLog(log_path)
        self._log.replay(self.doc.apply_update)
        self._log.open()
        self.doc.observe(self._on_update)

    def _on_update(self, event):
        """Every applied update (local or remote) is appended to the log;
        only local-origin ones are queued for the peer, since a
        remote-origin update would otherwise be echoed straight back."""
        update = event.update
        self._log.append(update)
        if not self._applying and self._out_queue is not None:
            self._out_queue.put_nowait(update)

    def apply_remote(self, update: bytes):
        self._applying = True
        try:
            self.doc.apply_update(update)
        finally:
            self._applying = False

    # ---- edge client loop (y-websocket protocol) ----

    async def client(self, url: str):
        """Edge-side y-websocket client: reconnect loop against `url`. On
        connect, sends SYNC_STEP1 (create_sync_message) to start the
        handshake, then streams local updates via a sender task while
        applying incoming sync frames; non-SYNC frames (e.g. awareness) are
        ignored. Reconnects after a short delay on any socket error."""
        self.loop = asyncio.get_running_loop()
        while True:
            try:
                async with websockets.connect(url, max_size=None) as ws:
                    self._out_queue = asyncio.Queue()
                    await ws.send(create_sync_message(self.doc))
                    self.connected.set()

                    async def sender():
                        from pycrdt._sync import create_update_message
                        while True:
                            update = await self._out_queue.get()
                            await ws.send(bytes([YMessageType.SYNC]) + create_update_message(update)[1:])

                    send_task = asyncio.ensure_future(sender())
                    try:
                        async for raw in ws:
                            if not raw or raw[0] != YMessageType.SYNC:
                                continue
                            self._applying = True
                            try:
                                reply = handle_sync_message(raw[1:], self.doc)
                            finally:
                                self._applying = False
                            if reply is not None:
                                await ws.send(reply)
                    finally:
                        send_task.cancel()
            except (OSError, websockets.WebSocketException):
                pass
            finally:
                self.connected.clear()
                self._out_queue = None
            await asyncio.sleep(0.5)

    # ---- workload interface ----

    def write(self, req):
        async def do():
            if req["kind"] == "tel":
                self.tel.append(req["p"])
            elif req["kind"] == "set":
                self.props[req["key"]] = req["val"]
            else:
                cur = self.counter.get(self.node) or 0
                self.counter[self.node] = cur + req["amt"]
            return True

        fut = asyncio.run_coroutine_threadsafe(do(), self.loop)
        return fut.result(timeout=2)

    def digest(self):
        """Snapshot of replica state for the admin probe. bytes_out/bytes_in
        are always 0 here: WAN bytes are measured at the byte-counting
        relay, not in the replica."""
        async def do():
            sv = self.doc.get_state()
            return {
                "sv": hashlib.sha256(sv).hexdigest()[:16],
                "props": dict(sorted((k, self.props[k]) for k in self.props.keys())),
                "counters": {"events": sum((self.counter.get(k) or 0) for k in self.counter.keys())},
                "tel_count": len(self.tel),
                "connected": self.connected.is_set(),
                "rss": psutil.Process().memory_info().rss,
                "bytes_out": 0, "bytes_in": 0,
            }

        fut = asyncio.run_coroutine_threadsafe(do(), self.loop)
        return fut.result(timeout=2)


# ---- cloud role: stock pycrdt WebsocketServer + digest over the room doc ----

class _WsAdapter:
    """Adapts a `websockets` server connection to the interface WebsocketServer expects."""

    def __init__(self, ws):
        self._ws = ws
        self.path = ws.request.path

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return await self._ws.recv()
        except websockets.ConnectionClosed:
            raise StopAsyncIteration

    async def send(self, message):
        await self._ws.send(message)

    async def recv(self):
        return await self._ws.recv()


async def run_cloud(listen_port: int, admin_port: int, admin_bind: str, log_path: str):
    from pycrdt.websocket import WebsocketServer

    loop = asyncio.get_running_loop()
    conn_count = [0]

    async with WebsocketServer(auto_clean_rooms=False) as server:
        room = await server.get_room("/twin")
        doc = room.ydoc
        tel = doc.get("tel", type=Array)
        props = doc.get("props", type=Map)
        counter = doc.get("counter", type=Map)

        def digest():
            async def do():
                sv = doc.get_state()
                return {
                    "sv": hashlib.sha256(sv).hexdigest()[:16],
                    "props": dict(sorted((k, props[k]) for k in props.keys())),
                    "counters": {"events": sum((counter.get(k) or 0) for k in counter.keys())},
                    "tel_count": len(tel),
                    "connected": conn_count[0] > 0,
                    "rss": psutil.Process().memory_info().rss,
                    "bytes_out": 0, "bytes_in": 0,
                }

            return asyncio.run_coroutine_threadsafe(do(), loop).result(timeout=2)

        def write(req):
            async def do():
                if req["kind"] == "set":
                    props[req["key"]] = req["val"]
                elif req["kind"] == "inc":
                    cur = counter.get("cloud") or 0
                    counter["cloud"] = cur + req["amt"]
                return True

            return asyncio.run_coroutine_threadsafe(do(), loop).result(timeout=2)

        def handle(req):
            if req["cmd"] == "digest":
                return digest()
            if req["cmd"] == "write":
                return {"ok": write(req)}
            return {"err": "unknown"}

        admin_server(admin_port, handle, bind=admin_bind)

        async def serve_conn(ws):
            conn_count[0] += 1
            try:
                await server.serve(_WsAdapter(ws))
            finally:
                conn_count[0] -= 1

        async with websockets.serve(serve_conn, "127.0.0.1", listen_port, max_size=None):
            await asyncio.Future()


def run_edge(dial: str, admin_port: int, admin_bind: str, log_path: str):
    rep = YjsReplica("edge", log_path)

    def handle(req):
        if req["cmd"] == "digest":
            try:
                return rep.digest()
            except Exception:
                return None
        if req["cmd"] == "write":
            try:
                return {"ok": rep.write(req)}
            except Exception:
                return {"ok": False}
        return {"err": "unknown"}

    async def main():
        rep.loop = asyncio.get_running_loop()
        admin_server(admin_port, handle, bind=admin_bind)
        await rep.client(dial)

    asyncio.run(main())


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--role", choices=["cloud", "edge"], required=True)
    ap.add_argument("--listen", type=int, default=7001)
    ap.add_argument("--dial", default="ws://127.0.0.1:27011/twin")
    ap.add_argument("--admin", type=int, required=True)
    ap.add_argument("--admin-bind", default="127.0.0.1")
    ap.add_argument("--log", required=True)
    args = ap.parse_args()
    if args.role == "cloud":
        asyncio.run(run_cloud(args.listen, args.admin, args.admin_bind, args.log))
    else:
        run_edge(args.dial, args.admin, args.admin_bind, args.log)
