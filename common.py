"""Shared helpers for the DT-sync benchmark: framing, clocks, durability, admin."""
import json
import os
import socket
import struct
import threading
import time


def now_ms() -> int:
    return int(time.time() * 1000)


class Lww:
    """Timestamp for last-writer-wins registers: (wall_ns, node_id) tuple order."""

    @staticmethod
    def stamp(node: str):
        return [time.time_ns(), node]

    @staticmethod
    def newer(a, b) -> bool:
        return (a[0], a[1]) > (b[0], b[1])


class Framed:
    """Length-prefixed JSON messages over a socket, with byte accounting."""

    def __init__(self, sock: socket.socket):
        self.sock = sock
        self.bytes_out = 0
        self.bytes_in = 0
        self._wlock = threading.Lock()

    def send(self, obj) -> None:
        data = json.dumps(obj, separators=(",", ":")).encode()
        frame = struct.pack(">I", len(data)) + data
        with self._wlock:
            self.sock.sendall(frame)
            self.bytes_out += len(frame)

    def recv(self):
        hdr = self._recv_exact(4)
        if hdr is None:
            return None
        (n,) = struct.unpack(">I", hdr)
        data = self._recv_exact(n)
        if data is None:
            return None
        self.bytes_in += 4 + n
        return json.loads(data)

    def _recv_exact(self, n: int):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                return None
            buf += chunk
        return buf


class UpdateLog:
    """Append-only binary update log: 4-byte big-endian length prefix per record.

    Crash durability for the Yjs-based replicas. Usage order matters:
    replay(apply) streams stored records, open() switches to unbuffered append —
    and callers must attach their doc observer only AFTER open(), so replayed
    updates are not appended back into the log. A partial trailing record
    (crash mid-write) ends the replay silently."""

    def __init__(self, path: str):
        self.path = path
        self._f = None

    def replay(self, apply) -> None:
        if not os.path.exists(self.path):
            return
        with open(self.path, "rb") as f:
            while True:
                hdr = f.read(4)
                if len(hdr) < 4:
                    break
                (n,) = struct.unpack(">I", hdr)
                record = f.read(n)
                if len(record) < n:
                    break
                apply(record)

    def open(self) -> None:
        self._f = open(self.path, "ab", buffering=0)

    def append(self, record: bytes) -> None:
        self._f.write(struct.pack(">I", len(record)) + record)


def admin_server(port: int, handler, bind: str = "127.0.0.1"):
    """Tiny admin endpoint: JSON request/reply pairs, many per connection.
    Bind 0.0.0.0 (--admin-bind) in two-host mode so the orchestrator can
    reach it over the LAN."""

    def serve_conn(conn):
        try:
            f = Framed(conn)
            while True:
                req = f.recv()
                if req is None:
                    return
                f.send(handler(req))
        except OSError:
            pass
        finally:
            conn.close()

    def serve():
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((bind, port))
        srv.listen(8)
        while True:
            conn, _ = srv.accept()
            threading.Thread(target=serve_conn, args=(conn,), daemon=True).start()

    t = threading.Thread(target=serve, daemon=True)
    t.start()
    return t


def admin_query(port: int, req, timeout=3.0, host: str = "127.0.0.1"):
    s = socket.create_connection((host, port), timeout=timeout)
    try:
        f = Framed(s)
        f.send(req)
        return f.recv()
    finally:
        s.close()


class AdminClient:
    """Persistent admin connection: one TCP handshake per run, not per write —
    keeps the workload driver's rate stable over a real (WiFi) network hop."""

    def __init__(self, host: str, port: int, timeout=3.0):
        self.host, self.port, self.timeout = host, port, timeout
        self._framed = None
        self._lock = threading.Lock()

    def _connect(self):
        s = socket.create_connection((self.host, self.port), timeout=self.timeout)
        s.settimeout(self.timeout)
        self._framed = Framed(s)

    def query(self, req):
        with self._lock:
            try:
                if self._framed is None:
                    self._connect()
                self._framed.send(req)
                return self._framed.recv()
            except OSError:
                try:
                    if self._framed:
                        self._framed.sock.close()
                except OSError:
                    pass
                self._framed = None
                return None

    def close(self):
        with self._lock:
            if self._framed:
                try:
                    self._framed.sock.close()
                except OSError:
                    pass
                self._framed = None
