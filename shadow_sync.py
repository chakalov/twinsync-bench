"""Shadow-pattern reference implementation (cloud DT platform baseline).

Emulates the documented synchronization semantics of the AWS Greengrass shadow
manager and Azure IoT Edge store-and-forward, without the surrounding cloud:

  - Twin state is a shadow document with `desired` and `reported` sections.
    Field-level merge; on a same-field conflict after offline divergence the
    winner is fixed by section: desired -> cloud wins, reported -> device wins
    (the losing side's concurrent update is overwritten, not merged).
  - Telemetry uses an edge store-and-forward queue bounded by max length and a
    message TTL; expired or overflowed messages are dropped silently after the
    producing application has already received its local ack.

Cloud role listens; edge role dials through toxiproxy and reconnects forever.
"""
import argparse
import collections
import socket
import threading
import time

import psutil

from common import Framed, admin_server, now_ms


class ShadowNode:
    """Shadow-pattern node holding the shared doc and the edge telemetry queue.

    role is "cloud" or "edge". doc maps section -> field -> value. queue
    holds (payload, enqueue_ms) pairs awaiting shipment. tel_received counts
    telemetry accepted on the cloud side. peer is the live Framed connection,
    or None while disconnected.
    """

    def __init__(self, role: str, ttl_s: float, qmax: int):
        self.role = role
        self.ttl_ms = int(ttl_s * 1000)
        self.qmax = qmax
        self.lock = threading.RLock()
        self.doc = {"desired": {}, "reported": {}}
        self.dirty = {"desired": set(), "reported": set()}
        self.queue = collections.deque()
        self.tel_received = 0
        self.tel_dropped_overflow = 0
        self.tel_dropped_expired = 0
        self.bytes_out = 0
        self.bytes_in = 0
        self.peer = None

    # ---- local writes ----

    def write_field(self, section, field, val):
        with self.lock:
            self.doc[section][field] = val
            self.dirty[section].add(field)
            peer = self.peer
        if peer:
            try:
                peer.send({"t": "w", "sec": section, "f": field, "v": val})
                with self.lock:
                    self.dirty[section].discard(field)
            except OSError:
                pass
        return True

    def enqueue_tel(self, payload) -> bool:
        """Queue a telemetry payload; always returns True.

        The return value is the local ack: the producing application
        believes the write succeeded once this call returns, regardless of
        whether the payload is later dropped by overflow or TTL expiry.
        """
        with self.lock:
            if len(self.queue) >= self.qmax:
                self.queue.popleft()
                self.tel_dropped_overflow += 1
            self.queue.append((payload, now_ms()))
        return True

    def _expire(self):
        with self.lock:
            cutoff = now_ms() - self.ttl_ms
            while self.queue and self.queue[0][1] < cutoff:
                self.queue.popleft()
                self.tel_dropped_expired += 1

    # ---- reconciliation on (re)connect ----

    def reconcile_as_cloud(self, edge_doc, edge_dirty):
        """Merge an edge's doc and dirty sets into the cloud doc on reconnect.

        Edge sends its doc plus dirty sets; this replies with the fields the
        edge must adopt. Conflict rule is fixed by section: for "reported",
        device wins on any field the edge touched; for "desired", cloud wins
        on any field the cloud touched. Both sides clear dirty afterward.
        """
        with self.lock:
            apply_to_edge = {"desired": {}, "reported": {}}
            for f in edge_dirty["reported"]:
                self.doc["reported"][f] = edge_doc["reported"].get(f)
            for f in self.dirty["reported"] - set(edge_dirty["reported"]):
                apply_to_edge["reported"][f] = self.doc["reported"].get(f)
            for f in self.dirty["desired"]:
                apply_to_edge["desired"][f] = self.doc["desired"].get(f)
            for f in set(edge_dirty["desired"]) - self.dirty["desired"]:
                self.doc["desired"][f] = edge_doc["desired"].get(f)
            self.dirty = {"desired": set(), "reported": set()}
            return apply_to_edge

    def adopt(self, apply_doc):
        with self.lock:
            for sec in ("desired", "reported"):
                for f, v in apply_doc[sec].items():
                    self.doc[sec][f] = v
                    self.dirty[sec].discard(f)

    # ---- session loops ----

    def run_cloud_session(self, framed: Framed):
        try:
            hello = framed.recv()
            if hello is None or hello.get("t") != "sync":
                return
            dirty = {s: set(v) for s, v in hello["dirty"].items()}
            framed.send({"t": "syncr", "apply": self.reconcile_as_cloud(hello["doc"], dirty)})
            with self.lock:
                self.peer = framed
            while True:
                m = framed.recv()
                if m is None:
                    return
                if m["t"] == "w":
                    with self.lock:
                        self.doc[m["sec"]][m["f"]] = m["v"]
                elif m["t"] == "tel":
                    with self.lock:
                        self.tel_received += len(m["ps"])
                    framed.send({"t": "tack", "n": len(m["ps"])})
        finally:
            with self.lock:
                if self.peer is framed:
                    self.peer = None
                self.bytes_out += framed.bytes_out
                self.bytes_in += framed.bytes_in

    def run_edge_session(self, framed: Framed):
        """Run one edge-side session: sync doc, then drain the telemetry queue.

        A background reader thread applies live desired-writes pushed by the
        cloud and accumulates telemetry acks into self._acked. The main loop
        ships queued telemetry in batches of up to 200 and waits up to 5s for
        the reader to report the batch acked before popping it from the
        queue; an ack timeout is treated as a link failure and ends the
        session.
        """
        try:
            with self.lock:
                doc = {s: dict(v) for s, v in self.doc.items()}
                dirty = {s: sorted(v) for s, v in self.dirty.items()}
            framed.send({"t": "sync", "doc": doc, "dirty": dirty})
            r = framed.recv()
            if r is None or r.get("t") != "syncr":
                return
            self.adopt(r["apply"])
            with self.lock:
                self.dirty = {"desired": set(), "reported": set()}
                self.peer = framed
            def reader():
                try:
                    while True:
                        m = framed.recv()
                        if m is None:
                            return
                        if m["t"] == "w":
                            with self.lock:
                                self.doc[m["sec"]][m["f"]] = m["v"]
                        elif m["t"] == "tack":
                            with self.lock:
                                self._acked += m["n"]
                except OSError:
                    return

            self._acked = 0
            threading.Thread(target=reader, daemon=True).start()
            while True:
                self._expire()
                with self.lock:
                    batch = [p for p, _ in list(self.queue)[:200]]
                if batch:
                    sent_upto = len(batch)
                    framed.send({"t": "tel", "ps": batch})
                    deadline = time.time() + 5
                    while time.time() < deadline:
                        with self.lock:
                            if self._acked >= sent_upto:
                                self._acked -= sent_upto
                                for _ in range(sent_upto):
                                    self.queue.popleft()
                                break
                        time.sleep(0.01)
                    else:
                        return
                else:
                    time.sleep(0.05)
        finally:
            with self.lock:
                if self.peer is framed:
                    self.peer = None
                self.bytes_out += framed.bytes_out
                self.bytes_in += framed.bytes_in

    def digest(self):
        with self.lock:
            live = self.peer
            return {
                "doc": {s: dict(sorted(v.items())) for s, v in self.doc.items()},
                "tel_received": self.tel_received,
                "queue_len": len(self.queue),
                "dropped_overflow": self.tel_dropped_overflow,
                "dropped_expired": self.tel_dropped_expired,
                "bytes_out": self.bytes_out + (live.bytes_out if live else 0),
                "bytes_in": self.bytes_in + (live.bytes_in if live else 0),
                "rss": psutil.Process().memory_info().rss,
                "connected": live is not None,
            }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--role", choices=["cloud", "edge"], required=True)
    ap.add_argument("--listen", type=int, default=7002)
    ap.add_argument("--dial", default="127.0.0.1:27002")
    ap.add_argument("--admin", type=int, required=True)
    ap.add_argument("--admin-bind", default="127.0.0.1")
    ap.add_argument("--ttl", type=float, default=60.0, help="telemetry TTL seconds")
    ap.add_argument("--qmax", type=int, default=100000)
    args = ap.parse_args()

    node = ShadowNode(args.role, args.ttl, args.qmax)

    def handle(req):
        if req["cmd"] == "digest":
            return node.digest()
        if req["cmd"] == "write":
            if req["kind"] == "tel":
                node.enqueue_tel(req["p"])
            else:
                node.write_field(req["sec"], req["field"], req["val"])
            return {"ok": True}
        return {"err": "unknown"}

    admin_server(args.admin, handle, bind=args.admin_bind)

    if args.role == "cloud":
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", args.listen))
        srv.listen(4)
        while True:
            conn, _ = srv.accept()
            threading.Thread(target=node.run_cloud_session, args=(Framed(conn),), daemon=True).start()
    else:
        host, port = args.dial.split(":")
        while True:
            try:
                s = socket.create_connection((host, int(port)), timeout=3)
                s.settimeout(None)
                node.run_edge_session(Framed(s))
            except OSError:
                pass
            time.sleep(0.5)


if __name__ == "__main__":
    main()
