"""Delta-state CRDT replica for digital-twin state.

Twin state is derived from per-node append-only operation logs:
  - "tel": telemetry reading (G-Set element, identified by (node, seq))
  - "set": LWW-register write to a named twin property
  - "inc": G-Counter increment to a named counter

A version vector (per-node contiguous max seq, single writer per node) drives
delta synchronization: on (re)connect, replicas exchange vectors and ship only
the missing log suffixes, then stream live entries. Log entries are immutable
facts; applying them is idempotent and commutative, so drops, duplicates, and
reordering across reconnects cannot corrupt state.

Roles: cloud (listens) and edge (dials through toxiproxy, reconnects forever).
Workload writes arrive on the local admin port; an "ack" means the entry is in
the local log — the CRDT availability model.
"""
import argparse
import json
import os
import socket
import threading
import time

import psutil

from common import Framed, Lww, admin_server


class Replica:
    """Single-node CRDT replica holding derived twin state and its logs.

    logs maps node -> list of entries, seq-ordered and contiguous. props maps
    key -> (value, ts) for LWW-register writes. counters maps key -> {node:
    amount} for G-Counter increments. peers holds the live Framed connections
    currently syncing with this replica.
    """

    def __init__(self, node: str, log_path: str):
        self.node = node
        self.log_path = log_path
        self.lock = threading.RLock()
        self.logs = {}
        self.props = {}
        self.counters = {}
        self.tel_count = 0
        self.bytes_out = 0
        self.bytes_in = 0
        self.peers = []
        self.log_file = None
        self._load()
        self.log_file = open(self.log_path, "a", buffering=1)

    # ---- state derivation ----

    def _apply(self, e):
        if e["k"] == "tel":
            self.tel_count += 1
        elif e["k"] == "set":
            cur = self.props.get(e["key"])
            if cur is None or Lww.newer(e["ts"], cur[1]):
                self.props[e["key"]] = (e["val"], e["ts"])
        elif e["k"] == "inc":
            slots = self.counters.setdefault(e["key"], {})
            slots[e["n"]] = slots.get(e["n"], 0) + e["amt"]

    def _load(self):
        if not os.path.exists(self.log_path):
            return
        with open(self.log_path) as f:
            for line in f:
                line = line.strip()
                if line:
                    self.ingest(json.loads(line), persist=False)

    def vv(self):
        return {n: log[-1]["s"] for n, log in self.logs.items() if log}

    def ingest(self, e, persist=True) -> bool:
        """Append entry to its node log if it is the next seq; returns True if new.

        Returns False for a duplicate (seq already applied) and also for a
        seq ahead of the expected one. That gap case should be unreachable
        given single-writer, in-order log shipping; if it occurs, the entry
        is dropped and the next version-vector exchange re-requests the
        missing suffix.
        """
        with self.lock:
            log = self.logs.setdefault(e["n"], [])
            expect = (log[-1]["s"] + 1) if log else 1
            if e["s"] < expect:
                return False
            if e["s"] > expect:
                return False
            log.append(e)
            self._apply(e)
            if persist and self.log_file:
                self.log_file.write(json.dumps(e, separators=(",", ":")) + "\n")
            return True

    # ---- local writes (from workload via admin port) ----

    def local_write(self, kind, **kw):
        with self.lock:
            log = self.logs.setdefault(self.node, [])
            e = {"n": self.node, "s": (log[-1]["s"] + 1) if log else 1, "k": kind, **kw}
            self.ingest(e)
            peers = list(self.peers)
        for p in peers:
            try:
                p.send({"t": "e", "e": e})
            except OSError:
                pass
        return e

    # ---- sync protocol ----

    def missing_for(self, peer_vv):
        with self.lock:
            out = []
            for n, log in self.logs.items():
                have = peer_vv.get(n, 0)
                out.extend(e for e in log if e["s"] > have)
            return out

    def run_session(self, framed: Framed):
        framed.send({"t": "vv", "vv": self.vv()})
        msg = framed.recv()
        if msg is None or msg.get("t") != "vv":
            return
        delta = self.missing_for(msg["vv"])
        for i in range(0, len(delta), 500):
            framed.send({"t": "d", "es": delta[i : i + 500]})
        framed.send({"t": "dend"})
        with self.lock:
            self.peers.append(framed)
        try:
            while True:
                m = framed.recv()
                if m is None:
                    return
                if m["t"] == "e":
                    self.ingest(m["e"])
                elif m["t"] == "d":
                    for e in m["es"]:
                        self.ingest(e)
        finally:
            with self.lock:
                if framed in self.peers:
                    self.peers.remove(framed)
                self.bytes_out += framed.bytes_out
                self.bytes_in += framed.bytes_in

    # ---- digest for the harness ----

    def digest(self):
        with self.lock:
            live_out = sum(p.bytes_out for p in self.peers)
            live_in = sum(p.bytes_in for p in self.peers)
            return {
                "vv": self.vv(),
                "props": {k: v[0] for k, v in sorted(self.props.items())},
                "counters": {k: sum(s.values()) for k, s in sorted(self.counters.items())},
                "tel_count": self.tel_count,
                "bytes_out": self.bytes_out + live_out,
                "bytes_in": self.bytes_in + live_in,
                "rss": psutil.Process().memory_info().rss,
                "connected": bool(self.peers),
            }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--role", choices=["cloud", "edge"], required=True)
    ap.add_argument("--node", required=True)
    ap.add_argument("--listen", type=int, default=7001)
    ap.add_argument("--dial", default="127.0.0.1:27001")
    ap.add_argument("--admin", type=int, required=True)
    ap.add_argument("--admin-bind", default="127.0.0.1")
    ap.add_argument("--log", required=True)
    args = ap.parse_args()

    rep = Replica(args.node, args.log)

    def handle(req):
        if req["cmd"] == "digest":
            return rep.digest()
        if req["cmd"] == "write":
            if req["kind"] == "set":
                e = rep.local_write("set", key=req["key"], val=req["val"], ts=Lww.stamp(rep.node))
            elif req["kind"] == "inc":
                e = rep.local_write("inc", key=req["key"], amt=req["amt"])
            else:
                e = rep.local_write("tel", p=req["p"])
            return {"ok": True, "seq": e["s"]}
        return {"err": "unknown"}

    admin_server(args.admin, handle, bind=args.admin_bind)

    if args.role == "cloud":
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("127.0.0.1", args.listen))
        srv.listen(4)
        while True:
            conn, _ = srv.accept()
            threading.Thread(target=rep.run_session, args=(Framed(conn),), daemon=True).start()
    else:
        host, port = args.dial.split(":")
        while True:
            try:
                s = socket.create_connection((host, int(port)), timeout=3)
                s.settimeout(None)
                rep.run_session(Framed(s))
            except OSError:
                pass
            time.sleep(0.5)


if __name__ == "__main__":
    main()
