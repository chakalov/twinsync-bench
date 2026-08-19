"""Hybrid: Yjs CRDT state carried over the existing Mosquitto bridge.

The control condition for the paper — same broker, same bridge, same QoS as the
MQTT baselines; only the state layer changes from overwrite to merge. Telemetry,
properties, and the counter live inside one Yjs document (as in crdt_yjs.py);
MQTT topics carry only CRDT sync traffic:

  twinsync/e2c/up  edge-authored updates   (bridge direction: out)
  twinsync/c2e/up  cloud-authored updates  (bridge direction: in)
  twinsync/e2c/sv  edge state vector       (anti-entropy request, variant E)
  twinsync/c2e/sv  cloud state vector

Variant A (--anti-entropy 0): live update stream only. Convergence depends on
the broker queue never dropping an update — the op-based CRDT delivery
assumption (Shapiro et al.; Barreto et al.'s broker-log caveat). Expected to
break once the bridge queue cap is exceeded.

Variant E (--anti-entropy T): A plus periodic state-vector exchange. On
receiving the peer's SV, a replica publishes exactly the updates the peer lacks
(doc.get_update(sv)) on its own update topic. Convergence becomes independent
of broker retention; QoS 1 duplicate redelivery is absorbed by idempotent merge.

Two amplification controls (without them, SVs queued during a partition each
trigger a near-full, overlapping repair response after healing):
  - responder debounce: SV requests arriving within a short window are
    coalesced; only the newest is answered (a newer SV supersedes older ones);
  - requester suppression: the edge watches its local broker's
    $SYS/broker/connection/+/state; while the bridge is down, periodic SVs are
    suppressed, and on reconnect one fresh SV is sent after the peer update
    stream has been quiescent for a moment (drain first, then request).
The periodic SV remains as the correctness backstop; both controls are
bandwidth optimizations only.

Both roles are symmetric paho clients against their local broker; the WAN is
the bridge. Update log on disk (replayed on start) gives crash durability.
"""
import argparse
import hashlib
import json
import threading
import time

import paho.mqtt.client as mqtt
import psutil
from pycrdt import Array, Doc, Map

from common import UpdateLog, admin_server

EMPTY_UPDATE_LEN = 2  # pycrdt encodes "nothing missing" as two bytes


class Trace:
    """Opt-in repair tracing (--trace): one JSON event per line. Disabled by
    default, so the traced replica and the stock one run the same code path
    apart from an appended line per sync event."""

    def __init__(self, path=None):
        self._f = open(path, "a", buffering=1) if path else None

    def __call__(self, event, **kw):
        if self._f is not None:
            self._f.write(json.dumps({"t": round(time.time(), 3),
                                      "e": event, **kw}) + "\n")


class MqttYjsReplica:
    """One replica of the CRDT-over-MQTT hybrid (variants A and E): a Yjs doc
    synced with its peer over the existing Mosquitto bridge (see the module
    docstring for the protocol and the two amplification controls).

    `node` is "edge" or "cloud". `_pub` tallies outbound sync-message sizes
    (n/sum/max); the max matters because that is the size a broker's packet
    ceiling actually has to accommodate. `debounce_s`, `quiesce_s`,
    `_pending_sv`, and `bridge_up` implement the amplification controls:
    `_pending_sv` holds the newest unanswered peer state vector while a
    debounce timer is pending; `bridge_up` is tracked via the edge's local
    `$SYS` topic (assumed true on the cloud, which has no such signal).
    `_last_answered_sv` and `_same_sv_count` detect stuck repair: the same
    peer SV answered repeatedly means our diffs are not integrating (e.g.
    unmeetable deps after lossy drops), so after three repeats the replica
    falls back to publishing one full-state update instead of a diff.
    """

    def __init__(self, node: str, peer: str, broker_port: int, log_path: str,
                 anti_entropy_s: float, trace_path: str = None):
        self.node = node
        self.peer = peer
        self.ae = anti_entropy_s
        self.trace = Trace(trace_path)
        self._pub = {"n": 0, "sum": 0, "max": 0}
        self.lock = threading.RLock()
        self.doc = Doc()
        self.tel = self.doc.get("tel", type=Array)
        self.props = self.doc.get("props", type=Map)
        self.counter = self.doc.get("counter", type=Map)
        self._applying = False
        self._log = UpdateLog(log_path)
        self._log.replay(self.doc.apply_update)
        self._log.open()
        self.doc.observe(self._on_update)

        self.up_topic = f"twinsync/{node[0]}2{peer[0]}/up"
        self.sv_topic = f"twinsync/{node[0]}2{peer[0]}/sv"
        self.peer_up = f"twinsync/{peer[0]}2{node[0]}/up"
        self.peer_sv = f"twinsync/{peer[0]}2{node[0]}/sv"

        self.debounce_s = 0.5
        self.quiesce_s = 1.0
        self._pending_sv = None
        self._debounce_timer = None
        self.bridge_up = True
        self._last_peer_msg = 0.0
        self._sv_cooldown_until = 0.0
        self._last_answered_sv = None
        self._same_sv_count = 0

        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  protocol=mqtt.MQTTv311, client_id=f"twinsync-{node}")
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.on_publish = lambda c, u, mid, *a: self.trace("puback", mid=mid)
        self.client.on_disconnect = lambda c, u, *a: self.trace("disconnect", info=str(a))
        self.client.connect("127.0.0.1", broker_port, keepalive=15)
        self.client.loop_start()

        if self.ae > 0:
            threading.Thread(target=self._ae_loop, daemon=True).start()

    # ---- durability ----

    def _publish(self, topic, payload, qos=1):
        """Every outbound sync message goes through here, so the size
        distribution is measured rather than inferred."""
        self._pub["n"] += 1
        self._pub["sum"] += len(payload)
        if len(payload) > self._pub["max"]:
            self._pub["max"] = len(payload)
        return self.client.publish(topic, payload, qos=qos)

    def _on_update(self, event):
        """Local-origin updates are streamed to the peer through the
        bridge; remote-origin ones are only logged, not republished."""
        update = event.update
        self._log.append(update)
        if not self._applying:
            self._publish(self.up_topic, update, qos=1)

    # ---- MQTT plumbing ----

    def _on_connect(self, client, userdata, flags, rc, props=None):
        subs = [(self.peer_up, 1), (self.peer_sv, 1)]
        if self.node == "edge":
            subs.append(("$SYS/broker/connection/+/state", 0))
        client.subscribe(subs)
        if self.ae > 0:
            self._publish_sv()

    def _publish_sv(self):
        with self.lock:
            sv = self.doc.get_state()
        self._sv_cooldown_until = time.time() + 2.0
        info = self._publish(self.sv_topic, sv, qos=1)
        self.trace("sv_pub", bytes=len(sv), rc=int(info.rc), mid=info.mid)

    def _answer_pending_sv(self):
        """Answer the newest debounced peer state vector with a diff. After
        the same SV has been answered three times running (our diffs are
        not integrating on the peer), escalate to a full-state update
        instead of a targeted diff. Piggybacks our own SV on the reply so
        one round repairs both directions, unless a cooldown from a recent
        SV publish is still in effect (avoids SV ping-pong)."""
        with self.lock:
            self._debounce_timer = None
            sv = self._pending_sv
            self._pending_sv = None
            if sv is None:
                return
            if sv == self._last_answered_sv:
                self._same_sv_count += 1
            else:
                self._last_answered_sv = sv
                self._same_sv_count = 0
            t0 = time.time()
            if self._same_sv_count >= 3:
                self._same_sv_count = 0
                escalated = True
                diff = self.doc.get_update()
            else:
                escalated = False
                diff = self.doc.get_update(sv)
        self.trace("diff_calc", bytes=len(diff), escalated=escalated,
                   calc_s=round(time.time() - t0, 3))
        if len(diff) > EMPTY_UPDATE_LEN:
            info = self._publish(self.up_topic, diff, qos=1)
            self.trace("diff_pub", bytes=len(diff), rc=int(info.rc), mid=info.mid)
        if time.time() >= self._sv_cooldown_until:
            self._publish_sv()

    def _on_message(self, client, userdata, msg):
        """`$SYS/...` messages report bridge connection state on the edge's
        local broker as b"1"/b"0". Peer SVs are debounced: a queued burst
        of stale SVs is coalesced and only the newest is answered, since a
        newer SV supersedes older ones."""
        if msg.topic.startswith("$SYS/"):
            up = msg.payload == b"1"
            was_up = self.bridge_up
            self.bridge_up = up
            self.trace("bridge", up=up)
            if up and not was_up and self.ae > 0:
                threading.Thread(target=self._reconnect_sv, daemon=True).start()
            return
        with self.lock:
            self._last_peer_msg = time.time()
            if msg.topic == self.peer_up:
                self._applying = True
                try:
                    self.doc.apply_update(bytes(msg.payload))
                finally:
                    self._applying = False
                self.trace("peer_update", bytes=len(msg.payload),
                           tel=len(self.tel))
                return
            if msg.topic == self.peer_sv and self.ae > 0:
                self.trace("sv_recv", bytes=len(msg.payload))
                self._pending_sv = bytes(msg.payload)
                if self._debounce_timer is None:
                    self._debounce_timer = threading.Timer(self.debounce_s,
                                                           self._answer_pending_sv)
                    self._debounce_timer.daemon = True
                    self._debounce_timer.start()

    def _reconnect_sv(self):
        """Drain first, then request: wait until the peer update stream has
        been quiet for quiesce_s, then send one fresh SV. Gives up and
        sends anyway once the 30s deadline passes."""
        deadline = time.time() + 30
        while time.time() < deadline:
            if time.time() - self._last_peer_msg >= self.quiesce_s:
                self._publish_sv()
                return
            time.sleep(0.1)
        self._publish_sv()

    def _ae_loop(self):
        """Periodic state-vector publisher for variant E, suppressed while
        the bridge is down: queued SVs during a partition would only
        amplify the repair response after healing."""
        while True:
            time.sleep(self.ae)
            if not self.bridge_up:
                continue
            if time.time() < self._sv_cooldown_until:
                continue
            self._publish_sv()

    # ---- workload interface (same protocol as the other systems) ----

    def write(self, req):
        """The "inc" branch implements a G-Counter as per-node slots (cf.
        Lstate decomposition): each node only ever increments its own
        slot."""
        with self.lock:
            if req["kind"] == "tel":
                self.tel.append(req["p"])
            elif req["kind"] == "set":
                self.props[req["key"]] = req["val"]
            else:
                cur = self.counter.get(self.node) or 0
                self.counter[self.node] = cur + req["amt"]
        return True

    def digest(self):
        """bytes_out/bytes_in are always 0 here: WAN bytes are measured at
        the byteproxy, not in the replica."""
        with self.lock:
            return {
                "sv": hashlib.sha256(self.doc.get_state()).hexdigest()[:16],
                "props": dict(sorted((k, self.props[k]) for k in self.props.keys())),
                "counters": {"events": sum((self.counter.get(k) or 0)
                                           for k in self.counter.keys())},
                "tel_count": len(self.tel),
                "connected": self.client.is_connected(),
                "rss": psutil.Process().memory_info().rss,
                "bytes_out": 0, "bytes_in": 0,
                "sync_msgs": self._pub["n"],
                "sync_bytes_max": self._pub["max"],
                "sync_bytes_avg": round(self._pub["sum"] / self._pub["n"], 1)
                                  if self._pub["n"] else 0,
            }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--node", choices=["edge", "cloud"], required=True)
    ap.add_argument("--broker-port", type=int, required=True)
    ap.add_argument("--admin", type=int, required=True)
    ap.add_argument("--admin-bind", default="127.0.0.1")
    ap.add_argument("--log", required=True)
    ap.add_argument("--anti-entropy", type=float, default=0.0,
                    help="state-vector exchange period in seconds; 0 = variant A")
    ap.add_argument("--trace", default=None,
                    help="write per-event repair trace (JSONL) to this path")
    args = ap.parse_args()

    peer = "cloud" if args.node == "edge" else "edge"
    rep = MqttYjsReplica(args.node, peer, args.broker_port, args.log,
                         args.anti_entropy, args.trace)

    def handle(req):
        if req["cmd"] == "digest":
            return rep.digest()
        if req["cmd"] == "write":
            return {"ok": rep.write(req)}
        return {"err": "unknown"}

    admin_server(args.admin, handle, bind=args.admin_bind)
    threading.Event().wait()


if __name__ == "__main__":
    main()
