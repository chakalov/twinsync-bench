"""MQTT baseline endpoints (paho). The edge app talks only to the edge-site
Mosquitto; the cloud collector talks only to the cloud Mosquitto. Everything
between them is the Mosquitto bridge over the emulated WAN.

Ack semantics: a telemetry write is acked when the LOCAL edge broker accepts it
(QoS 1 PUBACK, or written to the socket for QoS 0) — the edge application's
view in a real deployment. Whether the bridge later delivers it is what the
benchmark measures.
"""
import argparse
import json
import random
import threading
import time

import paho.mqtt.client as mqtt
import psutil

from common import admin_server


def make_client(port: int, on_message=None, subs=None):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311)
    if on_message:
        c.on_message = on_message
    if subs:
        def on_connect(client, userdata, flags, rc, props=None):
            for t, q in subs:
                client.subscribe(t, q)
        c.on_connect = on_connect
    c.connect("127.0.0.1", port, keepalive=15)
    c.loop_start()
    return c


def run_edge(admin_port: int, admin_bind: str, qos: int,
             batch_size: int = 0, batch_jitter_ms: int = 0):
    """batch_size > 0 enables the 'hardened client' mode: telemetry is buffered
    locally and published as JSON-array batches with random jitter — the
    devil's-advocate configuration (see paper, Discussion). The local ack then
    means 'accepted into the client buffer', which is what a batching client
    library reports to its application."""
    state = {"tel_acked": 0, "twin": {}, "acked_seqs": set()}
    lock = threading.Lock()
    buffer = []

    def on_message(client, userdata, msg):
        with lock:
            state["twin"][msg.topic] = msg.payload.decode()

    client = make_client(1883, on_message, subs=[("twin/#", 1)])

    def flusher():
        """Runs on a 1s cadence. If the local broker is unavailable and the
        publish fails, the batch is put back at the front of the buffer so
        the next flush retries it instead of dropping it."""
        while True:
            time.sleep(1.0)
            with lock:
                batch, buffer[:] = buffer[:], []
            if not batch:
                continue
            if batch_jitter_ms:
                time.sleep(random.uniform(0, batch_jitter_ms / 1000))
            info = client.publish("telemetry/edge", json.dumps(batch), qos=qos)
            try:
                info.wait_for_publish(timeout=5)
                ok = info.is_published()
            except (ValueError, RuntimeError):
                ok = False
            if not ok:
                with lock:
                    buffer[:0] = batch

    if batch_size:
        threading.Thread(target=flusher, daemon=True).start()

    def handle(req):
        if req["cmd"] == "digest":
            with lock:
                return {
                    "tel_acked": state["tel_acked"],
                    "twin": dict(sorted(state["twin"].items())),
                    "rss": psutil.Process().memory_info().rss,
                    "connected": client.is_connected(),
                }
        if req["cmd"] == "seqs":
            with lock:
                return {"seqs": sorted(state["acked_seqs"])}
        if req["cmd"] == "write":
            if req["kind"] == "tel":
                if batch_size:
                    with lock:
                        buffer.append(req["p"])
                        state["tel_acked"] += 1
                        state["acked_seqs"].add(req["p"]["seq"])
                    return {"ok": True}
                info = client.publish("telemetry/edge", json.dumps(req["p"]), qos=qos)
                try:
                    info.wait_for_publish(timeout=2)
                    ok = info.is_published()
                except (ValueError, RuntimeError):
                    ok = False
                if ok:
                    with lock:
                        state["tel_acked"] += 1
                        state["acked_seqs"].add(req["p"]["seq"])
                return {"ok": ok}
            info = client.publish(f"twin/{req['sec']}/{req['field']}", json.dumps(req["val"]),
                                  qos=qos, retain=True)
            try:
                info.wait_for_publish(timeout=2)
            except (ValueError, RuntimeError):
                pass
            return {"ok": True}
        return {"err": "unknown"}

    admin_server(admin_port, handle, bind=admin_bind)
    threading.Event().wait()


def run_cloud(admin_port: int, admin_bind: str):
    state = {"tel_seqs": set(), "twin": {}}
    lock = threading.Lock()

    def on_message(client, userdata, msg):
        with lock:
            if msg.topic.startswith("telemetry/"):
                try:
                    payload = json.loads(msg.payload)
                    items = payload if isinstance(payload, list) else [payload]
                    for p in items:
                        state["tel_seqs"].add(p["seq"])
                except (ValueError, KeyError, TypeError):
                    pass
            else:
                state["twin"][msg.topic] = msg.payload.decode()

    client = make_client(1884, on_message, subs=[("telemetry/#", 1), ("twin/#", 1)])

    def handle(req):
        """Admin "write" is always a cloud-side operator twin write, published
        at QoS 1 with retain. Telemetry is never injected through this admin
        channel; it reaches the cloud only via the broker (telemetry/#)."""
        if req["cmd"] == "digest":
            with lock:
                return {
                    "tel_received": len(state["tel_seqs"]),
                    "twin": dict(sorted(state["twin"].items())),
                    "rss": psutil.Process().memory_info().rss,
                    "connected": client.is_connected(),
                }
        if req["cmd"] == "seqs":
            with lock:
                return {"seqs": sorted(state["tel_seqs"])}
        if req["cmd"] == "write":
            client.publish(f"twin/{req['sec']}/{req['field']}", json.dumps(req["val"]),
                           qos=1, retain=True)
            return {"ok": True}
        return {"err": "unknown"}

    admin_server(admin_port, handle, bind=admin_bind)
    threading.Event().wait()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--role", choices=["edge", "cloud"], required=True)
    ap.add_argument("--admin", type=int, required=True)
    ap.add_argument("--admin-bind", default="127.0.0.1")
    ap.add_argument("--qos", type=int, default=1)
    ap.add_argument("--batch-size", type=int, default=0)
    ap.add_argument("--batch-jitter-ms", type=int, default=0)
    args = ap.parse_args()
    if args.role == "edge":
        run_edge(args.admin, args.admin_bind, args.qos, args.batch_size, args.batch_jitter_ms)
    else:
        run_cloud(args.admin, args.admin_bind)
