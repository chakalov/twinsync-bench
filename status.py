"""One-line live status of a running benchmark cell — safe to run while a run is
in progress (read-only queries against the admin ports and toxiproxy).

Usage:  [EDGE_HOST=192.168.0.207] .venv/bin/python status.py [--watch]
"""
import os
import sys
import time

import requests

from common import admin_query
from config import ADMIN, TOXI_API

EDGE_HOST = os.environ.get("EDGE_HOST", "127.0.0.1")

# (label, cloud admin port, edge admin port)
PROBES = [
    ("crdt",   ADMIN["yjs_cloud"],    ADMIN["yjs_edge"]),
    ("mqcrdt", ADMIN["mqcrdt_cloud"], ADMIN["mqcrdt_edge"]),
    ("shadow", ADMIN["shadow_cloud"], ADMIN["shadow_edge"]),
    ("mqtt",   ADMIN["mqtt_cloud"],   ADMIN["mqtt_edge"]),
    ("proto",  ADMIN["crdt_cloud"],   ADMIN["crdt_edge"]),
]


def q(host, port):
    try:
        return admin_query(port, {"cmd": "digest"}, timeout=1.5, host=host)
    except OSError:
        return None


def links():
    try:
        r = requests.get(f"{TOXI_API}/proxies", timeout=1)
        return {n: ("UP" if p["enabled"] else "CUT") for n, p in r.json().items()}
    except Exception:
        return {}


def tel(d):
    if d is None:
        return None
    return d.get("tel_count", d.get("tel_received", d.get("tel_acked")))


def snapshot():
    parts = []
    for label, cport, eport in PROBES:
        dc, de = q("127.0.0.1", cport), q(EDGE_HOST, eport)
        if dc is None and de is None:
            continue
        parts.append(f"{label}: edge={tel(de)} cloud={tel(dc)}"
                     f" conn={'y' if (de or {}).get('connected') else 'n'}")
    lk = links()
    if lk:
        parts.append("wan[" + " ".join(f"{n.split('-')[0]}:{s}" for n, s in lk.items()) + "]")
    return " | ".join(parts) if parts else "no active systems"


if __name__ == "__main__":
    if "--watch" in sys.argv:
        while True:
            print(time.strftime("%H:%M:%S"), snapshot(), flush=True)
            time.sleep(2)
    else:
        print(snapshot())
