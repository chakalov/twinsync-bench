"""Single source of truth for ports, paths, and timing constants.

Pure data — importable on analysis-only hosts (no mosquitto, no toxiproxy).
Runs must be sequential: every system shares this fixed port map.

ADMIN lists the admin (control-plane) endpoints: JSON request/reply over
framed TCP, through which the orchestrator drives workload writes and digest
polls. TOXI_PORTS maps each toxiproxy WAN-fault-injection proxy name to its
(listen port, upstream port) pair.

Data-plane ports not listed above are literal text in mosq/*.conf and in the
systems' start recipes — mirrors, kept in sync by hand, not templatized:
  1883  edge Mosquitto listener            (mosq/edge-*.conf)
  1884  cloud Mosquitto listener           (mosq/cloud.conf)
  21885 byteproxy in the MQTT bridge chain (edge bridge -> 21885 -> 21884 -> 1884)
  27011 byteproxy in the Yjs chain         (edge ws -> 27011 -> 27001 -> 7001)
  7001/7002 CRDT / shadow cloud listeners  (upstreams of TOXI_PORTS)
"""
import os

BENCH = os.path.dirname(os.path.abspath(__file__))
PY = os.path.join(BENCH, ".venv", "bin", "python")

ADMIN = {"crdt_cloud": 7101, "crdt_edge": 7102, "byteproxy": 7103,
         "byteproxy_yjs": 7104, "yjs_cloud": 7105, "yjs_edge": 7106,
         "shadow_cloud": 7111, "shadow_edge": 7112,
         "mqtt_edge": 7121, "mqtt_cloud": 7122,
         "mqcrdt_cloud": 7131, "mqcrdt_edge": 7132}

TOXI_API = "http://127.0.0.1:8474"
TOXI_PORTS = {"mqtt-wan": (21884, 1884), "crdt-wan": (27001, 7001), "shadow-wan": (27002, 7002)}

SHADOW_TTL_S = 60.0          # Azure default is 7200 s; scaled 120x (see paper)
SHADOW_QMAX = 100000         # effectively unbounded for our rates; TTL dominates
CONV_TIMEOUT_S = 120
MQTT_STABLE_S = 5.0
