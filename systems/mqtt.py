"""Adapter for the Mosquitto-bridge MQTT baselines (mqtt_system.py + mosq/)."""
import json
import os
import time

from config import ADMIN, BENCH, PY
from topology import TOPO, cloud_dial_ip, edge_cmd, q, qe, remote_mode, rrd, start_edge

from .base import SecField, System, start_byteproxy, start_cloud_broker, start_edge_broker


class MqttSystem(System):
    """s3 (crash/restart) targets the edge Mosquitto broker: it is the
    stateful component. Counters ride the same LWW twin topics as other
    props and are read-modify-write, so concurrent increments can be lost
    (this is measured). MQTT has no end-to-end delivery marker, so
    convergence is judged by a stable received-count window (the runner's
    stable-count check) rather than a predicate on state."""
    admin_edge = ADMIN["mqtt_edge"]
    admin_cloud = ADMIN["mqtt_cloud"]
    edge_procs = ["mosq_edge", "mqtt_edge"]
    crash_procs = ["mosq_edge"]
    wan_link = "mqtt-wan"
    tel_field = "tel_received"
    byteproxy_admin = ADMIN["byteproxy"]
    dialect = SecField
    convergence = "stable-count"
    report_remote_broker_rss = True

    def __init__(self, qos, persist=False, unbounded=False, batch=False):
        super().__init__()
        self.qos = qos
        self.persist = persist
        self.unbounded = unbounded
        self.batch = batch
        self.name = f"mqtt{qos}" + ("p" if persist else "") + ("u" if unbounded or batch else "")

    def _render_conf(self, run_dir):
        """unbounded is the devil's-advocate configuration: it removes the
        queue cap entirely (max_queued_messages 0 = unlimited)."""
        with open(os.path.join(BENCH, f"mosq/edge-q{self.qos}.conf")) as f:
            conf = f.read()
        conf = conf.replace("address 127.0.0.1:21885", f"address {cloud_dial_ip()}:21885")
        if self.unbounded:
            conf = conf.replace("max_queued_messages 1000", "max_queued_messages 0")
        if self.persist:
            loc = (f"/home/{TOPO['edge_user']}/{TOPO['remote_dir']}/{rrd(run_dir)}/"
                   if remote_mode() else f"{run_dir}/")
            conf = conf.replace("persistence false",
                                f"persistence true\npersistence_location {loc}\nautosave_interval 1800")
        return conf

    def start(self, procs, run_dir):
        start_cloud_broker(procs)
        start_byteproxy(procs, "byteproxy", 21885, 21884, self.byteproxy_admin)
        time.sleep(0.5)
        start_edge_broker(procs, run_dir, self._render_conf(run_dir), remote_verbose=True)
        time.sleep(0.5)
        procs.start("mqtt_cloud", [PY, "mqtt_system.py", "--role", "cloud",
                                   "--admin", str(self.admin_cloud)])
        edge_args = ["--role", "edge", "--admin", str(self.admin_edge), "--qos", str(self.qos)]
        if self.batch:
            edge_args += ["--batch-size", "20", "--batch-jitter-ms", "250"]
        start_edge(procs, "mqtt_edge", edge_cmd("mqtt_system.py", edge_args))
        self.run_dir = run_dir

    def inc_counter_edge(self):
        de = self.digest_edge()
        cur = json.loads(de["twin"].get("twin/shared/counter", "0")) if de else 0
        self.write_edge_prop("shared", "counter", cur + 1)

    def inc_counter_cloud(self):
        dc = self.digest_cloud()
        cur = json.loads(dc["twin"].get("twin/shared/counter", "0")) if dc else 0
        self.write_cloud_prop("shared", "counter", cur + 1)

    def write_conflict_pair(self, i, ve, vc):
        """twin/shared/# is the only topic bridged in both directions (per
        the mosq confs), which is why the conflict pair is written there."""
        self.write_edge_prop("shared", f"c{i}", ve)
        self.write_cloud_prop("shared", f"c{i}", vc)

    def converged(self, de, dc):
        """No end-to-end delivery marker exists in MQTT: settlement is
        judged by the cloud-received count being stable (the runner's
        stable-count window), not by anything checked here. Convergence of
        the twin topics themselves is evaluated separately."""
        return True

    def fresh_at_cloud(self, dc):
        v = dc["twin"].get("twin/reported/fresh")
        try:
            return json.loads(v) if v is not None else None
        except ValueError:
            return None

    def conflict_views(self, de, dc):
        ev = {k.split("/")[-1]: json.loads(v) for k, v in de["twin"].items()
              if k.startswith("twin/shared/c")}
        cv = {k.split("/")[-1]: json.loads(v) for k, v in dc["twin"].items()
              if k.startswith("twin/shared/c")}
        return (ev, cv, json.loads(de["twin"].get("twin/shared/counter", "0")),
                json.loads(dc["twin"].get("twin/shared/counter", "0")))

    def exact_loss(self):
        """Set-based acknowledged-write accounting: lost = |acked \\ delivered|.
        Exact even when PUBACKs outrun the ack timeout (unacked-but-delivered).
        Returns None if either side lacks the seqs command (e.g. an edge
        running older code)."""
        re_ = qe(self.admin_edge, {"cmd": "seqs"}, timeout=10)
        rc = q(self.admin_cloud, {"cmd": "seqs"}, timeout=10)
        if not (re_ and rc and "seqs" in re_ and "seqs" in rc):
            return None
        acked, delivered = set(re_["seqs"]), set(rc["seqs"])
        return {"lost": len(acked - delivered),
                "acked_exact": len(acked),
                "unacked_delivered": len(delivered - acked)}

    def restart_crashed(self, procs):
        start_edge_broker(procs, self.run_dir, self._render_conf(self.run_dir),
                          remote_verbose=True)
