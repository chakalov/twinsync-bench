"""System-adapter contract and shared machinery.

A system under test plugs in as declarative data (admin ports, write dialect,
capability flags) plus a start() recipe and a converged() predicate. The
runner depends only on this contract — never on a system's name — so adding
a system means one module here and one registry entry in __init__.py.
"""
import os
import subprocess

from common import AdminClient
from config import BENCH, PY
from topology import (TOPO, edge_admin_host, q, qe, remote_mode, rrd,
                      ssh_base)


def _find_mosquitto():
    import shutil
    for cand in (shutil.which("mosquitto"), "/opt/homebrew/sbin/mosquitto",
                 "/usr/local/sbin/mosquitto", "/usr/sbin/mosquitto"):
        if cand and os.path.exists(cand):
            return cand
    raise RuntimeError("mosquitto not found; install it (brew install mosquitto / apt install mosquitto)")


MOSQ = _find_mosquitto()


# ---- write dialects: how a replica's admin endpoint addresses twin state ----

class DottedSet:
    """Flat 'sec.field' keys with 'set' semantics (the CRDT replicas)."""

    @staticmethod
    def set_prop(sec, field, val):
        return {"cmd": "write", "kind": "set", "key": f"{sec}.{field}", "val": val}


class SecField:
    """Section/field addressing (shadow doc sections, MQTT twin topics)."""

    @staticmethod
    def set_prop(sec, field, val):
        return {"cmd": "write", "kind": "prop", "sec": sec, "field": field, "val": val}


class System:
    """Base adapter. Subclasses declare the data attributes below and
    implement start() and converged(); systems that appear in scenario s3
    also implement restart_crashed(procs). MqttSystem alone provides
    exact_loss() — the runner probes for it with hasattr, so no stub here.

    Data attributes: `name` is the dataset identifier in results/runs.jsonl,
    frozen once set. `admin_edge`/`admin_cloud` are the edge and cloud
    replicas' admin ports (edge also serves edge writes and telemetry).
    `edge_procs` are the process names counted toward edge RSS; `crash_procs`
    are the s3 kill -9 targets. `wan_link` is the toxiproxy proxy carrying
    this system's WAN traffic. `tel_field` is the digest key for
    cloud-delivered telemetry. `byteproxy_admin` names the relay to query for
    WAN bytes; None falls back to the replica digest. `dialect` selects the
    write encoding (DottedSet vs SecField).

    Capability flags the runner branches on (declared, never name-matched):
    `convergence` is "predicate", or "stable-count" for systems with no
    end-to-end delivery marker, settling when the received count stops.
    `report_remote_broker_rss` makes the runner sample the remote Mosquitto
    RSS at run end (edge_rss_mosq column) in two-host mode.
    """

    name = None
    admin_edge = None
    admin_cloud = None
    edge_procs = []
    crash_procs = []
    wan_link = None
    tel_field = "tel_count"
    byteproxy_admin = None
    dialect = DottedSet
    convergence = "predicate"
    report_remote_broker_rss = False

    def __init__(self):
        self._tel = None

    # ---- workload writes ----

    def write_tel(self, payload):
        """Reuses one persistent connection across calls: a single handshake
        per run, so the rate stays stable over WiFi."""
        if self._tel is None:
            self._tel = AdminClient(edge_admin_host(), self.admin_edge)
        r = self._tel.query({"cmd": "write", "kind": "tel", "p": payload})
        if r is None:
            self._tel.close()
        return bool(r and r.get("ok"))

    def write_edge_prop(self, sec, field, val):
        qe(self.admin_edge, self.dialect.set_prop(sec, field, val))

    def write_cloud_prop(self, sec, field, val):
        q(self.admin_cloud, self.dialect.set_prop(sec, field, val))

    def inc_counter_edge(self):
        qe(self.admin_edge, {"cmd": "write", "kind": "inc", "key": "events", "amt": 1})

    def inc_counter_cloud(self):
        q(self.admin_cloud, {"cmd": "write", "kind": "inc", "key": "events", "amt": 1})

    def write_conflict_pair(self, i, ve, vc):
        """s2: concurrent divergent writes to the same fields from both sides."""
        self.write_edge_prop("reported", f"c{i}", ve)
        self.write_cloud_prop("reported", f"c{i}", vc)
        self.write_edge_prop("desired", f"k{i}", ve)
        self.write_cloud_prop("desired", f"k{i}", vc)

    # ---- observation ----

    def digest_edge(self):
        return qe(self.admin_edge, {"cmd": "digest"})

    def digest_cloud(self):
        return q(self.admin_cloud, {"cmd": "digest"})

    def ready(self):
        de, dc = self.digest_edge(), self.digest_cloud()
        return de and dc and de["connected"] and dc["connected"]

    def tel_delivered(self, dc):
        return dc[self.tel_field]

    def fresh_at_cloud(self, dc):
        """Cloud's view of the edge-written 'reported.fresh' counter, or None."""
        return dc["props"].get("reported.fresh")

    def wan_bytes(self, de, dc):
        if self.byteproxy_admin is None:
            return de["bytes_out"] + de["bytes_in"]
        r = q(self.byteproxy_admin, {"cmd": "bytes"})
        return (r["out"] + r["in"]) if r else -1

    def conflict_views(self, de, dc):
        """s2 outcome: (edge view, cloud view, edge counter, cloud counter) of
        the conflict fields. Default shape: flat props + summed counters."""
        ev = {k.split(".")[-1]: v for k, v in de["props"].items()
              if k.startswith("reported.c")}
        cv = {k.split(".")[-1]: v for k, v in dc["props"].items()
              if k.startswith("reported.c")}
        return ev, cv, de["counters"].get("events", 0), dc["counters"].get("events", 0)

    def wan_links(self):
        return [self.wan_link]

    def crash_target(self):
        return self.crash_procs

    # ---- per-system recipes ----

    def start(self, procs, run_dir):
        raise NotImplementedError

    def converged(self, de, dc):
        raise NotImplementedError


# ---- shared start-recipe pieces ----

def start_cloud_broker(procs):
    procs.start("mosq_cloud", [MOSQ, "-c", os.path.join(BENCH, "mosq/cloud.conf")])


def start_byteproxy(procs, name, listen, upstream_port, admin_port):
    bp = [PY, "byteproxy.py", "--listen", str(listen),
          "--upstream", f"127.0.0.1:{upstream_port}", "--admin", str(admin_port)]
    if remote_mode():
        bp += ["--listen-bind", "0.0.0.0"]
    procs.start(name, bp)


def start_edge_broker(procs, run_dir, conf, remote_verbose=False):
    """Place the rendered Mosquitto conf in the run dir (uploaded over ssh in
    two-host mode) and start the edge broker on it."""
    if remote_mode():
        rd = f"~/{TOPO['remote_dir']}/{rrd(run_dir)}"
        subprocess.run(ssh_base() + [f"cat > {rd}/edge.conf"], input=conf,
                       text=True, timeout=10, check=True)
        cmd = [TOPO["remote_mosq"], "-c", f"{rrd(run_dir)}/edge.conf"]
        if remote_verbose:
            cmd.append("-v")
        procs.start_remote("mosq_edge", cmd)
    else:
        conf_path = os.path.join(run_dir, "edge.conf")
        with open(conf_path, "w") as f:
            f.write(conf)
        procs.start("mosq_edge", [MOSQ, "-c", conf_path])
