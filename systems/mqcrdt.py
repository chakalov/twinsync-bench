"""Adapter for the CRDT-over-MQTT hybrids (mqtt_crdt.py + mosq/edge-sync.conf).

The transport-held-constant control: same broker, bridge, and QoS as the MQTT
baselines, but the state layer merges instead of overwriting. Variant A
(anti_entropy=0): live update stream only — convergence hostage to the bridge
queue. Variant E: A + periodic state-vector anti-entropy — convergence
independent of broker retention.

Although it runs an edge Mosquitto, this system is measured as a CRDT system:
s2 conflicts go through the reported/desired props, convergence is the
predicate (not the stable-count window), and no edge_rss_mosq column is
recorded — matching the published dataset, whose runner keyed these behaviors
on a name prefix ("mqtt") that "mqcrdt*" does not match.
"""
import os
import time

from config import ADMIN, BENCH, PY
from topology import cloud_dial_ip, edge_cmd, start_edge

from .base import (MOSQ, System, start_byteproxy, start_cloud_broker,
                   start_edge_broker)


class MqttCrdtSystem(System):
    admin_edge = ADMIN["mqcrdt_edge"]
    admin_cloud = ADMIN["mqcrdt_cloud"]
    edge_procs = ["mosq_edge", "mqcrdt_edge"]
    crash_procs = ["mqcrdt_edge"]
    wan_link = "mqtt-wan"
    byteproxy_admin = ADMIN["byteproxy"]

    def __init__(self, anti_entropy_s, trace=False, max_packet=None):
        """max_packet raises the Mosquitto packet ceiling on both brokers;
        None keeps the stock 2 MB limit."""
        super().__init__()
        self.ae = anti_entropy_s
        self.trace = trace
        self.max_packet = max_packet
        self.name = "mqcrdta" if anti_entropy_s == 0 else "mqcrdte"
        if trace:
            self.name += "_trace"
        if max_packet:
            self.name += "_bigpkt"

    def _conf(self, run_dir=None):
        """When tracing, the edge broker's log is the broker's own view:
        bridge state plus any message the broker refuses or drops on the
        way to the bridge."""
        with open(os.path.join(BENCH, "mosq/edge-sync.conf")) as f:
            conf = f.read().replace("address 127.0.0.1:21885",
                                    f"address {cloud_dial_ip()}:21885")
        if self.trace:
            conf += (f"\nlog_dest file {run_dir}/mosq-edge.log\nlog_type all\n")
        if self.max_packet:
            conf += f"\nmax_packet_size {self.max_packet}\n"
        return conf

    def _edge_args(self, run_dir=None):
        args = ["--node", "edge", "--broker-port", "1883",
                "--admin", str(self.admin_edge), "--anti-entropy", str(self.ae)]
        if self.trace:
            args += ["--trace", f"{run_dir}/trace-edge.jsonl"]
        return args

    def start(self, procs, run_dir):
        self._start_cloud_broker(procs, run_dir)
        start_byteproxy(procs, "byteproxy", 21885, 21884, self.byteproxy_admin)
        time.sleep(0.5)
        start_edge_broker(procs, run_dir, self._conf(run_dir))
        time.sleep(0.5)
        cloud_args = [PY, "mqtt_crdt.py", "--node", "cloud",
                      "--broker-port", "1884",
                      "--admin", str(self.admin_cloud),
                      "--log", f"{run_dir}/mqcrdt-cloud.bin",
                      "--anti-entropy", str(self.ae)]
        if self.trace:
            cloud_args += ["--trace", f"{run_dir}/trace-cloud.jsonl"]
        procs.start("mqcrdt_cloud", cloud_args)
        start_edge(procs, "mqcrdt_edge", edge_cmd(
            "mqtt_crdt.py", self._edge_args(run_dir), "mqcrdt-edge.bin", run_dir))
        self.run_dir = run_dir

    def _start_cloud_broker(self, procs, run_dir):
        """Stock cloud broker, plus its own log when tracing — it is the far
        side of the bridge, so it says whether a repair message ever landed.
        The packet ceiling has to be raised on both ends: the cloud broker is
        what the bridge hands the oversized message to."""
        if not (self.trace or self.max_packet):
            start_cloud_broker(procs)
            return
        with open(os.path.join(BENCH, "mosq/cloud.conf")) as f:
            conf = f.read()
        if self.trace:
            conf += f"\nlog_dest file {run_dir}/mosq-cloud.log\nlog_type all\n"
        if self.max_packet:
            conf += f"\nmax_packet_size {self.max_packet}\n"
        path = os.path.join(run_dir, "cloud.conf")
        with open(path, "w") as f:
            f.write(conf)
        procs.start("mosq_cloud", [MOSQ, "-c", path])

    def converged(self, de, dc):
        """Checks observable-state equality (the SEC guarantee), NOT op-log
        identity: over lossy transport, Yjs skip/pending metadata can stay
        permanently divergent between replicas whose visible state is
        identical."""
        return (de["tel_count"] == dc["tel_count"] and de["props"] == dc["props"]
                and de["counters"] == dc["counters"])

    def restart_crashed(self, procs):
        start_edge(procs, "mqcrdt_edge", edge_cmd(
            "mqtt_crdt.py", self._edge_args(self.run_dir), "mqcrdt-edge.bin",
            self.run_dir))
