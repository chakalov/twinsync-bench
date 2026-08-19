"""Adapter for the minimal delta-state CRDT prototype (crdt_sync.py)."""
from config import ADMIN, PY
from topology import cloud_dial_ip, edge_cmd, start_edge

from .base import System


class CrdtSystem(System):
    name = "crdtproto"
    admin_edge = ADMIN["crdt_edge"]
    admin_cloud = ADMIN["crdt_cloud"]
    edge_procs = ["crdt_edge"]
    crash_procs = ["crdt_edge"]
    wan_link = "crdt-wan"

    def _edge_args(self):
        return ["--role", "edge", "--node", "edge",
                "--dial", f"{cloud_dial_ip()}:27001", "--admin", str(self.admin_edge)]

    def start(self, procs, run_dir):
        procs.start("crdt_cloud", [PY, "crdt_sync.py", "--role", "cloud", "--node", "cloud",
                                   "--listen", "7001", "--admin", str(self.admin_cloud),
                                   "--log", f"{run_dir}/crdt-cloud.jsonl"])
        start_edge(procs, "crdt_edge",
                   edge_cmd("crdt_sync.py", self._edge_args(), "crdt-edge.jsonl", run_dir))
        self.run_dir = run_dir

    def converged(self, de, dc):
        return (de["vv"] == dc["vv"] and de["props"] == dc["props"]
                and de["counters"] == dc["counters"])

    def restart_crashed(self, procs):
        start_edge(procs, "crdt_edge",
                   edge_cmd("crdt_sync.py", self._edge_args(), "crdt-edge.jsonl", self.run_dir))
