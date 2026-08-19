"""Adapter for the production CRDT engine, pycrdt/Yjs (crdt_yjs.py).

WAN chain: edge -> byteproxy(27011) -> toxiproxy crdt-wan(27001) -> cloud(7001).
"""
from config import ADMIN, PY
from topology import cloud_dial_ip, edge_cmd, start_edge

from .base import System, start_byteproxy


class YjsSystem(System):
    name = "crdt"
    admin_edge = ADMIN["yjs_edge"]
    admin_cloud = ADMIN["yjs_cloud"]
    edge_procs = ["yjs_edge"]
    crash_procs = ["yjs_edge"]
    wan_link = "crdt-wan"
    byteproxy_admin = ADMIN["byteproxy_yjs"]

    def _edge_args(self):
        return ["--role", "edge", "--dial", f"ws://{cloud_dial_ip()}:27011/twin",
                "--admin", str(self.admin_edge)]

    def start(self, procs, run_dir):
        procs.start("yjs_cloud", [PY, "crdt_yjs.py", "--role", "cloud", "--listen", "7001",
                                  "--admin", str(self.admin_cloud),
                                  "--log", f"{run_dir}/yjs-cloud.bin"])
        start_byteproxy(procs, "byteproxy_yjs", 27011, 27001, self.byteproxy_admin)
        start_edge(procs, "yjs_edge",
                   edge_cmd("crdt_yjs.py", self._edge_args(), "yjs-edge.bin", run_dir))
        self.run_dir = run_dir

    def converged(self, de, dc):
        return (de["sv"] == dc["sv"] and de["props"] == dc["props"]
                and de["counters"] == dc["counters"])

    def restart_crashed(self, procs):
        start_edge(procs, "yjs_edge",
                   edge_cmd("crdt_yjs.py", self._edge_args(), "yjs-edge.bin", self.run_dir))
