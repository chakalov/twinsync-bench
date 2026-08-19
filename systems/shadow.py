"""Adapter for the shadow-pattern reference implementation (shadow_sync.py)."""
from config import ADMIN, PY, SHADOW_QMAX, SHADOW_TTL_S
from topology import cloud_dial_ip, edge_cmd, start_edge

from .base import SecField, System


class ShadowSystem(System):
    """s3 (crash/restart) is not run against shadow: it defines no
    restart_crashed. The shadow doc has no counter type: increments are
    read-modify-write on a plain field, so concurrent increments can
    overwrite each other (this lossy behavior is measured)."""
    name = "shadow"
    admin_edge = ADMIN["shadow_edge"]
    admin_cloud = ADMIN["shadow_cloud"]
    edge_procs = ["shadow_edge"]
    crash_procs = ["shadow_edge"]
    wan_link = "shadow-wan"
    tel_field = "tel_received"
    dialect = SecField

    def start(self, procs, run_dir):
        procs.start("shadow_cloud", [PY, "shadow_sync.py", "--role", "cloud",
                                     "--listen", "7002", "--admin", str(self.admin_cloud),
                                     "--ttl", str(SHADOW_TTL_S), "--qmax", str(SHADOW_QMAX)])
        start_edge(procs, "shadow_edge", edge_cmd(
            "shadow_sync.py",
            ["--role", "edge", "--dial", f"{cloud_dial_ip()}:27002",
             "--admin", str(self.admin_edge),
             "--ttl", str(SHADOW_TTL_S), "--qmax", str(SHADOW_QMAX)]))

    def inc_counter_edge(self):
        d = self.digest_edge()
        cur = d["doc"]["reported"].get("counter", 0) if d else 0
        self.write_edge_prop("reported", "counter", (cur or 0) + 1)

    def inc_counter_cloud(self):
        d = self.digest_cloud()
        cur = d["doc"]["reported"].get("counter", 0) if d else 0
        self.write_cloud_prop("reported", "counter", (cur or 0) + 1)

    def converged(self, de, dc):
        return de["queue_len"] == 0 and de["doc"] == dc["doc"] and de["connected"]

    def fresh_at_cloud(self, dc):
        return dc["doc"]["reported"].get("fresh")

    def conflict_views(self, de, dc):
        ev = {k: v for k, v in de["doc"]["reported"].items() if k.startswith("c")}
        cv = {k: v for k, v in dc["doc"]["reported"].items() if k.startswith("c")}
        return (ev, cv, de["doc"]["reported"].get("counter", 0),
                dc["doc"]["reported"].get("counter", 0))
