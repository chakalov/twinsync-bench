"""Where things run: single-host by default, edge-on-a-Pi in two-host mode.

TOPO describes the two-host topology (edge on a Raspberry Pi, cloud plus
orchestrator on this host); all None/local defaults preserve the original
single-host behavior exactly. It is the one mutable switch — runner's main()
updates it in place from --edge-host/--edge-user/--cloud-ip — so everything
else derives from it at call time: never capture remote_mode() or
edge_admin_host() at import time.
"""
import os
import shlex
import subprocess
import time

from common import admin_query
from config import PY

TOPO = {
    "edge_host": None,   # Pi address; None = run edge processes locally
    "edge_user": None,
    "cloud_ip": None,    # address the Pi uses to dial this host's proxies
    "remote_dir": "dt-bench",         # code checkout on the Pi (relative to $HOME)
    "remote_py": ".venv/bin/python",  # inside remote_dir
    "remote_mosq": "/usr/sbin/mosquitto",
}


def remote_mode():
    return TOPO["edge_host"] is not None


def edge_admin_host():
    return TOPO["edge_host"] if remote_mode() else "127.0.0.1"


def cloud_dial_ip():
    return TOPO["cloud_ip"] if remote_mode() else "127.0.0.1"


def ssh_base():
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5",
            f"{TOPO['edge_user']}@{TOPO['edge_host']}"]


def ssh_run(command: str, timeout=20):
    return subprocess.run(ssh_base() + [command], capture_output=True, text=True,
                          timeout=timeout)


def clock_offset_s():
    """Edge-clock minus local-clock estimate (3-sample midpoint over ssh).
    Uses python for the remote timestamp — portable across GNU/BSD (macOS) hosts."""
    if not remote_mode():
        return 0.0
    t0 = time.time()
    r = ssh_run("python3 -c 'import time; print(time.time())'")
    t1 = time.time()
    try:
        return float(r.stdout.strip()) - (t0 + t1) / 2
    except ValueError:
        return None


def rrd(run_dir):
    """Remote (edge-host) run directory, relative to remote_dir."""
    return f"state/{os.path.basename(run_dir)}"


def edge_cmd(script, args, log_rel=None, run_dir=None):
    """Build the edge-process command for the current topology."""
    if remote_mode():
        cmd = [TOPO["remote_py"], script] + args + ["--admin-bind", "0.0.0.0"]
        if log_rel:
            cmd += ["--log", f"{rrd(run_dir)}/{log_rel}"]
    else:
        cmd = [PY, script] + args
        if log_rel:
            cmd += ["--log", f"{run_dir}/{log_rel}"]
    return cmd


def start_edge(procs, name, cmd):
    if remote_mode():
        procs.start_remote(name, cmd)
    else:
        procs.start(name, cmd)


def q(port, req, timeout=3.0):
    """Query an admin endpoint on the cloud/local host."""
    try:
        return admin_query(port, req, timeout=timeout)
    except OSError:
        return None


def qe(port, req, timeout=3.0):
    """Query an admin endpoint on the edge host (the Pi in two-host mode)."""
    try:
        return admin_query(port, req, timeout=timeout, host=edge_admin_host())
    except OSError:
        return None
