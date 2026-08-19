"""Process supervision for a benchmark run: local children and, in two-host
mode, edge processes launched over ssh (killed by pkill pattern)."""
import shlex
import signal
import subprocess
import time

import psutil

from config import BENCH
from topology import TOPO, ssh_base, ssh_run


class Procs:
    """Tracks child processes by name. remote_patterns maps a name to the
    pkill -f pattern used to kill the corresponding process on the edge host."""

    def __init__(self):
        self.procs = {}
        self.remote_patterns = {}

    def start(self, name, cmd, cwd=BENCH):
        p = subprocess.Popen(cmd, cwd=cwd, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        self.procs[name] = p
        return p

    def start_remote(self, name, cmd):
        """Launch on the edge host via ssh. cmd paths are relative to remote_dir.
        The ssh process is our local handle; kills go through pkill by pattern.
        The pattern is the script plus its first two args, which is unique per
        process here."""
        pattern = " ".join(cmd[:3])
        shell = f"cd ~/{TOPO['remote_dir']} && exec {shlex.join(cmd)}"
        p = subprocess.Popen(ssh_base() + [shell], stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
        self.procs[name] = p
        self.remote_patterns[name] = pattern
        return p

    def kill9(self, name):
        """Kill -9. For a remote process this pkills the pattern on the edge
        host and also kills the local ssh handle to reap it."""
        if name in self.remote_patterns:
            ssh_run(f"pkill -9 -f {shlex.quote(self.remote_patterns[name])}")
            p = self.procs.get(name)
            if p and p.poll() is None:
                p.kill()
                p.wait()
            return
        p = self.procs.get(name)
        if p and p.poll() is None:
            p.send_signal(signal.SIGKILL)
            p.wait()

    def stop_all(self):
        for name, pattern in self.remote_patterns.items():
            try:
                ssh_run(f"pkill -f {shlex.quote(pattern)}")
            except subprocess.TimeoutExpired:
                pass
        for p in self.procs.values():
            if p.poll() is None:
                p.terminate()
        deadline = time.time() + 3
        for p in self.procs.values():
            try:
                p.wait(timeout=max(0.1, deadline - time.time()))
            except subprocess.TimeoutExpired:
                p.kill()

    def rss(self, names):
        """Local process RSS. Remote edge processes report their own RSS via
        digest; the remote Mosquitto is sampled once at run end (see runner)."""
        total = 0
        for n in names:
            if n in self.remote_patterns:
                continue
            p = self.procs.get(n)
            if p and p.poll() is None:
                try:
                    total += psutil.Process(p.pid).memory_info().rss
                except psutil.Error:
                    pass
        return total


def wait_ready(check, timeout=20, what="ready"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if check():
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"timeout waiting for {what}")
