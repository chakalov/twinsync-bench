"""Toxiproxy REST helpers: create proxies, cut and heal the emulated WAN link.

In two-host mode the proxies listen on all interfaces so the Pi edge can dial
them over the LAN; in local mode they stay on loopback.
"""
import requests

from config import TOXI_API as API, TOXI_PORTS as PORTS


def proxies(bind: str = "127.0.0.1"):
    return {name: {"listen": f"{bind}:{lp}", "upstream": f"127.0.0.1:{up}"}
            for name, (lp, up) in PORTS.items()}


def reset(bind: str = "127.0.0.1"):
    for name in list_proxies():
        requests.delete(f"{API}/proxies/{name}", timeout=5)
    for name, cfg in proxies(bind).items():
        requests.post(
            f"{API}/proxies",
            json={"name": name, "listen": cfg["listen"], "upstream": cfg["upstream"], "enabled": True},
            timeout=5,
        ).raise_for_status()


def list_proxies():
    r = requests.get(f"{API}/proxies", timeout=5)
    r.raise_for_status()
    return list(r.json().keys())


def set_link(name: str, up: bool):
    """up=False severs the WAN link (existing conns dropped, new conns refused)."""
    r = requests.post(f"{API}/proxies/{name}", json={"enabled": up}, timeout=5)
    r.raise_for_status()


def partition(names, up: bool):
    for n in names:
        set_link(n, up)