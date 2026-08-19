"""Scenario orchestrator for the DT-sync benchmark.

Usage:
  runner.py --system {mqtt0,mqtt1,mqtt1p,shadow,crdt} --scenario {s1,s2,s3,s4}
            --outage 120 --seed 1 --rate 20 --out results/runs.jsonl

Timeline (s1/s2/s4): start system -> warm -> workload -> partition at t=10s ->
heal at t=10+outage -> stop workload -> poll convergence -> record metrics.
s3 replaces the partition with kill -9 of the edge-side process at t=15s and
restart at t=25s. s4 is s1's timeline driven at load: high --rate with
--payload-bytes application payloads (the extreme-load boundary probe); the
rate actually delivered by the driver is recorded as rate_achieved.

An acknowledged telemetry write is one the edge application was told succeeded
(local broker PUBACK / local queue accept / local CRDT log append). Loss is
acknowledged-but-never-delivered-to-cloud after convergence settles — the
Jepsen accounting model.

Below SLEEP_FLOOR_S, sleep() granularity (~1 ms on macOS) exceeds the
inter-message interval, so the pacer spins instead — s4 rates need
sub-millisecond pacing.
"""
import argparse
import base64
import json
import os
import random
import sys
import threading
import time

import toxi
from config import BENCH, CONV_TIMEOUT_S, MQTT_STABLE_S
from procs import Procs, wait_ready
from systems import SYSTEMS
from topology import TOPO, clock_offset_s, remote_mode, rrd, ssh_run

SLEEP_FLOOR_S = 0.002


# ---------------- run logic ----------------

def run(args):
    """Execute one scenario run for args.system/args.scenario and return the result record.

    s4 ships application payloads of a given size: the filler is sized so the
    serialized telemetry record lands on --payload-bytes (0 = unpadded, the
    ~30-byte record of every other scenario). The filler must be high-entropy,
    and fresh per record. A constant filler deflates ~21x and repeats across
    records inside a compressor's window, which the CRDT's websocket transport
    (permessage-deflate is the `websockets` default) would exploit and MQTT —
    which has no payload compression at any QoS — could not: the WAN-bytes
    column would then compare compressors rather than protocols. Bytes come
    from the seeded RNG, so a run stays reproducible; base64 keeps them
    JSON-safe.

    rate_achieved reports what the
    single-threaded driver actually delivered: at s4 rates the workload
    generator itself can be the binding constraint. During the s3 crash
    window, in_partition is set to count availability during the crash the
    same way it counts a WAN partition. The remote mosquitto RSS is queried
    with pgrep+ps because that combination is portable across procps (Linux)
    and BSD (macOS) hosts.
    """
    sys_ = SYSTEMS[args.system]()
    random.seed(args.seed)
    run_dir = os.path.join(BENCH, "results", "state",
                           f"{args.system}-{args.scenario}-{args.outage}-{args.seed}")
    os.makedirs(run_dir, exist_ok=True)
    for f in os.listdir(run_dir):
        os.remove(os.path.join(run_dir, f))
    if remote_mode():
        rd = f"~/{TOPO['remote_dir']}/{rrd(run_dir)}"
        ssh_run(f"rm -rf {rd} && mkdir -p {rd}")

    toxi.reset(bind="0.0.0.0" if remote_mode() else "127.0.0.1")
    procs = Procs()
    clock_offset = clock_offset_s()
    stats = {"attempted": 0, "acked": 0, "attempted_part": 0, "acked_part": 0}
    rss_peak = [0]
    stop = threading.Event()
    in_partition = threading.Event()

    try:
        sys_.start(procs, run_dir)
        wait_ready(sys_.ready, what=f"{sys_.name} ready")

        def rss_sampler():
            """Remote python procs (edge host, ssh mode) self-report RSS via digest_edge."""
            while not stop.is_set():
                total = procs.rss(sys_.edge_procs)
                if remote_mode():
                    de = sys_.digest_edge()
                    if de and isinstance(de.get("rss"), int):
                        total += de["rss"]
                rss_peak[0] = max(rss_peak[0], total)
                time.sleep(1)

        threading.Thread(target=rss_sampler, daemon=True).start()

        pad_room = args.payload_bytes - len(
            json.dumps({"seq": 10 ** 7, "v": 99.99, "pad": ""}, separators=(",", ":")))
        pad_raw = max(0, pad_room * 3 // 4)
        tel_size = {"n": 0, "sum": 0, "max": 0}

        def telemetry_loop():
            seq = 0
            interval = 1.0 / args.rate
            nxt = time.time()
            while not stop.is_set():
                seq += 1
                payload = {"seq": seq, "v": round(random.uniform(0, 100), 2)}
                if pad_raw:
                    payload["pad"] = base64.b64encode(random.randbytes(pad_raw)).decode()
                n = len(json.dumps(payload, separators=(",", ":")))
                tel_size["n"] += 1
                tel_size["sum"] += n
                tel_size["max"] = max(tel_size["max"], n)
                stats["attempted"] += 1
                if in_partition.is_set():
                    stats["attempted_part"] += 1
                ok = sys_.write_tel(payload)
                if ok:
                    stats["acked"] += 1
                    if in_partition.is_set():
                        stats["acked_part"] += 1
                nxt += interval
                delay = nxt - time.time()
                if delay > SLEEP_FLOOR_S:
                    time.sleep(delay)
                elif delay > 0:
                    while time.time() < nxt:
                        pass
                else:
                    nxt = time.time()

        def prop_loop():
            i = 0
            while not stop.is_set():
                sys_.write_edge_prop("reported", f"p{i % 5}", f"edge-{i}")
                if i % 3 == 0:
                    sys_.write_cloud_prop("desired", f"d{i % 5}", f"cloud-{i}")
                i += 1
                time.sleep(2)

        fresh_state = {"seq": 0}

        def fresh_loop():
            """Writes a monotonically increasing edge property at 1 Hz: the freshness
            probe used to measure time-to-current-state after heal (queue drain vs
            merge).
            """
            while not stop.is_set():
                fresh_state["seq"] += 1
                sys_.write_edge_prop("reported", "fresh", fresh_state["seq"])
                time.sleep(1)

        t_start = time.time()
        wl = [threading.Thread(target=telemetry_loop, daemon=True),
              threading.Thread(target=prop_loop, daemon=True),
              threading.Thread(target=fresh_loop, daemon=True)]
        for t in wl:
            t.start()

        conflict_log = {"edge": [], "cloud": []}
        if args.scenario in ("s1", "s2", "s4"):
            time.sleep(10)
            toxi.partition(sys_.wan_links(), up=False)
            in_partition.set()
            t_cut = time.time()
            if args.scenario == "s2":
                def conflict_writes():
                    """Concurrent divergent writes on both sides of the partition."""
                    for i in range(10):
                        if stop.is_set():
                            return
                        ve, vc = f"edge-c{i}", f"cloud-c{i}"
                        sys_.write_conflict_pair(i, ve, vc)
                        conflict_log["edge"].append((f"c{i}", ve))
                        conflict_log["cloud"].append((f"c{i}", vc))
                        sys_.inc_counter_edge()
                        sys_.inc_counter_cloud()
                        time.sleep(args.outage / 12)

                threading.Thread(target=conflict_writes, daemon=True).start()
            remaining = args.outage - (time.time() - t_cut)
            if remaining > 0:
                time.sleep(remaining)
            fresh_at_heal = fresh_state["seq"]
            toxi.partition(sys_.wan_links(), up=True)
            in_partition.clear()
            t_heal = time.time()
        else:
            time.sleep(15)
            in_partition.set()
            for name in sys_.crash_target():
                procs.kill9(name)
            t_cut = time.time()
            time.sleep(10)
            fresh_at_heal = fresh_state["seq"]
            sys_.restart_crashed(procs)
            in_partition.clear()
            t_heal = time.time()

        time.sleep(2)
        wl_dur = time.time() - t_start
        stop.set()
        for t in wl:
            t.join(timeout=5)

        conv_time = -1.0
        fresh_time = -1.0
        stable_since = None
        last_recv = -1
        deadline = time.time() + CONV_TIMEOUT_S + args.outage
        while time.time() < deadline:
            de, dc = sys_.digest_edge(), sys_.digest_cloud()
            if de and dc:
                if fresh_time < 0:
                    cf = sys_.fresh_at_cloud(dc)
                    if cf is not None and cf >= fresh_at_heal:
                        fresh_time = time.time() - t_heal
                recv = sys_.tel_delivered(dc)
                if sys_.convergence == "stable-count":
                    if recv == last_recv:
                        if stable_since and time.time() - stable_since >= MQTT_STABLE_S:
                            conv_time = stable_since - t_heal
                            break
                        stable_since = stable_since or time.time()
                    else:
                        stable_since = None
                        last_recv = recv
                else:
                    if (sys_.converged(de, dc)
                            and recv >= stats["acked"] - de.get("dropped_expired", 0)
                            - de.get("dropped_overflow", 0)):
                        conv_time = time.time() - t_heal
                        break
            time.sleep(0.5)

        de, dc = sys_.digest_edge(), sys_.digest_cloud()
        delivered = sys_.tel_delivered(dc) if dc else -1
        result = {
            "system": sys_.name, "scenario": args.scenario, "outage": args.outage,
            "seed": args.seed, "rate": args.rate,
            "payload_bytes": args.payload_bytes,
            "tel_bytes_max": tel_size["max"],
            "tel_bytes_avg": (round(tel_size["sum"] / tel_size["n"], 1)
                              if tel_size["n"] else 0),
            "rate_achieved": round(stats["attempted"] / wl_dur, 1),
            "edge_host": TOPO["edge_host"] or "local",
            "clock_offset_s": round(clock_offset, 4) if clock_offset is not None else None,
            "attempted": stats["attempted"], "acked": stats["acked"],
            "attempted_part": stats["attempted_part"], "acked_part": stats["acked_part"],
            "delivered": delivered,
            "lost": (stats["acked"] - delivered) if delivered >= 0 else None,
            "conv_time_s": round(conv_time, 2),
            "fresh_time_s": round(fresh_time, 2),
            "wan_bytes": sys_.wan_bytes(de, dc) if de and dc else -1,
            "edge_rss_peak": rss_peak[0],
            "run_wall_s": round(time.time() - t_start, 1),
        }
        if args.scenario == "s2" and de and dc:
            result["conflict"] = conflict_outcome(sys_, de, dc, conflict_log)
        if de:
            for k in ("dropped_expired", "dropped_overflow", "queue_len",
                      "sync_msgs", "sync_bytes_max", "sync_bytes_avg"):
                if k in de:
                    result[k] = de[k]
        if remote_mode() and sys_.report_remote_broker_rss:
            r = ssh_run("pgrep mosquitto | xargs ps -o rss= -p 2>/dev/null | awk '{s+=$1} END {print s*1024}'")
            try:
                result["edge_rss_mosq"] = int(r.stdout.strip() or 0)
            except ValueError:
                pass
        if hasattr(sys_, "exact_loss"):
            exact = sys_.exact_loss()
            if exact:
                result.update(exact)
        return result
    finally:
        stop.set()
        procs.stop_all()
        try:
            toxi.reset(bind="0.0.0.0" if remote_mode() else "127.0.0.1")
        except Exception:
            pass


def conflict_outcome(sys_, de, dc, log):
    """Which concurrent writes survived, and do edge and cloud even agree?"""
    ev, cv, ctr_e, ctr_c = sys_.conflict_views(de, dc)
    edge_survived = sum(1 for f, v in log["edge"] if cv.get(f) == v)
    cloud_survived = sum(1 for f, v in log["cloud"] if cv.get(f) == v)
    diverged = sum(1 for f in set(ev) | set(cv) if ev.get(f) != cv.get(f))
    return {"edge_writes_surviving_at_cloud": edge_survived,
            "cloud_writes_surviving_at_cloud": cloud_survived,
            "fields_diverged_edge_vs_cloud": diverged,
            "counter_edge_view": ctr_e, "counter_cloud_view": ctr_c,
            "counter_expected": len(log["edge"]) + len(log["cloud"])}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--system", choices=sorted(SYSTEMS), required=True)
    ap.add_argument("--scenario", choices=["s1", "s2", "s3", "s4"], required=True)
    ap.add_argument("--outage", type=float, default=120)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rate", type=float, default=20)
    ap.add_argument("--payload-bytes", type=int, default=0,
                    help="target serialized size of each telemetry record (s4)")
    ap.add_argument("--out", default=os.path.join(BENCH, "results", "runs.jsonl"))
    ap.add_argument("--edge-host", default=os.environ.get("EDGE_HOST") or None,
                    help="run edge processes on this host via ssh (e.g. the Pi)")
    ap.add_argument("--edge-user", default=os.environ.get("EDGE_USER") or None)
    ap.add_argument("--cloud-ip", default=os.environ.get("CLOUD_IP") or None,
                    help="LAN address the edge host uses to reach this machine")
    args = ap.parse_args()

    if args.edge_host:
        if not (args.edge_user and args.cloud_ip):
            ap.error("--edge-host requires --edge-user and --cloud-ip")
        TOPO.update(edge_host=args.edge_host, edge_user=args.edge_user,
                    cloud_ip=args.cloud_ip)

    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    result = run(args)
    with open(args.out, "a") as f:
        f.write(json.dumps(result) + "\n")
    json.dump(result, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
