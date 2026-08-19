# DT-Sync Benchmark

Reproducibility artifact for *"Measuring What Gets Lost: An Empirical Comparison of
CRDT-Based and Conventional State Synchronization for Digital Twins"*.

An edge site and a cloud site synchronize identical twin state (append-only telemetry,
mutable properties, an aggregate counter) through interchangeable mechanisms while a
fault injector cuts the emulated WAN, and the harness performs Jepsen-style
acknowledged-write accounting.

## Systems under test

| Key | System | What it is |
|---|---|---|
| `mqtt0` / `mqtt1` | Eclipse Mosquitto edge→cloud bridge, QoS 0 / 1 | real broker pair, config in `mosq/` |
| `mqtt1p` | QoS 1 + broker persistence (default 1800 s autosave) | crash scenario variant |
| `shadow` | Shadow-pattern reference implementation | documented AWS Greengrass conflict rules + Azure IoT Edge TTL store-and-forward (`shadow_sync.py`) |
| `crdt` | Yjs document via pycrdt (production CRDT engine) | stock pycrdt WebsocketServer + thin y-websocket client (`crdt_yjs.py`) |
| `crdtproto` | minimal delta-state CRDT prototype | hand-rolled op-log/version-vector replica (`crdt_sync.py`), appendix comparison |

## Prerequisites

Orchestrator + cloud host (macOS or Linux):

```bash
brew install mosquitto toxiproxy jq        # apt: mosquitto toxiproxy(binary) jq
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
toxiproxy-server &          # fault-injection proxy, port 8474
```

Edge hosts are provisioned over ssh: `./provision_pi.sh <user> <host>` (Raspberry Pi /
Debian-class Linux) or `./provision_mac.sh <user> <host>` (macOS; note Intel Macs put
mosquitto at `/usr/local/sbin/mosquitto`). Tested topologies: single-host (all local),
and orchestrator/cloud on macOS with a Raspberry Pi 5 edge over LAN/WiFi.

## Run

Single cell:

```bash
.venv/bin/python runner.py --system crdt --scenario s1 --outage 120 --seed 1 --rate 20
```

Full matrix (51 cells, ~2.5 h, resumable — completed cells are skipped):

```bash
./run_matrix.sh             # progress: tail -f results/progress.txt
```

Analysis (tables + figures):

```bash
.venv/bin/python analyze.py # -> results/summary.md, results/figures/*.png
```

## Two-host mode (Raspberry Pi edge)

Edge processes run on a Pi over ssh; cloud, toxiproxy, and byte counting stay on
the orchestrator host. Partition injection is unchanged (the Pi dials through
toxiproxy). Per-run clock offset (edge minus cloud) is recorded in each result row.

```bash
./provision_pi.sh pi raspberrypi.local        # once, and after code changes
EDGE_HOST=raspberrypi.local EDGE_USER=pi CLOUD_IP=192.168.1.20 ./run_matrix.sh
```

Requirements: key-based ssh (BatchMode) to the Pi; passwordless sudo for the one
`systemctl disable mosquitto` in provisioning. Results rows carry `edge_host`, so
Mac and Pi datasets coexist in `runs.jsonl` and the resume skip-logic treats them
as separate cells.

## Scenarios

- **s1** — WAN partition of `--outage` seconds (toxiproxy link disabled), telemetry at
  `--rate` msg/s. Measures acknowledged-write loss, availability, convergence, traffic, RSS.
- **s2** — 60 s partition with concurrent conflicting writes to the same fields from both
  sides plus counter increments on both sides. Measures conflict survivors, divergence,
  counter integrity.
- **s3** — no partition; SIGKILL of the edge stateful process, restart after 10 s.
  Measures crash durability of acknowledged writes.

## Key semantics

*Acknowledged write* = the edge application was told the write succeeded (local broker
PUBACK, local queue accept, or local CRDT commit). *Lost* = acknowledged but absent from
the cloud after healing and settling. Ports are fixed (see `config.py`); runs must be
sequential.

## Data

`results/runs.jsonl` is the dataset reported in the paper (87 runs; per-run rows with
acknowledged/delivered counts, convergence, freshness, WAN bytes, RSS, clock offset).
`results/summary.md` and `results/figures/` are produced by `analyze.py`.

## Citing

See `CITATION.cff`. The harness accompanies: P. Chakalov and S. Enkov, "Measuring What
Gets Lost: An Empirical Comparison of CRDT-Based and Conventional State Synchronization
for Digital Twins" (ICAI 2026, under submission); prior work doi:10.1109/ICAI67591.2025.11325012.
MIT license.

## Layout

```
runner.py        orchestrator CLI: scenario timeline, convergence poll, metrics (JSONL rows)
config.py        single source for ports, paths, and timing constants
topology.py      single-host vs Pi-edge topology: ssh helpers, edge command building
procs.py         process supervision (local + over-ssh remote), RSS sampling
systems/         one adapter module per system under test + registry (__init__.py);
                 adding a system = one module + one registry entry, runner unchanged
run_matrix.sh    full matrix with progress + resume
analyze.py       pandas/matplotlib -> summary.md + figures
status.py        one-line live status of a running cell (read-only)
common.py        framing, admin sockets, LWW stamps, update log
toxi.py          toxiproxy REST helpers
byteproxy.py     byte-counting TCP relay for WAN traffic measurement
crdt_yjs.py      pycrdt/Yjs replica (cloud server + edge client)
crdt_sync.py     prototype delta-CRDT replica
shadow_sync.py   shadow-pattern reference implementation
mqtt_system.py   paho edge app + cloud collector
mqtt_crdt.py     CRDT-over-MQTT hybrid replica (variants A and E)
mosq/            Mosquitto configs (cloud, edge QoS variants)
results/         runs.jsonl, summary.md, figures/, logs
```
