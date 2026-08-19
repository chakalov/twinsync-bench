#!/bin/bash
# Provision a macOS edge host (e.g., an Intel MacBook). Usage: ./provision_mac.sh <user> <host>
# Requires: Remote Login enabled on the target (System Settings -> Sharing), Homebrew installed.
# Idempotent; run again after harness changes to re-sync code.
set -euo pipefail
USER="${1:?usage: provision_mac.sh <user> <host>}"
HOST="${2:?usage: provision_mac.sh <user> <host>}"
SSH="ssh -o BatchMode=yes $USER@$HOST"
cd "$(dirname "$0")"

echo "== brew packages (mosquitto must NOT run as a service — the harness starts it per run)"
$SSH 'export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"; brew install mosquitto >/dev/null; brew services stop mosquitto 2>/dev/null || true'

echo "== sync harness code -> ~/dt-bench"
rsync -az --delete \
  --exclude .venv --exclude results --exclude state --exclude node_modules \
  --exclude '*.jsonl' --exclude '*.bin' \
  ./ "$USER@$HOST:dt-bench/"

echo "== python venv + deps"
$SSH "cd dt-bench && python3 -m venv .venv && \
      .venv/bin/pip install -q --upgrade pip && \
      .venv/bin/pip install -q -r requirements.txt"

echo "== smoke: imports + mosquitto binary"
$SSH 'export PATH="/opt/homebrew/sbin:/opt/homebrew/bin:/usr/local/sbin:/usr/local/bin:$PATH"; \
      cd dt-bench && .venv/bin/python -c "import pycrdt, paho.mqtt, psutil, websockets; print(\"python deps OK\")" && \
      mosquitto -h | head -1 && mkdir -p state'

echo "PROVISIONED. Note: on Intel Macs mosquitto lives at /usr/local/sbin/mosquitto;"
echo "set TOPO remote_mosq accordingly (see README, two-host mode) when using this host as an edge."
