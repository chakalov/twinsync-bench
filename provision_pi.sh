#!/bin/bash
# Provision the Raspberry Pi edge host. Usage: ./provision_pi.sh <user> <host>
# Idempotent; run again after harness changes to re-sync code.
set -euo pipefail
USER="${1:?usage: provision_pi.sh <user> <host>}"
HOST="${2:?usage: provision_pi.sh <user> <host>}"
SSH="ssh -o BatchMode=yes $USER@$HOST"
cd "$(dirname "$0")"

echo "== WiFi power-save OFF (persistent) — otherwise inbound latency is 1-2 s"
$SSH 'CONN=$(nmcli -t -f NAME,DEVICE connection show --active | grep wlan0 | cut -d: -f1); \
      if [ -n "$CONN" ]; then sudo nmcli connection modify "$CONN" 802-11-wireless.powersave 2 \
      && sudo nmcli connection up "$CONN" >/dev/null; echo "power-save disabled on: $CONN"; \
      else echo "no active wlan0 connection (ethernet?) — skipping"; fi'

echo "== apt packages (mosquitto is installed but must NOT run as a service —"
echo "   the harness starts it per run with its own config)"
$SSH "sudo apt-get update -qq && sudo apt-get install -y -qq mosquitto python3-venv rsync \
      && sudo systemctl disable --now mosquitto"

echo "== sync harness code -> ~/dt-bench"
rsync -az --delete \
  --exclude .venv --exclude results --exclude state --exclude node_modules \
  --exclude '*.jsonl' --exclude '*.bin' \
  ./ "$USER@$HOST:dt-bench/"

echo "== python venv + deps (pycrdt ships aarch64 wheels; no compile expected)"
$SSH "cd dt-bench && python3 -m venv .venv && \
      .venv/bin/pip install -q --upgrade pip && \
      .venv/bin/pip install -q paho-mqtt psutil requests websockets 'pycrdt>=0.14,<0.15' pycrdt-websocket"

echo "== smoke: imports + mosquitto binary"
$SSH "cd dt-bench && .venv/bin/python -c 'import pycrdt, paho.mqtt, psutil, websockets; print(\"python deps OK\")' \
      && /usr/sbin/mosquitto -h | head -1 && mkdir -p state"

echo "== clock: enable NTP but report current offset source"
$SSH "timedatectl show -p NTPSynchronized -p Timezone"

echo "PROVISIONED. Run cells with:"
echo "  EDGE_HOST=$HOST EDGE_USER=$USER CLOUD_IP=<this-mac-lan-ip> ./run_matrix.sh"
