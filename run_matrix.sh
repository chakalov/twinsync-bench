#!/bin/bash
# Full experiment matrix. Sequential on purpose: all systems share fixed ports.
# Progress: one line per cell to stdout AND results/progress.txt (tail -f friendly),
# with counter, elapsed, and a nominal-duration ETA. Already-recorded cells in
# $OUT are skipped (per edge host), so the script is safely resumable.
#
# Two-host mode (edge on a Raspberry Pi): export EDGE_HOST, EDGE_USER, CLOUD_IP
# before invoking — runner.py picks them up from the environment.
cd "$(dirname "$0")"
PY=.venv/bin/python
OUT=results/runs.jsonl
LOG=results/matrix.log
PROG=results/progress.txt
mkdir -p results
touch "$OUT"

# ---- build the cell list up front so we can count and estimate ----
CELLS=()
for seed in 1 2 3; do
  for outage in 30 120 300; do
    for sys in crdt shadow mqtt0 mqtt1 mqtt1u mqcrdta mqcrdte; do
      CELLS+=("--system $sys --scenario s1 --outage $outage --seed $seed --rate 20")
    done
  done
done
for seed in 1 2 3; do
  for sys in crdt shadow mqtt1 mqtt1u mqcrdte; do
    CELLS+=("--system $sys --scenario s2 --outage 60 --seed $seed --rate 20")
  done
done
for seed in 1 2 3; do
  for sys in crdt mqtt1p; do
    CELLS+=("--system $sys --scenario s3 --seed $seed --rate 20")
  done
done
TOTAL=${#CELLS[@]}

est_secs() {  # nominal wall time per cell: fault window + ~50 s overhead
  case "$1" in
    *"--scenario s1"*) echo $(( $(sed -E 's/.*--outage ([0-9]+).*/\1/' <<< "$1") + 50 )) ;;
    *"--scenario s2"*) echo 110 ;;
    *)                 echo 75 ;;
  esac
}

already_done() {  # cell already recorded in $OUT for THIS edge host?
  local sys sc outage seed host
  sys=$(sed -E 's/.*--system ([a-z0-9]+).*/\1/' <<< "$1")
  sc=$(sed -E 's/.*--scenario (s[0-9]).*/\1/' <<< "$1")
  seed=$(sed -E 's/.*--seed ([0-9]+).*/\1/' <<< "$1")
  outage=$(grep -oE -- '--outage [0-9]+' <<< "$1" | awk '{print $2}')
  outage=${outage:-120}  # runner default for s3
  host="${EDGE_HOST:-local}"
  jq -es --arg s "$sys" --arg sc "$sc" --argjson o "$outage" --argjson sd "$seed" --arg h "$host" \
    'map(select(.system==$s and .scenario==$sc and .outage==$o and .seed==$sd
                and ((.edge_host // "local")==$h))) | length > 0' \
    "$OUT" >/dev/null 2>&1
}

REMAIN=0
for c in "${CELLS[@]}"; do already_done "$c" || REMAIN=$((REMAIN + $(est_secs "$c"))); done
T0=$(date +%s)

progress() {  # progress <i> <msg>
  local now elapsed
  now=$(date +%s); elapsed=$((now - T0))
  printf '[%s] %d/%d | elapsed %dm%02ds | ETA ~%dm | %s\n' \
    "$(date +%H:%M:%S)" "$1" "$TOTAL" $((elapsed/60)) $((elapsed%60)) $((REMAIN/60)) "$2" \
    | tee -a "$PROG"
}

: > "$PROG"
progress 0 "matrix start: $TOTAL cells, ~$((REMAIN/60)) min estimated"

i=0
for cell in "${CELLS[@]}"; do
  i=$((i+1))
  if already_done "$cell"; then
    progress "$i" "SKIP (already recorded): $cell"
    continue
  fi
  progress "$i" "RUN: $cell"
  echo "[$(date +%H:%M:%S)] START $cell" >> "$LOG"
  # shellcheck disable=SC2086
  if $PY runner.py $cell --out "$OUT" >> "$LOG" 2>&1; then
    status=ok
  else
    status="FAILED (see $LOG)"
  fi
  REMAIN=$((REMAIN - $(est_secs "$cell")))
  echo "[$(date +%H:%M:%S)] DONE  $cell" >> "$LOG"
  progress "$i" "done ($status): $cell"
done

progress "$TOTAL" "MATRIX COMPLETE"
