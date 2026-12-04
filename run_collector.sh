#!/usr/bin/env bash
# OASA snapshot collector — wrapper για 24/7 λειτουργία σε Linux/macOS.
# Ξαναξεκινά τον collector αν πέσει. Logs: $OUT_DIR/logs/collector_YYYY-MM-DD.log
#
#   ./run_collector.sh                       # στο foreground
#   nohup ./run_collector.sh >/dev/null 2>&1 &   # στο background (επιβιώνει logout)
#   ή: tmux new -s oasa './run_collector.sh'
# Για αυτόματη εκκίνηση μετά από reboot (χωρίς root):  crontab -e  και πρόσθεσε
#   @reboot /ΠΛΗΡΗΣ/ΔΙΑΔΡΟΜΗ/run_collector.sh >/dev/null 2>&1
#
# Ρυθμίσεις μέσω env (προαιρετικά):
#   OASA_SNAP_DIR=/data/oasa_snapshots   φάκελος αποθήκευσης (default ./snapshots)
#   PYTHON=/path/to/venv/bin/python      ποιο python (default: .venv/bin/python αν υπάρχει, αλλιώς python3)
#   OASA_ARGS="--interval 30"            ορίσματα του collector

cd "$(dirname "$0")" || exit 1
OUT_DIR="${OASA_SNAP_DIR:-$PWD/snapshots}"
export OASA_SNAP_DIR="$OUT_DIR"
mkdir -p "$OUT_DIR/logs"

if [ -z "$PYTHON" ]; then
  if [ -x .venv/bin/python ]; then PYTHON=.venv/bin/python; else PYTHON=python3; fi
fi
ARGS="${OASA_ARGS:---interval 30}"

# Μόνο ένα instance τη φορά (αν τρέξει 2η φορά, π.χ. cron + χειροκίνητα)
LOCK="$OUT_DIR/.collector.lock"
exec 9>"$LOCK"
if command -v flock >/dev/null && ! flock -n 9; then
  echo "Ο collector τρέχει ήδη (lock: $LOCK)"; exit 0
fi

trap 'echo "[$(date "+%F %T")] wrapper stopped" >> "$OUT_DIR/logs/wrapper.log"; kill $CHILD 2>/dev/null; exit 0' INT TERM

while true; do
  echo "[$(date "+%F %T")] collector starting ($PYTHON $ARGS)" >> "$OUT_DIR/logs/wrapper.log"
  # shellcheck disable=SC2086
  "$PYTHON" -u oasa_snapshots.py $ARGS --log-dir "$OUT_DIR/logs" >/dev/null 2>>"$OUT_DIR/logs/wrapper.log" &
  CHILD=$!
  wait $CHILD
  echo "[$(date "+%F %T")] collector exited (code $?), restart in 30s" >> "$OUT_DIR/logs/wrapper.log"
  sleep 30
done
