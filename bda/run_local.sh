#!/usr/bin/env bash
# YieldWise big data pipeline - one-click local run (macOS / Linux)
# Usage (from the bda folder):   bash run_local.sh
# Smaller quick test:            ROWS=200000 FARMERS=5000 bash run_local.sh
set -euo pipefail
cd "$(dirname "$0")"

PY=".venv/bin/python"
if [ ! -x "$PY" ]; then
  echo "[setup] creating .venv and installing requirements (first run only)..."
  python3 -m venv .venv
  "$PY" -m pip install --upgrade pip
  "$PY" -m pip install -r requirements.txt
fi

if ! java -version >/dev/null 2>&1; then
  echo "Java was not found. Install Java 17 or 21 (see the setup guide), open a new Terminal and try again." >&2
  exit 1
fi

T0=$(date +%s)
echo
echo "[1/3] Generating synthetic data (${ROWS:-2000000} advisory requests)..."
"$PY" data_generator.py --rows "${ROWS:-2000000}" --farmers "${FARMERS:-50000}"

echo
echo "[2/3] Spark batch job (clean, analytics, K-Means, Random Forest, export)..."
"$PY" batch_analytics.py

echo
echo "[3/3] Hive tables + queries (local metastore)..."
"$PY" hive/run_hive_local.py

MINS=$(( ($(date +%s) - T0) / 60 ))
echo
echo "Done in about ${MINS} min. Open ../analytics.html in your browser"
echo "(or: cd .. && python3 -m http.server 8765, then visit http://localhost:8765/analytics.html)."
echo "Live streaming demo: two Terminal windows ->"
echo "   .venv/bin/python streaming/stream_job.py --reset     and     .venv/bin/python streaming/producer.py"
