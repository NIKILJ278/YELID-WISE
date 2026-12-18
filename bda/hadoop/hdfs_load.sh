#!/usr/bin/env bash
# Load the generated CSV files into HDFS under /yieldwise/raw with the same layout as bda/data,
# so batch_analytics.py runs unchanged with --input hdfs:///yieldwise/raw.
#   big tables   -> /yieldwise/raw/<table>/part-*.csv        (one HDFS folder per table)
#   small tables -> /yieldwise/raw/<table>.csv  (for Spark)  and  /yieldwise/raw/<table>/<table>.csv (for Hive)
# Headers are kept; the Hive tables skip them with skip.header.line.count=1.
# Usage:  bash hadoop/hdfs_load.sh            (run from the bda folder, after data_generator.py)
set -euo pipefail
DATA=${DATA:-data}
RAW=${RAW:-/yieldwise/raw}

hdfs dfs -mkdir -p "$RAW" /yieldwise/lake /yieldwise/output

for t in farmers districts crops products weather; do
  echo "[hdfs] $t"
  hdfs dfs -put -f "$DATA/$t.csv" "$RAW/$t.csv"
  hdfs dfs -mkdir -p "$RAW/$t"
  hdfs dfs -put -f "$DATA/$t.csv" "$RAW/$t/$t.csv"
done
for t in advisory_requests harvests orders mandi_prices; do
  echo "[hdfs] $t"
  hdfs dfs -mkdir -p "$RAW/$t"
  hdfs dfs -put -f "$DATA/$t"/part-*.csv "$RAW/$t/"
done
hdfs dfs -mkdir -p "$RAW/_truth"
hdfs dfs -put -f "$DATA/_truth/farmer_personas.csv" "$RAW/_truth/"
hdfs dfs -put -f "$DATA/_manifest.json" "$RAW/_manifest.json"

echo "[hdfs] done:"
hdfs dfs -du -h "$RAW"
hdfs fsck "$RAW" -files -blocks | tail -n 12
