#!/usr/bin/env bash
# Run the YieldWise pipeline on a Hadoop cluster (YARN + HDFS + Hive + Kafka).
# Usage:  bash hadoop/run_cluster.sh batch | hive | stream
#
set -euo pipefail
STEP=${1:-batch}
RAW=${RAW:-hdfs:///yieldwise/raw}
LAKE=${LAKE:-hdfs:///yieldwise/lake}
HIVE_URL=${HIVE_URL:-jdbc:hive2://localhost:10000/default}
KAFKA=${KAFKA:-localhost:9092}
export SPARK_MASTER=yarn

case "$STEP" in
  batch)
    spark-submit --master yarn --deploy-mode client \
      --num-executors 4 --executor-cores 4 --executor-memory 6g --driver-memory 4g \
      --conf spark.sql.shuffle.partitions=64 \
      --py-files domain.py,spark_utils.py \
      batch_analytics.py --input "$RAW" --lake "$LAKE" --out output
    ;;
  hive)
    beeline -u "$HIVE_URL" --hivevar RAW=/yieldwise/raw --hivevar LAKE=/yieldwise/lake -f hive/01_create_tables.hql
    beeline -u "$HIVE_URL" -f hive/02_queries.hql
    ;;
  stream)
    kafka-topics.sh --bootstrap-server "$KAFKA" --create --if-not-exists --topic soil-readings --partitions 4 --replication-factor 1
    python streaming/producer.py --kafka "$KAFKA" &
    spark-submit --master yarn --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
      --py-files domain.py,spark_utils.py streaming/stream_job.py --kafka "$KAFKA" --reset
    ;;
  *) echo "usage: $0 batch|hive|stream"; exit 1 ;;
esac
