"""
YieldWise Spark Structured Streaming job: live soil-moisture monitoring.

  source     : JSON files in streaming/stream_in/  (or Kafka topic soil-readings with --kafka)
  windows    : 1-minute tumbling windows per district, 2-minute watermark for late readings
  trending   : 5-minute sliding window (slides every minute) -> driest and wettest districts
  alerts     : DRY STRESS   when a district's 1-min average moisture < 15 %   -> "irrigate now"
               HEAVY RAIN   when a district's 1-min average rain > 20 mm/hr  -> "drain fields, delay spraying"
  output     : output/live_data.js (read by analytics.html every 5 s) + output/json/live.json

Run (two terminals):
  python streaming/stream_job.py --reset
  python streaming/producer.py
Stop: Ctrl+C in the producer, then here.
"""
import argparse
import json
import os
import shutil
import sys
import threading
import time
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from spark_utils import BASE, get_spark  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
DRY_LIMIT = 15.0
RAIN_LIMIT = 20.0
MIN_READINGS = 30    # ignore near-empty windows made only of a few late stragglers

SCHEMA = T.StructType([
    T.StructField("sensor_id", T.StringType()), T.StructField("district", T.StringType()),
    T.StructField("region", T.StringType()), T.StructField("event_time", T.StringType()),
    T.StructField("soil_moisture_pct", T.DoubleType()), T.StructField("soil_temp_c", T.DoubleType()),
    T.StructField("rain_mm_hr", T.DoubleType()), T.StructField("battery_pct", T.IntegerType()),
])

LOCK = threading.Lock()          # protects LIVE
WRITE_LOCK = threading.Lock()    # one writer of live_data.js at a time
LIVE = dict(started=None, updated=None, batches=0, readings=0, late_readings=0, windows={}, trending=[],
            alerts=[], per_minute=[], districts={})


def write_live(out):
    with LOCK:
        snap = json.loads(json.dumps(LIVE, default=str))
    wins = sorted(snap["windows"].values(), key=lambda w: (w["start"], w["district"]))
    snap["windows"] = wins[-300:]
    minutes = {}
    for w in wins:
        m = minutes.setdefault(w["start"], dict(start=w["start"], readings=0, moisture_sum=0.0))
        m["readings"] += w["readings"]
        m["moisture_sum"] += w["avg_moisture"] * w["readings"]
    snap["per_minute"] = [dict(start=m["start"], readings=m["readings"],
                               avg_moisture=round(m["moisture_sum"] / max(1, m["readings"]), 2))
                          for m in sorted(minutes.values(), key=lambda x: x["start"])][-30:]
    os.makedirs(os.path.join(out, "json"), exist_ok=True)
    with WRITE_LOCK:
        tmp = os.path.join(out, f"live_data.js.{threading.get_ident()}.tmp")
        with open(tmp, "w") as f:
            f.write("window.YW_LIVE = " + json.dumps(snap, separators=(",", ":")) + ";\n")
        os.replace(tmp, os.path.join(out, "live_data.js"))
        with open(os.path.join(out, "json", "live.json"), "w") as f:
            json.dump(snap, f, indent=1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=os.path.join(HERE, "stream_in"))
    ap.add_argument("--out", default=os.path.join(BASE, "output"))
    ap.add_argument("--checkpoint", default=os.path.join(HERE, "_checkpoints"))
    ap.add_argument("--kafka", default="", help="bootstrap servers -> read topic soil-readings")
    ap.add_argument("--reset", action="store_true", help="clear old input files and checkpoints")
    ap.add_argument("--seconds", type=int, default=0, help="stop after N seconds (0 = until Ctrl+C)")
    a = ap.parse_args()

    if a.reset:
        shutil.rmtree(a.checkpoint, ignore_errors=True)
        shutil.rmtree(a.input, ignore_errors=True)
    os.makedirs(a.input, exist_ok=True)

    spark = get_spark("YieldWise-Stream", shuffle_partitions=4)
    if a.kafka:
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", a.kafka)
               .option("subscribe", "soil-readings").option("startingOffsets", "latest").load()
               .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r")).select("r.*"))
    else:
        raw = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 5).json(a.input)

    ev = (raw.withColumn("event_time", F.to_timestamp("event_time"))
             .withColumn("ingest_time", F.current_timestamp())
             .withColumn("is_late", (F.unix_timestamp("ingest_time") - F.unix_timestamp("event_time")) > 30))

    # --- query 1: counts of every reading (incl. late ones)
    def on_raw(df, batch_id):
        r = df.agg(F.count("*").alias("n"), F.sum(F.col("is_late").cast("int")).alias("late")).first()
        with LOCK:
            LIVE["batches"] += 1
            LIVE["readings"] += r["n"] or 0
            LIVE["late_readings"] += r["late"] or 0
            LIVE["updated"] = datetime.now().isoformat(timespec="seconds")
        write_live(a.out)

    # --- query 2: 1-minute tumbling windows with a 2-minute watermark
    w1 = (ev.withWatermark("event_time", "2 minutes")
            .groupBy(F.window("event_time", "1 minute"), "district", "region")
            .agg(F.count("*").alias("readings"), F.avg("soil_moisture_pct").alias("avg_moisture"),
                 F.avg("rain_mm_hr").alias("avg_rain"), F.min("soil_moisture_pct").alias("min_moisture"),
                 F.sum(F.col("is_late").cast("int")).alias("late")))

    def on_window(df, batch_id):
        rows_ = df.collect()
        new_alerts = []
        with LOCK:
            for r in rows_:
                key = f"{r['window'].start.isoformat()}|{r['district']}"
                w = dict(start=r["window"].start.strftime("%H:%M"), end=r["window"].end.strftime("%H:%M"),
                         district=r["district"], region=r["region"], readings=r["readings"],
                         avg_moisture=round(r["avg_moisture"], 2), avg_rain=round(r["avg_rain"], 2),
                         late=r["late"])
                LIVE["windows"][key] = w
                LIVE["districts"][r["district"]] = dict(moisture=w["avg_moisture"], rain=w["avg_rain"],
                                                        at=w["start"])
                kinds = []
                if r["readings"] >= MIN_READINGS and r["avg_moisture"] < DRY_LIMIT:
                    kinds.append(("DRY STRESS", f"avg soil moisture {r['avg_moisture']:.1f}% < {DRY_LIMIT:.0f}% - irrigate now"))
                if r["readings"] >= MIN_READINGS and r["avg_rain"] > RAIN_LIMIT:
                    kinds.append(("HEAVY RAIN", f"avg rain {r['avg_rain']:.0f} mm/hr - drain fields, delay spraying"))
                for kind, msg in kinds:
                    akey = (kind, r["district"])
                    recent = [x for x in LIVE["alerts"] if (x["type"], x["district"]) == akey]
                    if recent and recent[-1]["window_start"] >= w["start"]:
                        continue
                    if recent and _minutes_between(recent[-1]["window_start"], w["start"]) < 3:
                        continue          # one alert per episode
                    alert = dict(type=kind, district=r["district"], window_start=w["start"], message=msg,
                                 raised=datetime.now().strftime("%H:%M:%S"))
                    LIVE["alerts"].append(alert)
                    new_alerts.append(alert)
            if len(LIVE["windows"]) > 2000:
                for k in sorted(LIVE["windows"])[:-1500]:
                    del LIVE["windows"][k]
        for al in new_alerts:
            print(f"[stream] ALERT {al['type']}: {al['district']} at {al['window_start']} - {al['message']}")
        write_live(a.out)

    # --- query 3: 5-minute sliding window -> trending districts
    w5 = (ev.withWatermark("event_time", "2 minutes")
            .groupBy(F.window("event_time", "5 minutes", "1 minute"), "district")
            .agg(F.avg("soil_moisture_pct").alias("m5"), F.avg("rain_mm_hr").alias("r5"), F.count("*").alias("n")))

    def on_trend(df, batch_id):
        if df.isEmpty():
            return
        latest = df.agg(F.max("window.start")).first()[0]
        cur = df.filter(F.col("window.start") == latest).orderBy("m5").collect()
        with LOCK:
            LIVE["trending"] = [dict(district=r["district"], moisture_5min=round(r["m5"], 2),
                                     rain_5min=round(r["r5"], 2), readings=r["n"]) for r in cur]
        write_live(a.out)

    LIVE["started"] = datetime.now().isoformat(timespec="seconds")
    cp = a.checkpoint
    q1 = ev.writeStream.foreachBatch(on_raw).option("checkpointLocation", f"{cp}/raw").trigger(processingTime="4 seconds").start()
    q2 = w1.writeStream.outputMode("update").foreachBatch(on_window).option("checkpointLocation", f"{cp}/w1").trigger(processingTime="4 seconds").start()
    q3 = w5.writeStream.outputMode("update").foreachBatch(on_trend).option("checkpointLocation", f"{cp}/w5").trigger(processingTime="8 seconds").start()
    print(f"[stream] watching {a.kafka or a.input}  ->  {os.path.join(a.out, 'live_data.js')}   (Ctrl+C to stop)")
    t0 = time.time()
    try:
        while all(q.isActive for q in (q1, q2, q3)):
            time.sleep(5)
            print(f"[stream] {LIVE['readings']:,} readings, {LIVE['late_readings']} late, "
                  f"{len(LIVE['alerts'])} alerts, {len(LIVE['windows'])} windows", flush=True)
            if a.seconds and time.time() - t0 > a.seconds:
                break
    except KeyboardInterrupt:
        pass
    for q in (q1, q2, q3):
        q.stop()
    write_live(a.out)
    print(f"[stream] stopped. {LIVE['readings']:,} readings, {len(LIVE['alerts'])} alerts")
    spark.stop()


def _minutes_between(a, b):
    ha, ma = map(int, a.split(":"))
    hb, mb = map(int, b.split(":"))
    return ((hb * 60 + mb) - (ha * 60 + ma)) % (24 * 60)


if __name__ == "__main__":
    main()
