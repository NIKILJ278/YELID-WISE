"""
IoT soil-sensor producer for the YieldWise streaming demo.

Every --interval seconds (default 2) it writes one JSON-lines file of ~250 readings
from 120 field sensors (4 per district) into streaming/stream_in/.

Built-in events for the demo:
  * 2% of readings arrive late (event time 40-150 s in the past) -> tests the watermark
  * every 30 batches one district gets a dry spell for 40 batches (moisture falls to ~9%)
  * every 45 batches one district gets a cloudburst for 20 batches (heavy rain)

Run:  python streaming/producer.py            (Ctrl+C to stop)
      python streaming/producer.py --kafka localhost:9092   (send to Kafka topic soil-readings)
"""
import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from domain import DISTRICT, DISTRICT_NAMES  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
NORMAL_MOISTURE = {"North": 24, "Central": 26, "South": 27, "Malnad": 34, "Coastal": 36}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(HERE, "stream_in"))
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--per-batch", type=int, default=250)
    ap.add_argument("--batches", type=int, default=0, help="stop after N batches (0 = run until Ctrl+C)")
    ap.add_argument("--kafka", default="", help="bootstrap servers; if set, send to Kafka instead of files")
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    os.makedirs(a.out, exist_ok=True)

    producer = None
    if a.kafka:
        from kafka import KafkaProducer  # pip install kafka-python
        producer = KafkaProducer(bootstrap_servers=a.kafka,
                                 value_serializer=lambda v: json.dumps(v).encode())

    sensors = [(f"S{d_i * 4 + j + 1:03d}", d) for d_i, d in enumerate(DISTRICT_NAMES) for j in range(4)]
    state = {s: NORMAL_MOISTURE[DISTRICT[d]["region"]] + rng.uniform(-3, 3) for s, d in sensors}
    dry, wet = {}, {}            # district -> batches left
    order = DISTRICT_NAMES[:] * 3  # each event hits a different district
    rng.shuffle(order)
    batch = 0
    total = 0
    print(f"[producer] writing to {'Kafka ' + a.kafka if producer else a.out} every {a.interval}s. Ctrl+C to stop.")
    try:
        while True:
            batch += 1
            if batch % 30 == 5:
                d = order.pop()
                dry[d] = 40
                print(f"[producer] batch {batch}: dry spell starts in {d}")
            if batch % 45 == 20:
                d = order.pop()
                wet[d] = 20
                print(f"[producer] batch {batch}: cloudburst starts in {d}")
            now = datetime.now().astimezone()     # local time with its UTC offset
            recs = []
            for _ in range(a.per_batch):
                sid, dist = rng.choice(sensors)
                region = DISTRICT[dist]["region"]
                target = NORMAL_MOISTURE[region]
                rain = rng.expovariate(1.0) * 1.5 if rng.random() < 0.15 else 0.0
                if dist in dry:
                    target = 9
                    rain = 0.0
                if dist in wet:
                    rain = rng.uniform(25, 70)
                    target = 45
                state[sid] += (target - state[sid]) * 0.25 + rng.gauss(0, 0.6)
                ts = now - timedelta(seconds=rng.uniform(0, a.interval))
                late = rng.random() < 0.02
                if late:
                    ts -= timedelta(seconds=rng.uniform(40, 150))
                recs.append(dict(sensor_id=sid, district=dist, region=region,
                                 event_time=ts.isoformat(timespec="seconds"),
                                 soil_moisture_pct=round(max(3.0, state[sid]), 2),
                                 soil_temp_c=round(rng.gauss(27 if region == "North" else 24, 1.5), 1),
                                 rain_mm_hr=round(rain, 1), battery_pct=rng.randint(40, 100)))
            for d in list(dry):
                dry[d] -= 1
                if dry[d] <= 0:
                    del dry[d]
            for d in list(wet):
                wet[d] -= 1
                if wet[d] <= 0:
                    del wet[d]
            if producer:
                for r in recs:
                    producer.send("soil-readings", r)
                producer.flush()
            else:
                tmp = os.path.join(a.out, f".batch-{batch:06d}.tmp")
                with open(tmp, "w") as f:
                    f.write("\n".join(json.dumps(r) for r in recs) + "\n")
                os.replace(tmp, os.path.join(a.out, f"batch-{batch:06d}.json"))
            total += len(recs)
            if batch % 10 == 0:
                print(f"[producer] batch {batch}: {total:,} readings sent")
            if a.batches and batch >= a.batches:
                break
            time.sleep(a.interval)
    except KeyboardInterrupt:
        pass
    print(f"[producer] stopped after {batch} batches, {total:,} readings")


if __name__ == "__main__":
    main()
