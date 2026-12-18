# YieldWise – Big Data Analytics layer (Apache Spark)

A big data pipeline added to the **YIELD WISE** crop-advisor website for Karnataka farmers.
It generates a realistic farming dataset, stores it in a data lake (CSV → Parquet → Hive ORC),
cleans and analyses it with **PySpark 4.3**, trains two **MLlib** models, streams live soil-sensor
data with **Structured Streaming**, and serves the results to `analytics.html` and to the
crop advisor in `index.html`.

> **Honesty note.** The data is synthetic (no real farmers yet). Known patterns were built into the
> generator on purpose and the pipeline recovered all of them, which proves it works. Results below
> were produced in **Spark local mode** (`local[*]`); local folders stand in for HDFS and Spark's
> embedded Derby metastore stands in for a Hive server. The HDFS/YARN/Kafka scripts are written
> but were **not run on a real cluster**.

## Pipeline (5 layers)

| Layer | Files | What happens |
|---|---|---|
| 1. Generate | `data_generator.py`, `domain.py` | 50,000 farmers, ~2M advisory requests, harvest reports, daily mandi prices, weather, product orders; ~0.4% dirty rows injected on purpose |
| 2. Store | `hadoop/hdfs_load.sh`, `hive/01_create_tables.hql` | CSV landing zone → Parquet clean zone (partitioned by year/month) → Hive ORC fact table (partitioned by year, 8 buckets by `farmer_id`) |
| 3. Clean & analyse | `batch_analytics.py`, `spark_utils.py` | Deduplication, validation, name fixing, price imputation; DataFrame analytics, window functions, Spark SQL (CTE, PIVOT), broadcast joins |
| 4. Learn | `batch_analytics.py` | K-Means farmer segments (k chosen by elbow + silhouette); Random Forest yield model |
| 5. Stream & serve | `streaming/producer.py`, `streaming/stream_job.py` | Soil-sensor stream: 1-min windows, 2-min watermark, 5-min sliding window, dry-stress and heavy-rain alerts → `output/live_data.js` |

Outputs: `output/json/*.json`, `output/dashboard_data.js` (analytics page), `output/crop_db.js`
(crop advisor database for all 30 districts × 12 sowing months), `output/live_data.js` (live panel).

## Files

| File | Purpose |
|---|---|
| `domain.py` | 30 districts (lat/lon, region, soil, irrigation, normal monsoon), 25 crops (yield, price, cost, water, sowing months), 9 products, 4 hidden farmer personas, 2025 drought, price spikes |
| `data_generator.py` | Synthetic data (`--rows`, `--farmers`, `--seed`, `--workers`), standard library + multiprocessing |
| `spark_utils.py` | SparkSession: 8 shuffle partitions, 4 GB driver, Asia/Kolkata, AQE; Windows workaround so `winutils.exe` is not needed |
| `batch_analytics.py` | Ingest → clean → Parquet → analytics → K-Means → Random Forest → crop DB → JSON/JS |
| `streaming/producer.py` | ~250 readings every 2 s from 120 sensors; 2% late; dry spell every 30 batches; cloudburst every 45 batches; `--kafka` option |
| `streaming/stream_job.py` | Structured Streaming with watermark, tumbling + sliding windows, alerts; `--kafka` option |
| `hive/01_create_tables.hql` | Database `yieldwise`: external CSV tables, Parquet tables (MSCK REPAIR), bucketed ORC fact table, 2 views |
| `hive/02_queries.hql` | 10 HiveQL queries incl. window functions and TABLESAMPLE (bucket + block) |
| `hive/run_hive_local.py` | Runs both .hql files through Spark's Hive support (bucket sampling is Hive-only, skipped locally) |
| `hadoop/hdfs_load.sh` | Loads the data into HDFS `/yieldwise/raw` |
| `hadoop/run_cluster.sh` | `batch`, `hive`, `stream` on YARN / beeline / Kafka |
| `run_local.ps1` | Generator → batch → Hive in one go (Windows PowerShell) |
| `run_local.sh` | Same for macOS / Linux (`bash run_local.sh`) |

## How to run (Windows PowerShell)

```powershell
cd "<path>\YieldWise\bda"
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass   # once per window
.\run_local.ps1                    # creates .venv on first run, then generator + batch + Hive

# or step by step
.\.venv\Scripts\python.exe data_generator.py          # ~2M requests (~20 s)
.\.venv\Scripts\python.exe batch_analytics.py         # Spark batch job (~3 min on 2 cores, faster on more)
.\.venv\Scripts\python.exe hive\run_hive_local.py     # Hive tables + 10 queries
.\.venv\Scripts\python.exe hive\run_hive_local.py --queries-only

# live streaming demo (two windows)
.\.venv\Scripts\python.exe streaming\stream_job.py --reset   # window 1
.\.venv\Scripts\python.exe streaming\producer.py             # window 2; Ctrl+C here, then in window 1

# then open ..\analytics.html  (or: cd ..; python -m http.server 8765; open http://localhost:8765/analytics.html)
```

Needs Python 3.11+ (3.12 recommended) and Java 17 or 21 (`java -version`). On a Mac use `bash run_local.sh` instead of the .ps1 script. On the first Windows run Spark downloads one small
jar (`hadoop-bare-naked-local-fs`) so it can write Parquet without `winutils.exe`; that needs internet once.
If it still fails, set `HADOOP_HOME` to a folder with `bin\winutils.exe` (same fix as Eco-Rewards).

**Vercel:** Vercel only serves static files. Commit `bda/output/*.js` (`git add -f bda/output` if ignored)
so `analytics.html` and the crop advisor work online. The live panel only updates when the stream job
runs on your laptop; online it shows the last snapshot.

## Results (real run, 17 December 2026, Spark 4.3.0, `local[*]`, 2 cores, seed 42)

**Dataset:** 2,003,019 raw advisory requests (209.7 MB CSV) → 1,995,332 clean (51.1 MB Parquet, 4.1× smaller,
35 year/month partitions); 140,215 harvest reports; 606,232 mandi price rows; 31,950 weather rows;
69,896 orders; 50,000 farmers; period 1 Jan 2024 – 30 Nov 2026.

**Cleaning (injected = found for every removed type):** 2,187 duplicates, 1,179 missing farmer,
1,105 broken timestamps, 1,113 missing area, 1,077 zero/negative area, 1,026 area > 100 ha → **7,687 removed (0.384%)**;
1,172 old district names (Belgaum, Mysore, Gulbarga…) and 1,199 crop-name casings fixed.
Harvests: 150 duplicates, 262 of 281 impossible yields removed, 191 missing prices imputed from the mandi median.

**Findings**
- Requests: 5.13 lakh (2024) → 6.70 lakh (2025, +31%) → 8.12 lakh (2026 Jan–Nov). 85% of farmers ask 0–1 month before sowing; peaks May–Aug (Kharif) and Oct–Nov (Rabi).
- Busiest hours 6–7 am and 7–8 pm; 52% App, 33% Web, 15% Kiosk; 71% Kannada.
- Belagavi sends the most requests (1.07 lakh); Shivamogga earns the most per hectare.
- Following the advice: 97% of normal yield vs 79% when farmers chose another crop (+22.7%); loss-making harvests 3.2% vs 8.1%.
- 2025 drought: North Karnataka got 66% of normal monsoon rain and rainfed Kharif yields fell 23%; irrigated farms held at 100%. Rain vs rainfed yield correlation r = 0.61.
- Mandi prices: 4 spikes found automatically (tomato every Jun–Jul, onion Sep–Nov 2025, up to 1.66× the 90-day average). Millets and tur rose 11–13% in the last year; onion fell 10%.
- Organic products went from 27% (2024) to 46% (2026) of orders. 45% of the first cohort (2024-Q1) still active in 2026.
- **K-Means:** 23,051 farmers (3+ harvests), 7 scaled features, k = 2..7; chosen **k = 4** by the elbow (next cluster cuts WSSSE only 5%), silhouette 0.362 (best 0.365 at k = 2). 70% of farmers fell in the cluster of their hidden persona. Segments: Rainfed Smallholders, Irrigated Grain Growers, Commercial Cash-Crop Farmers, Horticulture Growers.
- **Random Forest** (60 trees, depth 10; 111,863 train / 27,940 test): R² 0.367 on relative yield (crop-average baseline 0.033); 59% of predictions within ±20%, MAPE 30%. Top features: irrigation, crop, followed advice, district, monsoon rain. (The old "95% accuracy" on the dashboard was replaced by this measured number.)
- **Performance:** whole batch job 179.5 s on 2 cores (clean & validate 64.8 s, K-Means 33.2 s, Random Forest 29.9 s).
- **Streaming demo:** 93 micro-batches, 46,250 readings in ~6.5 min, 925 late readings (2%) counted through the watermark, **10 alerts for 10 scripted events** (6 dry spells, 4 cloudbursts), no duplicates.
- **Hive:** 9 of 10 queries run locally (bucket sampling needs a Hive server); ORC fact table 139,803 rows in 3 year partitions.
