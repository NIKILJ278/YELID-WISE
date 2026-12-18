"""
YieldWise Spark batch job (PySpark 4.x).

  1. Ingest raw CSV (landing zone)                     data/...
  2. Clean + validate, count every problem             -> lake/clean/*.parquet (partitioned)
  3. Analytics with DataFrames, window functions and Spark SQL
  4. MLlib: K-Means farmer segments + Random Forest yield model
  5. Build the crop-advisor database used by the website (all 30 districts x 12 months)
  6. Export JSON + output/dashboard_data.js (analytics.html) + output/crop_db.js (index.html)

Run:  python batch_analytics.py            (local[*])
      spark-submit batch_analytics.py --input hdfs:///yieldwise/raw --lake hdfs:///yieldwise/lake
"""
import argparse
import json
import math
import os
import shutil
import time
from contextlib import contextmanager
from datetime import datetime

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator, RegressionEvaluator
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from domain import CROP, DISTRICT, DISTRICT_ALIASES, DISTRICT_NAMES, MON3, MONTHS, crops_for, season_of
from spark_utils import BASE, dir_size_mb, get_spark

TIMINGS = {}
RESULTS = {}


@contextmanager
def step(name):
    t = time.time()
    print(f"[batch] {name} ...", flush=True)
    yield
    TIMINGS[name] = round(time.time() - t, 1)
    print(f"[batch] {name}: {TIMINGS[name]} s", flush=True)


def rows(df):
    """Small DataFrame -> list of plain dicts (dates as strings, floats rounded)."""
    out = []
    for r in df.collect():
        d = {}
        for k, v in r.asDict().items():
            if isinstance(v, float):
                v = None if math.isnan(v) else round(v, 4)
            elif hasattr(v, "isoformat"):
                v = v.isoformat()[:10]
            d[k] = v
        out.append(d)
    return out


S = T.StringType()
REQ_SCHEMA = T.StructType([T.StructField(c, S) for c in [
    "request_id", "farmer_id", "request_ts", "district", "sowing_month", "field_area_ha",
    "recommended_crop", "alternative_1", "alternative_2", "predicted_yield_kg_ha",
    "predicted_profit_ha", "channel", "language"]])
HARV_SCHEMA = T.StructType([T.StructField(c, S) for c in [
    "harvest_id", "request_id", "farmer_id", "district", "crop", "recommended_crop",
    "followed_advice", "season", "sowing_date", "harvest_date", "area_ha", "irrigation",
    "yield_kg_ha", "price_per_quintal", "revenue", "cost", "profit"]])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=os.path.join(BASE, "data"))
    ap.add_argument("--lake", default=os.path.join(BASE, "lake"))
    ap.add_argument("--out", default=os.path.join(BASE, "output"))
    ap.add_argument("--rf-trees", type=int, default=60)
    a = ap.parse_args()
    inp, lake, out = a.input, a.lake, a.out
    os.makedirs(os.path.join(out, "json"), exist_ok=True)
    t_all = time.time()

    spark = get_spark("YieldWise-Batch")
    print(f"[batch] Spark {spark.version} master={spark.sparkContext.master} "
          f"cores={spark.sparkContext.defaultParallelism}")

    # ------------------------------------------------------------------ 1. ingest
    with step("ingest"):
        req_raw = spark.read.csv(f"{inp}/advisory_requests", header=True, schema=REQ_SCHEMA)
        harv_raw = spark.read.csv(f"{inp}/harvests", header=True, schema=HARV_SCHEMA)
        farmers = spark.read.csv(f"{inp}/farmers.csv", header=True, inferSchema=True)
        districts = spark.read.csv(f"{inp}/districts.csv", header=True, inferSchema=True)
        crops = spark.read.csv(f"{inp}/crops.csv", header=True, inferSchema=True)
        products = spark.read.csv(f"{inp}/products.csv", header=True, inferSchema=True)
        weather = spark.read.csv(f"{inp}/weather.csv", header=True, inferSchema=True)
        mandi = spark.read.csv(f"{inp}/mandi_prices", header=True, inferSchema=True)
        orders = spark.read.csv(f"{inp}/orders", header=True, inferSchema=True)
        raw_counts = dict(advisory_requests=req_raw.count(), harvests=harv_raw.count(),
                          farmers=farmers.count(), districts=districts.count(), crops=crops.count(),
                          products=products.count(), weather=weather.count(),
                          mandi_prices=mandi.count(), orders=orders.count())
        print("[batch] raw rows:", raw_counts)

    # ------------------------------------------------------------------ 2. clean
    with step("clean & validate"):
        alias = {**{k: v for k, v in DISTRICT_ALIASES.items()}, **{d.lower(): d for d in DISTRICT_NAMES}}
        dist_map = F.create_map(*[F.lit(x) for kv in alias.items() for x in kv])
        crop_map = F.create_map(*[F.lit(x) for kv in {c.lower(): c for c in CROP}.items() for x in kv])

        dedup = req_raw.dropDuplicates()
        n_dedup = dedup.count()
        c = (dedup
             .withColumn("ts", F.expr("try_to_timestamp(request_ts, 'yyyy-MM-dd HH:mm:ss')"))
             .withColumn("area", F.expr("try_cast(field_area_ha as double)"))
             .withColumn("district_clean", dist_map[F.lower(F.trim("district"))])
             .withColumn("crop_clean", crop_map[F.lower(F.trim("recommended_crop"))]))
        c = c.withColumn("problem", F.when(F.col("farmer_id").isNull() | (F.trim("farmer_id") == ""), "missing_farmer")
                         .when(F.col("ts").isNull(), "broken_timestamp")
                         .when(F.col("area").isNull(), "missing_area")
                         .when(F.col("area") <= 0, "negative_area")
                         .when(F.col("area") > 100, "area_over_100ha")
                         .when(F.col("district_clean").isNull(), "unknown_district")
                         .when(F.col("crop_clean").isNull(), "unknown_crop"))
        c = c.cache()
        prob = {r["problem"]: r["count"] for r in c.groupBy("problem").count().collect()}
        fixed = c.filter(F.col("problem").isNull()).agg(
            F.sum(F.when(F.col("district") != F.col("district_clean"), 1).otherwise(0)).alias("district_fixed"),
            F.sum(F.when(F.col("recommended_crop") != F.col("crop_clean"), 1).otherwise(0)).alias("crop_fixed"),
        ).first().asDict()
        req = (c.filter(F.col("problem").isNull())
               .select("request_id", "farmer_id", F.col("ts").alias("request_ts"),
                       F.col("district_clean").alias("district"),
                       F.col("sowing_month").cast("int").alias("sowing_month"),
                       F.col("area").alias("field_area_ha"),
                       F.col("crop_clean").alias("recommended_crop"), "alternative_1", "alternative_2",
                       F.col("predicted_yield_kg_ha").cast("double").alias("predicted_yield_kg_ha"),
                       F.col("predicted_profit_ha").cast("double").alias("predicted_profit_ha"),
                       "channel", "language")
               .withColumn("year", F.year("request_ts")).withColumn("month", F.month("request_ts")))
        req_path = f"{lake}/clean/advisory_requests"
        req.write.mode("overwrite").partitionBy("year", "month").parquet(req_path)

        # harvests: duplicates, impossible yields, missing price (imputed from mandi)
        h_dedup = harv_raw.dropDuplicates()
        n_h_dedup = h_dedup.count()
        base = crops.select(F.col("crop").alias("c"), "base_yield_kg_ha")
        h = (h_dedup.join(F.broadcast(base), h_dedup.crop == F.col("c"), "left").drop("c")
             .withColumn("yield_kg_ha", F.col("yield_kg_ha").cast("double"))
             .withColumn("price", F.expr("try_cast(price_per_quintal as double)"))
             .withColumn("area_ha", F.col("area_ha").cast("double"))
             .withColumn("sowing_date", F.to_date("sowing_date"))
             .withColumn("harvest_date", F.to_date("harvest_date")))
        h = h.withColumn("problem", F.when((F.col("yield_kg_ha") <= 0) |
                                           (F.col("yield_kg_ha") > 3 * F.col("base_yield_kg_ha")), "yield_outlier"))
        n_outlier = h.filter(F.col("problem").isNotNull()).count()
        h = h.filter(F.col("problem").isNull()).drop("problem")
        mandi_m = (mandi.withColumn("ym", F.date_trunc("month", "date"))
                   .groupBy("district", "crop", "ym")
                   .agg(F.percentile_approx("modal_price", 0.5).alias("median_price")))
        h = (h.withColumn("ym", F.date_trunc("month", "harvest_date"))
             .join(mandi_m, ["district", "crop", "ym"], "left"))
        n_missing_price = h.filter(F.col("price").isNull()).count()
        h = (h.withColumn("price_imputed", F.col("price").isNull())
             .withColumn("price", F.coalesce("price", "median_price").cast("double"))
             .withColumn("cost", F.col("cost").cast("double"))
             .withColumn("revenue", F.col("yield_kg_ha") / 100 * F.col("price") * F.col("area_ha"))
             .withColumn("profit", F.col("revenue") - F.col("cost"))
             .withColumn("profit_ha", F.col("profit") / F.col("area_ha"))
             .withColumn("yield_ratio", F.col("yield_kg_ha") / F.col("base_yield_kg_ha"))
             .withColumn("followed", F.col("followed_advice") == "true")
             .withColumn("rain_year", F.when(F.month("sowing_date") <= 3, F.year("sowing_date") - 1)
                         .otherwise(F.year("sowing_date")))
             .drop("ym", "median_price", "price_per_quintal", "followed_advice")
             .withColumn("hyear", F.year("harvest_date")))
        h.write.mode("overwrite").partitionBy("hyear").parquet(f"{lake}/clean/harvests")
        mandi.write.mode("overwrite").partitionBy("crop").parquet(f"{lake}/clean/mandi_prices")
        weather.write.mode("overwrite").parquet(f"{lake}/clean/weather")
        c.unpersist()

        removed = {k: v for k, v in prob.items() if k is not None}
        cleaning = dict(
            raw_rows=raw_counts["advisory_requests"],
            exact_duplicates=raw_counts["advisory_requests"] - n_dedup,
            **{k: removed.get(k, 0) for k in ["missing_farmer", "broken_timestamp", "missing_area",
                                               "negative_area", "area_over_100ha", "unknown_district",
                                               "unknown_crop"]},
            district_names_fixed=fixed["district_fixed"], crop_names_fixed=fixed["crop_fixed"],
            clean_rows=prob.get(None, 0),
            harvest_raw=raw_counts["harvests"], harvest_duplicates=raw_counts["harvests"] - n_h_dedup,
            harvest_yield_outliers=n_outlier, harvest_prices_imputed=n_missing_price,
        )
        cleaning["total_removed"] = cleaning["raw_rows"] - cleaning["clean_rows"]
        cleaning["removed_pct"] = round(100 * cleaning["total_removed"] / cleaning["raw_rows"], 3)
        cleaning["harvest_clean"] = cleaning["harvest_raw"] - cleaning["harvest_duplicates"] - n_outlier
        man_path = os.path.join(inp, "_manifest.json")
        if os.path.exists(man_path):
            man = json.load(open(man_path))
            cleaning["injected"] = man["dirty_advisory_requests"]
            cleaning["injected_harvest"] = man["dirty_harvests"]
            cleaning["generated_seconds"] = man.get("seconds")
        RESULTS["cleaning"] = cleaning
        print("[batch] cleaning:", cleaning)

    # ------------------------------------------------------------------ read back from the lake
    req = spark.read.parquet(req_path).cache()
    h = spark.read.parquet(f"{lake}/clean/harvests").cache()
    n_req = req.count()
    n_h = h.count()
    dist_b = F.broadcast(districts)
    crops_b = F.broadcast(crops)
    req.createOrReplaceTempView("requests")
    h.createOrReplaceTempView("harvests")
    weather.createOrReplaceTempView("weather")
    districts.createOrReplaceTempView("districts")
    crops.createOrReplaceTempView("crops")
    farmers.createOrReplaceTempView("farmers")

    RESULTS["dataset"] = dict(
        raw=raw_counts,
        raw_csv_mb=dict(advisory_requests=dir_size_mb(f"{inp}/advisory_requests"),
                        harvests=dir_size_mb(f"{inp}/harvests"),
                        mandi_prices=dir_size_mb(f"{inp}/mandi_prices")) if not inp.startswith("hdfs") else {},
        parquet_mb=dict(advisory_requests=dir_size_mb(req_path), harvests=dir_size_mb(f"{lake}/clean/harvests"),
                        mandi_prices=dir_size_mb(f"{lake}/clean/mandi_prices")) if not lake.startswith("hdfs") else {},
        parquet_partitions=sum(1 for y in os.scandir(req_path) if y.is_dir() for m in os.scandir(y.path) if m.is_dir()) if not lake.startswith("hdfs") else None,
        period=["2024-01-01", "2026-11-30"],
    )

    # ------------------------------------------------------------------ 3. KPIs
    with step("kpis"):
        k1 = req.agg(F.count("*").alias("requests"), F.countDistinct("farmer_id").alias("active_farmers"),
                     F.sum("field_area_ha").alias("area_advised_ha"),
                     F.countDistinct("district").alias("districts"),
                     F.countDistinct("recommended_crop").alias("crops_recommended")).first().asDict()
        k2 = h.agg(F.count("*").alias("harvests"), F.avg(F.col("followed").cast("int")).alias("follow_rate"),
                   F.sum("area_ha").alias("harvest_area_ha"), F.sum("revenue").alias("revenue"),
                   F.sum("profit").alias("profit"),
                   F.sum(F.col("yield_kg_ha") * F.col("area_ha")).alias("production_kg")).first().asDict()
        k3 = orders.agg(F.count("*").alias("orders"), F.sum("quantity").alias("units"),
                        F.sum("amount").alias("order_value")).first().asDict()
        RESULTS["kpis"] = {**k1, **k2, **k3, "farmers": raw_counts["farmers"],
                           "production_tonnes": k2["production_kg"] / 1000}

    # ------------------------------------------------------------------ 4. analytics
    with step("trends & seasons"):
        mon = (req.groupBy(F.trunc("request_ts", "month").alias("month"))
               .agg(F.count("*").alias("requests"), F.countDistinct("farmer_id").alias("farmers"),
                    F.round(F.sum("field_area_ha"), 1).alias("area_ha")).orderBy("month"))
        w = Window.orderBy("month")
        mon = mon.withColumn("mom_pct", F.round(100 * (F.col("requests") / F.lag("requests").over(w) - 1), 1))
        RESULTS["monthly"] = rows(mon)
        RESULTS["yearly"] = rows(req.groupBy("year").agg(F.count("*").alias("requests"),
                                                         F.countDistinct("farmer_id").alias("farmers"))
                                 .orderBy("year"))
        season = F.when(F.col("sowing_month").between(5, 9), "Kharif").when(
            F.col("sowing_month").between(10, 12), "Rabi").otherwise("Summer")
        RESULTS["sowing_months"] = rows(req.groupBy("sowing_month").agg(F.count("*").alias("requests"))
                                        .withColumn("season", season).orderBy("sowing_month"))
        lead = ((F.col("sowing_month") - F.col("month") + 12) % 12)
        RESULTS["lead_time"] = rows(req.groupBy(lead.alias("months_ahead")).count().orderBy("months_ahead"))
        RESULTS["heatmap"] = rows(req.groupBy(F.dayofweek("request_ts").alias("dow"),
                                              F.hour("request_ts").alias("hour")).count()
                                  .orderBy("dow", "hour"))
        RESULTS["channels"] = rows(req.groupBy("channel", F.hour("request_ts").alias("hour")).count()
                                   .orderBy("channel", "hour"))
        RESULTS["channel_share"] = rows(req.groupBy("channel").count().orderBy(F.desc("count")))
        RESULTS["languages"] = rows(req.groupBy("language").count().orderBy(F.desc("count")))
        # Spark SQL: window function to find the top recommended crop per season
        RESULTS["top_crops_by_season"] = rows(spark.sql("""
            WITH s AS (
              SELECT CASE WHEN sowing_month BETWEEN 5 AND 9 THEN 'Kharif'
                          WHEN sowing_month BETWEEN 10 AND 12 THEN 'Rabi' ELSE 'Summer' END AS season,
                     recommended_crop, COUNT(*) AS n
              FROM requests GROUP BY 1, 2)
            SELECT season, recommended_crop, n, rnk FROM (
              SELECT *, RANK() OVER (PARTITION BY season ORDER BY n DESC) AS rnk FROM s) t
            WHERE rnk <= 5 ORDER BY season, rnk"""))
        RESULTS["recommended_crops"] = rows(req.groupBy("recommended_crop").count().orderBy(F.desc("count")))

    with step("districts"):
        d_req = req.groupBy("district").agg(F.count("*").alias("requests"),
                                            F.countDistinct("farmer_id").alias("farmers"),
                                            F.round(F.sum("field_area_ha")).alias("area_ha"))
        d_h = h.groupBy("district").agg(F.count("*").alias("harvests"),
                                        F.avg("profit_ha").alias("avg_profit_ha"),
                                        F.avg(F.col("followed").cast("int")).alias("follow_rate"),
                                        F.avg("yield_ratio").alias("avg_yield_ratio"))
        top = (req.groupBy("district", "recommended_crop").count()
               .withColumn("r", F.row_number().over(Window.partitionBy("district").orderBy(F.desc("count"))))
               .filter("r = 1").select("district", F.col("recommended_crop").alias("top_crop")))
        g = (req.filter(F.col("year").isin(2024, 2025)).groupBy("district")
             .agg(F.sum(F.when(F.col("year") == 2024, 1)).alias("y24"),
                  F.sum(F.when(F.col("year") == 2025, 1)).alias("y25"))
             .withColumn("growth_24_25_pct", F.round(100 * (F.col("y25") / F.col("y24") - 1), 1))
             .select("district", "growth_24_25_pct"))
        dd = (d_req.join(d_h, "district").join(top, "district").join(g, "district")
              .join(dist_b, "district").orderBy(F.desc("requests")))
        RESULTS["districts"] = rows(dd)

    with step("crop economics & advice uplift"):
        econ = (h.groupBy("crop").agg(
            F.count("*").alias("harvests"), F.avg("yield_kg_ha").alias("avg_yield_kg_ha"),
            F.avg("profit_ha").alias("avg_profit_ha"),
            F.percentile_approx("profit_ha", 0.5).alias("median_profit_ha"),
            (F.stddev("profit_ha") / F.abs(F.avg("profit_ha"))).alias("profit_cv"),
            F.avg(F.when(F.col("profit") < 0, 1).otherwise(0)).alias("loss_share"),
            F.avg("price").alias("avg_price_q"))
            .join(crops_b.select("crop", "water", "crop_group", "base_yield_kg_ha"), "crop")
            .orderBy(F.desc("avg_profit_ha")))
        RESULTS["crops"] = rows(econ)
        up = h.groupBy("followed").agg(F.count("*").alias("harvests"), F.avg("yield_ratio").alias("yield_ratio"),
                                       F.avg("profit_ha").alias("profit_ha"),
                                       F.avg(F.when(F.col("profit") < 0, 1).otherwise(0)).alias("loss_share"))
        RESULTS["uplift"] = rows(up.orderBy("followed"))
        # same crop, followed vs not -> fair comparison
        pc = (h.groupBy("crop").pivot("followed", [True, False]).agg(F.avg("yield_ratio"))
              .withColumnRenamed("true", "followed_ratio").withColumnRenamed("false", "not_followed_ratio")
              .join(h.groupBy("crop").pivot("followed", [True, False]).count()
                    .withColumnRenamed("true", "n_followed").withColumnRenamed("false", "n_not"), "crop")
              .filter("n_followed >= 200 AND n_not >= 200")
              .withColumn("uplift_pct", F.round(100 * (F.col("followed_ratio") / F.col("not_followed_ratio") - 1), 1))
              .orderBy(F.desc("uplift_pct")))
        RESULTS["uplift_by_crop"] = rows(pc)
        RESULTS["season_profit"] = rows(h.groupBy("season", "irrigation").agg(
            F.count("*").alias("harvests"), F.avg("profit_ha").alias("avg_profit_ha"),
            F.avg("yield_ratio").alias("yield_ratio")).orderBy("season", "irrigation"))

    with step("drought (Spark SQL)"):
        drought = spark.sql("""
            WITH rain AS (
              SELECT w.district, year(w.date) AS yr, SUM(w.rainfall_mm) / MAX(d.normal_monsoon_mm) AS rain_ratio
              FROM weather w JOIN districts d ON w.district = d.district
              WHERE month(w.date) BETWEEN 6 AND 9
              GROUP BY w.district, year(w.date)),
            yld AS (
              SELECT district, rain_year AS yr,
                     AVG(CASE WHEN irrigation = 'Rainfed' THEN yield_ratio END) AS rainfed_yield,
                     AVG(CASE WHEN irrigation <> 'Rainfed' THEN yield_ratio END) AS irrigated_yield,
                     COUNT(*) AS n
              FROM harvests WHERE season = 'Kharif' GROUP BY district, rain_year)
            SELECT r.district, d.region, r.yr, r.rain_ratio, y.rainfed_yield, y.irrigated_yield, y.n
            FROM rain r JOIN yld y ON r.district = y.district AND r.yr = y.yr
            JOIN districts d ON d.district = r.district
            ORDER BY r.district, r.yr""")
        drought.createOrReplaceTempView("drought")
        RESULTS["drought_district"] = rows(drought)
        RESULTS["drought_region"] = rows(spark.sql("""
            SELECT * FROM (SELECT region, yr, rain_ratio, rainfed_yield, irrigated_yield FROM drought)
            PIVOT (AVG(rain_ratio) AS rain, AVG(rainfed_yield) AS rainfed, AVG(irrigated_yield) AS irrigated
                   FOR yr IN (2024, 2025, 2026))
            ORDER BY region"""))
        RESULTS["rain_yield_corr"] = drought.stat.corr("rain_ratio", "rainfed_yield")

    with step("mandi prices"):
        state = (mandi.groupBy("crop", "date").agg(F.avg("modal_price").alias("price"),
                                                   F.sum("arrivals_tonnes").alias("arrivals")))
        wc = Window.partitionBy("crop").orderBy("date")
        state = (state.withColumn("ma7", F.avg("price").over(wc.rowsBetween(-6, 0)))
                 .withColumn("ma90", F.avg("price").over(wc.rowsBetween(-89, 0)))
                 .withColumn("ratio", F.col("ma7") / F.col("ma90"))
                 .withColumn("rn", F.row_number().over(wc)))
        spikes = state.filter("rn > 90 AND ratio >= 1.25")
        # gaps and islands: consecutive spike days form one episode
        we = Window.partitionBy("crop").orderBy("date")
        spikes = spikes.withColumn("grp", F.col("rn") - F.row_number().over(we))
        ep = (spikes.groupBy("crop", "grp").agg(F.min("date").alias("start"), F.max("date").alias("end"),
                                               F.max("ratio").alias("peak_ratio"), F.max("price").alias("peak_price"),
                                               F.count("*").alias("days"))
              .filter("days >= 5").drop("grp").orderBy("start"))
        RESULTS["price_spikes"] = rows(ep)
        key = ["Onion", "Tomato", "Tur (Red Gram)", "Cotton", "Rice (Paddy)", "Ragi (Finger Millet)",
               "Groundnut", "Maize"]
        RESULTS["price_monthly"] = rows(state.filter(F.col("crop").isin(key))
                                        .groupBy("crop", F.trunc("date", "month").alias("month"))
                                        .agg(F.avg("price").alias("price"), F.sum("arrivals").alias("arrivals"))
                                        .orderBy("crop", "month"))
        last = state.agg(F.max("date")).first()[0]
        trend = (state.withColumn("period", F.when(F.col("date") > F.date_sub(F.lit(last), 365), "last")
                                  .when(F.col("date") > F.date_sub(F.lit(last), 730), "prev"))
                 .filter(F.col("period").isNotNull())
                 .groupBy("crop").pivot("period", ["last", "prev"]).agg(F.avg("price"))
                 .withColumn("price_change_pct", 100 * (F.col("last") / F.col("prev") - 1)))
        vol = state.groupBy("crop").agg((F.stddev("price") / F.avg("price")).alias("volatility"),
                                        F.avg("price").alias("avg_price"))
        RESULTS["price_trend"] = rows(trend.join(vol, "crop").orderBy(F.desc("volatility")))

    with step("products & cohorts"):
        o = orders.join(F.broadcast(products), "product_id")
        RESULTS["products"] = rows(o.groupBy("product_id", "name", "image", "unit", "price", "organic")
                                   .agg(F.count("*").alias("orders"), F.sum("quantity").alias("units"),
                                        F.sum("amount").alias("revenue")).orderBy(F.desc("revenue")))
        RESULTS["organic_share"] = rows(o.groupBy(F.year("order_ts").alias("year"))
                                        .agg(F.avg(F.col("organic").cast("int")).alias("organic_share"),
                                             F.count("*").alias("orders")).orderBy("year"))
        RESULTS["orders_monthly"] = rows(o.groupBy(F.trunc("order_ts", "month").alias("month"))
                                         .agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue"))
                                         .orderBy("month"))
        RESULTS["order_channels"] = rows(o.groupBy("channel").count())
        act26 = req.filter("year = 2026").select("farmer_id").distinct().withColumn("active26", F.lit(1))
        coh = (farmers.withColumn("cohort", F.concat(F.year("signup_date").cast("string"), F.lit("-Q"),
                                                     F.quarter("signup_date").cast("string")))
               .join(act26, "farmer_id", "left")
               .groupBy("cohort").agg(F.count("*").alias("farmers"),
                                      F.avg(F.coalesce("active26", F.lit(0))).alias("active_2026"))
               .orderBy("cohort"))
        RESULTS["cohorts"] = rows(coh)
        RESULTS["leaderboard"] = rows(
            h.groupBy("farmer_id", "district").agg(F.count("*").alias("harvests"),
                                                   F.sum("profit").alias("profit"),
                                                   F.avg(F.col("followed").cast("int")).alias("follow_rate"))
            .orderBy(F.desc("profit")).limit(10))

    # ------------------------------------------------------------------ 5. ML: K-Means
    with step("kmeans segments"):
        grp = crops.select("crop", "crop_group")
        hf = (h.join(F.broadcast(grp), "crop")
              .groupBy("farmer_id").agg(
                  F.count("*").alias("n_harvests"),
                  F.avg(F.col("crop_group").isin("millet", "pulse").cast("int")).alias("millet_pulse_share"),
                  F.avg((F.col("crop_group") == "grain").cast("int")).alias("grain_share"),
                  F.avg(F.col("crop_group").isin("cash", "oilseed").cast("int")).alias("cash_share"),
                  F.avg(F.col("crop_group").isin("horti", "plantation").cast("int")).alias("horti_share"),
                  F.avg(F.col("followed").cast("int")).alias("follow_rate"),
                  F.avg("profit_ha").alias("avg_profit_ha")))
        rf_ = req.groupBy("farmer_id").agg(F.count("*").alias("n_requests"))
        feat = (hf.filter("n_harvests >= 3").join(rf_, "farmer_id")
                .join(farmers.select("farmer_id", "land_ha", "irrigation", "district"), "farmer_id")
                .withColumn("log_requests", F.log1p("n_requests"))
                .withColumn("log_land", F.log1p("land_ha"))
                .withColumn("irrigated", (F.col("irrigation") != "Rainfed").cast("double")))
        cols = ["log_requests", "log_land", "irrigated", "millet_pulse_share", "grain_share",
                "cash_share", "horti_share"]
        va = VectorAssembler(inputCols=cols, outputCol="raw")
        sc = StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)
        fv = va.transform(feat)
        fv = sc.fit(fv).transform(fv).cache()
        n_km = fv.count()
        ev = ClusteringEvaluator(featuresCol="features", predictionCol="prediction")
        sel, fits = [], {}
        for k in range(2, 8):
            m = KMeans(k=k, seed=42, featuresCol="features", maxIter=40).fit(fv)
            p = m.transform(fv)
            s = ev.evaluate(p)
            fits[k] = (m, p, s)
            sel.append(dict(k=k, silhouette=round(s, 4), wssse=round(m.summary.trainingCost, 1)))
            print(f"[batch]   k={k} silhouette={s:.4f} wssse={m.summary.trainingCost:,.0f}")
        # choose k: elbow = first k where one more cluster cuts WSSSE by less than 10%,
        # accepted if its silhouette is within 0.01 of the best; otherwise the best silhouette wins
        for i, r in enumerate(sel[:-1]):
            r["wssse_drop_next_pct"] = round(100 * (r["wssse"] - sel[i + 1]["wssse"]) / r["wssse"], 1)
        best_sil = max(sel, key=lambda r: r["silhouette"])
        elbow = next((r for r in sel[:-1] if r["wssse_drop_next_pct"] < 10), best_sil)
        chosen = elbow if elbow["silhouette"] >= best_sil["silhouette"] - 0.01 else best_sil
        k = chosen["k"]
        model, pred, s = fits[k]
        rule = (f"elbow at k={elbow['k']} (next cluster cuts WSSSE by {elbow.get('wssse_drop_next_pct')}%), "
                f"silhouette {elbow['silhouette']} vs best {best_sil['silhouette']} at k={best_sil['k']}")
        print(f"[batch]   chosen k={k}: {rule}")
        prof = rows(pred.groupBy("prediction").agg(
            F.count("*").alias("farmers"), F.avg("n_requests").alias("avg_requests"),
            F.avg("land_ha").alias("avg_land_ha"), F.avg("irrigated").alias("irrigated_share"),
            F.avg("millet_pulse_share").alias("millet_pulse_share"), F.avg("grain_share").alias("grain_share"),
            F.avg("cash_share").alias("cash_share"), F.avg("horti_share").alias("horti_share"),
            F.avg("follow_rate").alias("follow_rate"), F.avg("avg_profit_ha").alias("avg_profit_ha"))
            .orderBy("prediction"))
        # name each cluster by its strongest crop group
        names = {"horti_share": "Horticulture Growers", "cash_share": "Commercial Cash-Crop Farmers",
                 "grain_share": "Irrigated Grain Growers", "millet_pulse_share": "Rainfed Smallholders"}
        used = set()
        for p_ in sorted(prof, key=lambda r: -max(r[c] for c in names)):
            order = sorted(names, key=lambda c: -p_[c])
            label = next((names[c] for c in order if names[c] not in used), f"Segment {p_['prediction']}")
            used.add(label)
            p_["segment"] = label
        # check against the hidden personas (only possible because the data is synthetic)
        truth_path = os.path.join(inp, "_truth", "farmer_personas.csv")
        purity = None
        if os.path.exists(truth_path):
            truth = spark.read.csv(truth_path, header=True)
            ct = pred.join(truth, "farmer_id").groupBy("prediction", "persona").count()
            mx = ct.groupBy("prediction").agg(F.max("count").alias("m"), F.sum("count").alias("t"))
            purity = mx.agg(F.sum("m") / F.sum("t")).first()[0]
            RESULTS["kmeans_vs_truth"] = rows(ct.orderBy("prediction", F.desc("count")))
        RESULTS["kmeans_selection"] = sel
        RESULTS["segments"] = dict(best_k=k, silhouette=round(s, 4), farmers_clustered=n_km, rule=rule,
                                   features=cols, purity_vs_hidden_personas=purity, profiles=prof)
        fv.unpersist()

    # ------------------------------------------------------------------ 5b. ML: Random Forest yield model
    with step("random forest yield model"):
        rain = spark.sql("""SELECT w.district, year(w.date) AS rain_year,
                                   SUM(w.rainfall_mm) / MAX(d.normal_monsoon_mm) AS rain_ratio
                            FROM weather w JOIN districts d ON w.district = d.district
                            WHERE month(w.date) BETWEEN 6 AND 9 GROUP BY w.district, year(w.date)""")
        md = (h.join(F.broadcast(rain), ["district", "rain_year"], "left")
              .join(dist_b.select("district", "soil", "region"), "district")
              .withColumn("rain_ratio", F.coalesce("rain_ratio", F.lit(1.0)))
              .withColumn("sow_month", F.month("sowing_date").cast("double"))
              .withColumn("followed_d", F.col("followed").cast("double"))
              .withColumn("log_area", F.log1p("area_ha"))
              .select("crop", "district", "soil", "region", "irrigation", "season", "rain_ratio", "sow_month",
                      "followed_d", "log_area", "yield_ratio", "base_yield_kg_ha", "yield_kg_ha"))
        cats = ["crop", "district", "soil", "region", "irrigation", "season"]
        for ccol in cats:
            md = StringIndexer(inputCol=ccol, outputCol=ccol + "_idx").fit(md).transform(md)
        fcols = [c + "_idx" for c in cats] + ["rain_ratio", "sow_month", "followed_d", "log_area"]
        md = VectorAssembler(inputCols=fcols, outputCol="features").transform(md)
        train, test = md.randomSplit([0.8, 0.2], seed=42)
        train = train.cache()
        rf = RandomForestRegressor(featuresCol="features", labelCol="yield_ratio", numTrees=a.rf_trees,
                                   maxDepth=10, maxBins=40, seed=42, subsamplingRate=0.8)
        t_fit = time.time()
        rfm = rf.fit(train)
        fit_s = round(time.time() - t_fit, 1)
        pr = rfm.transform(test).withColumn("pred_yield", F.col("prediction") * F.col("base_yield_kg_ha"))
        r2 = RegressionEvaluator(labelCol="yield_ratio", metricName="r2").evaluate(pr)
        rmse = RegressionEvaluator(labelCol="yield_ratio", metricName="rmse").evaluate(pr)
        r2_abs = RegressionEvaluator(labelCol="yield_kg_ha", predictionCol="pred_yield", metricName="r2").evaluate(pr)
        err = pr.withColumn("ape", F.abs(F.col("pred_yield") - F.col("yield_kg_ha")) / F.col("yield_kg_ha"))
        e = err.agg(F.avg("ape").alias("mape"),
                    F.avg((F.col("ape") <= 0.10).cast("int")).alias("within_10"),
                    F.avg((F.col("ape") <= 0.15).cast("int")).alias("within_15"),
                    F.avg((F.col("ape") <= 0.20).cast("int")).alias("within_20")).first().asDict()
        # baseline: crop average ratio
        cm = train.groupBy("crop").agg(F.avg("yield_ratio").alias("b"))
        bl = test.join(cm, "crop").withColumn("bp", F.col("b"))
        r2_base = RegressionEvaluator(labelCol="yield_ratio", predictionCol="bp", metricName="r2").evaluate(bl)
        imp = sorted(zip(fcols, rfm.featureImportances.toArray().tolist()), key=lambda x: -x[1])
        RESULTS["yield_model"] = dict(
            algorithm="RandomForestRegressor", trees=a.rf_trees, max_depth=10,
            train_rows=train.count(), test_rows=test.count(), fit_seconds=fit_s,
            label="yield_kg_ha / crop base yield", r2=round(r2, 4), rmse=round(rmse, 4),
            r2_absolute_yield=round(r2_abs, 4), mape=round(e["mape"], 4),
            within_10pct=round(e["within_10"], 4), within_15pct=round(e["within_15"], 4),
            within_20pct=round(e["within_20"], 4), baseline_r2_crop_mean=round(r2_base, 4),
            importances=[dict(feature=f.replace("_idx", "").replace("_d", ""), importance=round(v, 4)) for f, v in imp])
        train.unpersist()
        print("[batch] yield model:", {k: v for k, v in RESULTS["yield_model"].items() if k != "importances"})

    # ------------------------------------------------------------------ 6. crop-advisor DB for the website
    with step("crop advisor database"):
        recent = h.filter(F.col("harvest_date") >= F.lit("2025-01-01"))
        by_dm = (recent.withColumn("sm", F.month("sowing_date"))
                 .groupBy("district", "sm", "crop").agg(F.count("*").alias("n"), F.avg("yield_kg_ha").alias("y"),
                                                        F.avg("profit_ha").alias("p"), F.avg(F.col("cost") / F.col("area_ha")).alias("k"),
                                                        (F.stddev("profit_ha") / F.abs(F.avg("profit_ha"))).alias("cv")))
        by_dc = h.groupBy("district", "crop").agg(F.count("*").alias("n"), F.avg("yield_kg_ha").alias("y"),
                                                  F.avg("profit_ha").alias("p"), F.avg(F.col("cost") / F.col("area_ha")).alias("k"),
                                                  (F.stddev("profit_ha") / F.abs(F.avg("profit_ha"))).alias("cv"))
        by_rc = (h.join(dist_b.select("district", "region"), "district").groupBy("region", "crop")
                 .agg(F.count("*").alias("n"), F.avg("yield_kg_ha").alias("y"), F.avg("profit_ha").alias("p"), F.avg(F.col("cost") / F.col("area_ha")).alias("k"),
                      (F.stddev("profit_ha") / F.abs(F.avg("profit_ha"))).alias("cv")))
        dm = {(r["district"], r["sm"], r["crop"]): r for r in by_dm.collect()}
        dc = {(r["district"], r["crop"]): r for r in by_dc.collect()}
        rc = {(r["region"], r["crop"]): r for r in by_rc.collect()}
        trend = {r["crop"]: r["price_change_pct"] for r in RESULTS["price_trend"]}

        def demand(ch):
            if ch is None:
                return "Medium"
            return "Very High" if ch > 10 else "High" if ch > 6 else "Medium" if ch > 0 else "Low"

        def risk(cv):
            if cv is None or cv != cv:
                return "Medium"
            return "Low" if cv < 0.55 else "Medium" if cv < 0.7 else "High"

        def window_for(sow_months, m):
            """Contiguous sowing window that contains month m (or the next sowing month)."""
            ms = set(sow_months)
            start = m if m in ms else next((x for x in [(m + i - 1) % 12 + 1 for i in range(1, 13)] if x in ms), m)
            lo = start
            while ((lo - 2) % 12 + 1) in ms and ((lo - 2) % 12 + 1) != start:
                lo = (lo - 2) % 12 + 1
            hi = start
            while (hi % 12 + 1) in ms and (hi % 12 + 1) != lo:
                hi = hi % 12 + 1
            return lo, hi, start

        def mlabel(a, b):
            return MON3[a - 1] if a == b else f"{MON3[a - 1]}-{MON3[b - 1]}"

        db = {}
        n_cells = 0
        for dist in DISTRICT_NAMES:
            region, soil = DISTRICT[dist]["region"], DISTRICT[dist]["soil"]
            db[dist] = {}
            for m in range(1, 13):
                cands = crops_for(dist, m) or crops_for(dist, m % 12 + 1)
                items = []
                for crop in cands:
                    s_ = None
                    src = None
                    for key, table, label in (((dist, m, crop), dm, "district-month"),
                                              ((dist, crop), dc, "district"), ((region, crop), rc, "region")):
                        r = table.get(key)
                        if r and r["n"] >= 15:
                            s_, src = r, label
                            break
                    if not s_:
                        continue
                    cr = CROP[crop]
                    lo, hi, start = window_for(cr["sow"], m)
                    h1 = (start - 1 + round(cr["days"] / 30)) % 12 + 1
                    items.append(dict(crop=crop, yield_=round(s_["y"]), profit=round(s_["p"]), cost=round(s_["k"]),
                                      planting=mlabel(lo, hi), harvesting=mlabel(h1, h1 % 12 + 1),
                                      duration_days=cr["days"],
                                      water=cr["water"], demand=demand(trend.get(crop)),
                                      risk=risk(s_["cv"]), soil=soil, samples=s_["n"], source=src))
                # risk-adjusted score: profit scaled by market demand and by risk
                dm = {"Very High": 1.15, "High": 1.05, "Medium": 1.0, "Low": 0.85}
                rm = {"Low": 1.0, "Medium": 0.85, "High": 0.65}
                items.sort(key=lambda x: -(x["profit"] * dm[x["demand"]] * rm[x["risk"]]))
                for it in items:
                    it["yield"] = it.pop("yield_")
                db[dist][MONTHS[m - 1]] = items[:4]
                n_cells += 1
        RESULTS["crop_db_cells"] = n_cells
        with open(os.path.join(out, "crop_db.js"), "w") as f:
            f.write("// Generated by bda/batch_analytics.py on " + datetime.now().isoformat(timespec="seconds") +
                    "\n// Crop advisor database: 30 districts x 12 sowing months, from Spark harvest analytics.\n")
            f.write("window.YW_CROP_DB = " + json.dumps(db, separators=(",", ":")) + ";\n")
            ym = RESULTS["yield_model"]
            upl = {r["followed"]: r for r in RESULTS["uplift"]}
            stats = dict(crops=len(CROP), districts=len(DISTRICT_NAMES), farmers=RESULTS["kpis"]["farmers"],
                         active_farmers=RESULTS["kpis"]["active_farmers"], requests=RESULTS["kpis"]["requests"],
                         harvests=n_h, within_20pct=ym["within_20pct"], r2=ym["r2"],
                         advice_yield_uplift_pct=round(100 * (upl[True]["yield_ratio"] / upl[False]["yield_ratio"] - 1), 1),
                         updated=datetime.now().strftime("%d %b %Y"))
            f.write("window.YW_STATS = " + json.dumps(stats) + ";\n")
        # the same data as JSON for the serverless API (api/advice.js, api/results/[name].js)
        with open(os.path.join(out, "json", "crop_db.json"), "w") as f:
            json.dump(db, f, separators=(",", ":"))
        with open(os.path.join(out, "json", "app_stats.json"), "w") as f:
            json.dump(stats, f, indent=1)

    # ------------------------------------------------------------------ export
    TIMINGS["total"] = round(time.time() - t_all, 1)
    RESULTS["timings"] = TIMINGS
    RESULTS["run"] = dict(spark_version=spark.version, master=spark.sparkContext.master,
                          cores=spark.sparkContext.defaultParallelism,
                          finished=datetime.now().isoformat(timespec="seconds"),
                          clean_requests=n_req, clean_harvests=n_h)
    for k, v in RESULTS.items():
        with open(os.path.join(out, "json", f"{k}.json"), "w") as f:
            json.dump(v, f, indent=1, default=str)
    with open(os.path.join(out, "dashboard_data.js"), "w") as f:
        f.write("// Generated by bda/batch_analytics.py\nwindow.YW_DATA = ")
        json.dump(RESULTS, f, separators=(",", ":"), default=str)
        f.write(";\n")
    print(f"[batch] wrote {len(RESULTS)} result sets to {out}")
    print("[batch] timings:", TIMINGS)
    spark.stop()


if __name__ == "__main__":
    main()
