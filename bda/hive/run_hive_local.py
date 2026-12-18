"""
Run the Hive scripts locally through Spark's Hive support (embedded Derby metastore),
so no Hive server is needed on the laptop.

  python hive/run_hive_local.py                 # create tables + run the 10 queries
  python hive/run_hive_local.py --queries-only  # just the queries (tables already exist)

Differences from a real Hive server:
  * Q9 bucket sampling (TABLESAMPLE ... ON farmer_id) is Hive-only -> skipped here
  * the bucketed ORC table is written by Spark (buckets are honoured on a Hive server)
"""
import argparse
import json
import os
import re
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from spark_utils import BASE, get_spark  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


def statements(path, subs):
    text = open(path, encoding="utf-8").read()
    for k, v in subs.items():
        text = text.replace(k, v)
    out, buf, title = [], [], None
    for line in text.splitlines():
        s = line.strip()
        m = re.match(r"--\s*(Q\d+.*)", s)
        if m:
            title = m.group(1)
        if s.startswith("--") or not s:
            continue
        buf.append(line)
        if s.endswith(";"):
            out.append((title, "\n".join(buf).rstrip().rstrip(";")))
            buf, title = [], None if not title else title
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries-only", action="store_true")
    ap.add_argument("--data", default=os.path.join(BASE, "data"))
    ap.add_argument("--lake", default=os.path.join(BASE, "lake"))
    a = ap.parse_args()
    fwd = lambda p: p.replace("\\", "/")

    # Hive text tables need a folder per table.  Spark's local Hive reader ignores
    # 'skip.header.line.count', so it gets header-free copies under lake/hive_raw/<table>/
    # (a real Hive server reads the original files and skips the header itself).
    hive_raw = os.path.join(a.lake, "hive_raw")

    def copy_headerless(src_files, table):
        dst = os.path.join(hive_raw, table)
        shutil.rmtree(dst, ignore_errors=True)
        os.makedirs(dst)
        for src in src_files:
            with open(src, encoding="utf-8") as fi, open(os.path.join(dst, os.path.basename(src)), "w", encoding="utf-8") as fo:
                next(fi, None)
                shutil.copyfileobj(fi, fo, 1 << 20)

    if not a.queries_only:
        for t in ("farmers", "districts", "products"):
            copy_headerless([os.path.join(a.data, f"{t}.csv")], t)
        for t in ("advisory_requests", "orders"):
            folder = os.path.join(a.data, t)
            copy_headerless(sorted(os.path.join(folder, f) for f in os.listdir(folder) if f.endswith(".csv")), t)
    subs = {"${RAW}": fwd(hive_raw), "${LAKE}": fwd(a.lake)}
    spark = get_spark("YieldWise-Hive", hive=True)
    if not a.queries_only:
        t0 = time.time()
        for _, sql in statements(os.path.join(HERE, "01_create_tables.hql"), subs):
            first = " ".join(sql.split())[:90]
            print(f"[hive] {first}")
            spark.sql(sql)
        print(f"[hive] tables created in {time.time() - t0:.1f} s")
        for t in ("raw_advisory_requests", "advisory_requests", "harvests_parquet", "harvest_fact",
                  "farmers", "orders"):
            print(f"[hive]   yieldwise.{t}: {spark.table('yieldwise.' + t).count():,} rows")
        print("[hive] partitions of harvest_fact:", [r[0] for r in spark.sql("SHOW PARTITIONS yieldwise.harvest_fact").collect()])

    spark.sql("USE yieldwise")
    results = []
    for title, sql in statements(os.path.join(HERE, "02_queries.hql"), subs):
        if sql.strip().upper().startswith("USE"):
            continue
        print("\n" + "=" * 90 + f"\n[hive] {title}")
        if "ON farmer_id)" in sql and "BUCKET" in sql:
            print("[hive] skipped locally: bucket sampling on a column needs a Hive server")
            results.append(dict(query=title, skipped=True))
            continue
        t0 = time.time()
        df = spark.sql(sql)
        rows_ = df.limit(40).collect()
        secs = round(time.time() - t0, 2)
        df.show(15, truncate=False)
        results.append(dict(query=title, seconds=secs, columns=df.columns,
                            rows=[[str(v) if v is not None else None for v in r] for r in rows_]))
        print(f"[hive] {secs} s")
    os.makedirs(os.path.join(BASE, "output", "json"), exist_ok=True)
    with open(os.path.join(BASE, "output", "json", "hive_queries.json"), "w") as f:
        json.dump(results, f, indent=1)
    spark.stop()


if __name__ == "__main__":
    main()
