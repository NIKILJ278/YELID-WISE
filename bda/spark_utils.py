"""
SparkSession factory shared by every YieldWise job.

* local[*] by default (set SPARK_MASTER=yarn on a cluster)
* 8 shuffle partitions, 4 GB driver, Asia/Kolkata time zone, adaptive query execution
* Windows: if winutils.exe is missing, Spark is told to use a "bare" local file
  system (com.globalmentor:hadoop-bare-naked-local-fs) so Parquet/ORC writes work
  without winutils.  The jar is downloaded from Maven Central on the first run.
"""
import os
import sys

from pyspark.sql import SparkSession

BASE = os.path.dirname(os.path.abspath(__file__))


def _needs_windows_fs_workaround():
    if os.name != "nt":
        return False
    home = os.environ.get("HADOOP_HOME", "")
    return not (home and os.path.exists(os.path.join(home, "bin", "winutils.exe")))


def get_spark(app_name, hive=False, shuffle_partitions=8, driver_memory=None):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    b = (SparkSession.builder.appName(app_name)
         .master(os.environ.get("SPARK_MASTER", "local[*]"))
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.driver.memory", driver_memory or os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
         .config("spark.sql.session.timeZone", "Asia/Kolkata")
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.parquet.compression.codec", "snappy"))
    if _needs_windows_fs_workaround():
        b = (b.config("spark.jars.packages", "com.globalmentor:hadoop-bare-naked-local-fs:0.1.0")
              .config("spark.hadoop.fs.file.impl", "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem"))
    if hive:
        wh = os.path.join(BASE, "lake", "hive_warehouse").replace("\\", "/")
        os.environ.setdefault("DERBY_HOME", os.path.join(BASE, "lake"))
        b = (b.config("spark.sql.warehouse.dir", wh)
              .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                      f"jdbc:derby:;databaseName={os.path.join(BASE, 'lake', 'metastore_db').replace(chr(92), '/')};create=true")
              .config("spark.sql.catalogImplementation", "hive")
              .enableHiveSupport())
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def dir_size_mb(path):
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            if not f.startswith(".") and not f.startswith("_"):
                total += os.path.getsize(os.path.join(root, f))
    return round(total / 1024 / 1024, 1)
