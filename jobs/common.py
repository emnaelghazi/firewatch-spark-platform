"""Shared settings for all FireWatch Spark jobs."""
import os, uuid, datetime as dt
from pyspark.sql import SparkSession

BASE = os.environ.get("FW_BASE", "hdfs://namenode:9000/firewatch")
RUN_ID = os.environ.get("FW_RUN_ID") or dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:4]


def path(*parts):
    return "/".join([BASE, *parts])


def spark_session(app):
    b = (SparkSession.builder.appName(app)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", os.environ.get("FW_SHUFFLE", "8"))
         .config("spark.hadoop.dfs.replication", "2")
         .config("spark.sql.sources.partitionOverwriteMode", "static"))
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def now():
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0)


def log_run(spark, job, started, rows_out):
    """Append one line per job execution; the governance page reads it."""
    row = [(RUN_ID, job, started, now(), float((now() - started).total_seconds()), int(rows_out),
            spark.sparkContext.master)]
    cols = "run_id string, job string, started_at timestamp, ended_at timestamp, duration_s double, rows_out long, master string"
    spark.createDataFrame(row, cols).coalesce(1).write.mode("append").parquet(path("quality", "job_runs"))


def publish(spark, tmp, final):
    """Swap a fully written directory into place (HDFS rename is a metadata operation)."""
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    src, dst = jvm.org.apache.hadoop.fs.Path(tmp), jvm.org.apache.hadoop.fs.Path(final)
    fs = src.getFileSystem(conf)
    old = jvm.org.apache.hadoop.fs.Path(final + "__old")
    fs.delete(old, True)
    if fs.exists(dst):
        fs.rename(dst, old)
    if not fs.rename(src, dst):
        fs.rename(old, dst)
        raise RuntimeError(f"publish failed: {tmp} -> {final}")
    fs.delete(old, True)
