"""Q10: plan, shuffle, cache timing, CSV vs Parquet size and read time."""
import time
from pyspark.sql import functions as F
from common import spark_session, path

spark = spark_session("firewatch-05-plan")
spark.conf.set("spark.sql.adaptive.enabled", "false")  # keeps the physical plan readable
csv = spark.read.option("header", True).csv(path("raw", "events"))
pq = spark.read.parquet(path("curated", "fact_fire_event"))


def query(df):
    return (df.filter("event_month BETWEEN 6 AND 9")                      # transformation (narrow)
              .groupBy("district_id")                                     # transformation (wide -> Exchange)
              .agg(F.sum("intervention_delay_min").alias("s"), F.count("*").alias("n"))
              .withColumn("mean_delay", F.col("s") / F.col("n")))         # transformation (narrow)


query(pq).explain()
print("input partitions:", pq.rdd.getNumPartitions(),
      "| shuffle partitions:", spark.conf.get("spark.sql.shuffle.partitions"))


def timed(label, fn):
    t = time.perf_counter(); fn(); print(f"TIMING {label:34s} {time.perf_counter() - t:7.2f} s")


timed("no cache, run 1", lambda: query(pq).collect())             # collect() is the action
timed("no cache, run 2", lambda: query(pq).collect())
cached = pq.cache()
timed("cache, run 1 (materialises)", lambda: query(cached).collect())
timed("cache, run 2", lambda: query(cached).collect())
cached.unpersist()
timed("CSV full read + sum", lambda: csv.agg(F.sum(F.col("intervention_delay_min").cast("int"))).collect())
timed("Parquet full read + sum", lambda: spark.read.parquet(path("clean", "events")).agg(F.sum("intervention_delay_min")).collect())

jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
for label, p in [("raw CSV", path("raw", "events")), ("clean Parquet", path("clean", "events")),
                 ("curated Parquet fact", path("curated", "fact_fire_event"))]:
    hp = jvm.org.apache.hadoop.fs.Path(p)
    print(f"SIZE {label:22s} {hp.getFileSystem(conf).getContentSummary(hp).getLength():>12d} bytes")
spark.stop()
