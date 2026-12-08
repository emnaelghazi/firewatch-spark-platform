"""Compare Spark gold with both MapReduce outputs. Integers only, so the tolerance is zero."""
from pyspark.sql import functions as F
from common import spark_session, path, log_run, now, RUN_ID

started = now()
spark = spark_session("firewatch-07-mr-compare")
sp = spark.read.parquet(path("gold", "q19_district_delay")).select("district_id", F.col("events").alias("spark_events"))
area = (spark.read.parquet(path("gold", "kpi_cube")).groupBy("district_id")
        .agg(F.sum("burned_centiha").alias("spark_centiha")))
wc = spark.read.option("sep", "\t").csv(path("mr", "out_wordcount"),
                                        schema="district_id string, wc_events long")
st = spark.read.option("sep", "\t").csv(path("mr", "out_stats"),
                                        schema="district_id string, mr_events long, mr_centiha long")
res = (sp.join(area, "district_id", "full").join(wc, "district_id", "full").join(st, "district_id", "full")
       .withColumn("match", F.coalesce(
           (F.col("spark_events") == F.col("wc_events")) & (F.col("spark_events") == F.col("mr_events"))
           & (F.col("spark_centiha") == F.col("mr_centiha")), F.lit(False)))
       .withColumn("run_id", F.lit(RUN_ID)).orderBy("district_id"))
res.coalesce(1).write.mode("overwrite").parquet(path("quality", "mr_check"))
res.drop("run_id").show(30, truncate=False)
bad = res.filter(~F.col("match")).count()
t = res.agg(F.sum("spark_events"), F.sum("wc_events"), F.sum("mr_events"),
            F.sum("spark_centiha"), F.sum("mr_centiha")).first()
print(f"TOTAL events spark={t[0]} wordcount={t[1]} custom={t[2]} | centiha spark={t[3]} custom={t[4]} | mismatches={bad}")
# zone sizes are measured here, by the pipeline owner: the dashboard user cannot list protected zones
jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
sizes = []
for zone in ["raw", "clean", "restricted", "rejects", "curated", "gold", "quality", "mr"]:
    hp = jvm.org.apache.hadoop.fs.Path(path(zone))
    fs = hp.getFileSystem(conf)
    sizes.append((zone, int(fs.getContentSummary(hp).getLength()) if fs.exists(hp) else 0, RUN_ID))
spark.createDataFrame(sizes, "zone string, bytes long, run_id string").coalesce(1) \
    .write.mode("overwrite").parquet(path("quality", "zone_sizes"))
log_run(spark, "07_mr_compare.py", started, res.count())
assert bad == 0, "Spark and MapReduce disagree"
spark.stop()
