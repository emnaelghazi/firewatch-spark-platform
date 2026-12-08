"""Write the two MapReduce inputs: one district key per line, and key,centi-hectares."""
from common import spark_session, path, log_run, now

started = now()
spark = spark_session("firewatch-06-mr-export")
f = spark.read.parquet(path("curated", "fact_fire_event"))
f.select("district_id").write.mode("overwrite").text(path("mr", "keys"))
f.selectExpr("concat_ws(',', district_id, cast(burned_centiha as string)) AS value") \
    .write.mode("overwrite").text(path("mr", "area"))
n = f.count()
print("MR input lines:", n)
log_run(spark, "06_mr_export.py", started, n)
spark.stop()
