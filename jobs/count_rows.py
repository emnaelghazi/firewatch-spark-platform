from common import spark_session, path

spark = spark_session("firewatch-count")
print("ROWS curated_fact =", spark.read.parquet(path("curated", "fact_fire_event")).count())
spark.stop()
