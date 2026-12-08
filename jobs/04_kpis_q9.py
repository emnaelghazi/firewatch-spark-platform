"""Q9: KPIs with the DataFrame API, the non-additive one again in Spark SQL, and a 10-row hand check."""
from pyspark.sql import functions as F
from common import spark_session, path

spark = spark_session("firewatch-04-kpis")
f = spark.read.parquet(path("curated", "fact_fire_event"))
f.createOrReplaceTempView("fact")

kpis = f.agg(F.count("*").alias("events"),
             (F.sum("burned_centiha") / 100).alias("burned_area_ha"),
             F.sum("intervention_delay_min").alias("delay_sum_min"),
             (F.sum("intervention_delay_min") / F.count("*")).alias("mean_delay_min"),
             (F.sum(F.when(F.col("detection_source") == "satellite", 1).otherwise(0)) / F.count("*")).alias("satellite_share"))
print("== DataFrame API: national KPIs"); kpis.show(truncate=False)

by_year = f.groupBy("event_year").agg(F.count("*").alias("events"),
    F.round(F.sum("burned_centiha") / 100, 2).alias("burned_area_ha"),
    F.round(F.sum("intervention_delay_min") / F.count("*"), 3).alias("mean_delay_min"),
    F.round(F.avg((F.col("detection_source") == "satellite").cast("int")), 4).alias("satellite_share")).orderBy("event_year")
print("== DataFrame API: by year"); by_year.show()

print("== Spark SQL: main KPI")
spark.sql("""
  SELECT COUNT(*) AS events, SUM(intervention_delay_min) AS delay_sum_min,
         SUM(intervention_delay_min) / COUNT(*) AS mean_delay_min
  FROM fact""").show(truncate=False)

print("== Why not average of averages")
spark.sql("""
  WITH d AS (SELECT district_id, SUM(intervention_delay_min) s, COUNT(*) n FROM fact GROUP BY district_id)
  SELECT SUM(s) / SUM(n) AS correct_mean, AVG(s / n) AS average_of_district_means FROM d""").show(truncate=False)

print("== Hand check: first 10 events of district JEN-D1")
sample = f.filter("district_id = 'JEN-D1'").orderBy("event_id").limit(10)
sample.select("event_id", "intervention_delay_min", "detection_source").show(truncate=False)
sample.agg(F.sum("intervention_delay_min").alias("sum_min"), F.count("*").alias("n"),
           (F.sum("intervention_delay_min") / F.count("*")).alias("mean_min"),
           F.sum((F.col("detection_source") == "satellite").cast("int")).alias("satellite_n")).show()
spark.stop()
