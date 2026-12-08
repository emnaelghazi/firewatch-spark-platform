"""Q19: five districts with the longest mean intervention delay and their satellite share."""
from common import spark_session, path

spark = spark_session("firewatch-q19")
spark.read.parquet(path("curated", "fact_fire_event")).createOrReplaceTempView("fact")
spark.read.parquet(path("curated", "dim_district")).createOrReplaceTempView("dim_district")

SQL = """
WITH agg AS (
  SELECT district_id,
         SUM(intervention_delay_min)                                   AS delay_sum_min,
         COUNT(event_id)                                               AS events,
         SUM(CASE WHEN detection_source = 'satellite' THEN 1 ELSE 0 END) AS satellite_events
  FROM fact
  GROUP BY district_id
)
SELECT RANK() OVER (ORDER BY a.delay_sum_min / a.events DESC) AS rk,
       a.district_id, d.governorate_name, a.delay_sum_min, a.events,
       ROUND(a.delay_sum_min / a.events, 2)        AS mean_delay_min,
       a.satellite_events,
       ROUND(100 * a.satellite_events / a.events, 2) AS satellite_share_pct
FROM agg a JOIN dim_district d USING (district_id)
ORDER BY a.delay_sum_min / a.events DESC, a.district_id
LIMIT 5
"""
print("== Q19 top 5"); spark.sql(SQL).show(truncate=False)

print("== Context: national, and the gap split into source mix and within-source parts")
spark.sql("""SELECT ROUND(SUM(intervention_delay_min)/COUNT(*),2) AS national_mean_min,
  ROUND(100*AVG(CASE WHEN detection_source='satellite' THEN 1 ELSE 0 END),2) AS national_sat_pct FROM fact""").show()
spark.sql("""SELECT detection_source, ROUND(SUM(intervention_delay_min)/COUNT(*),2) AS mean_delay_min,
  COUNT(*) AS events FROM fact GROUP BY detection_source ORDER BY 2 DESC""").show()
spark.read.parquet(path("gold", "q19_district_delay")).orderBy("mean_delay_min", ascending=False).selectExpr(
    "district_id", "round(mean_delay_min,2) mean_delay", "round(mean_delay_min-national_mean_min,2) gap",
    "round(mix_effect_min,2) mix_effect", "round(within_effect_min,2) within_effect").show(5)
spark.stop()
