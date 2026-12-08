"""Gold: small aggregates for the dashboard. Only additive measures are stored (counts and sums)."""
from pyspark.sql import functions as F
from common import spark_session, path, publish, log_run, now, RUN_ID

K_MIN = 5  # a map cell with fewer events in a year is not published
started = now()
spark = spark_session("firewatch-03-gold")
f = spark.read.parquet(path("curated", "fact_fire_event")).cache()
dd = spark.read.parquet(path("curated", "dim_district"))

measures = [F.sum("event_count").alias("events"),
            F.sum("burned_centiha").alias("burned_centiha"),
            F.sum("intervention_delay_min").alias("delay_sum_min"),
            F.sum(F.when(F.col("detection_source") == "satellite", 1).otherwise(0)).alias("satellite_events"),
            F.sum(F.when(F.col("delay_band") == "D_gt60", 1).otherwise(0)).alias("late_events")]


def with_names(df):
    return df.join(F.broadcast(dd), "district_id")


tables = {
    "kpi_cube": with_names(f.groupBy("district_id", "event_year", "event_month", "vegetation_type",
                                     "cause", "detection_source").agg(*measures)),
    "delay_hist": f.groupBy("district_id", "event_year", "cause", "detection_source",
                            (F.least(F.floor(F.col("intervention_delay_min") / 10), F.lit(18)) * 10).alias("bin_min"))
                   .agg(F.sum("event_count").alias("events")),
    "hour_month": f.groupBy("district_id", "event_year", "event_month", "event_hour")
                   .agg(F.sum("event_count").alias("events")),
    "parcel_year": f.groupBy("district_id", "parcel_id", "event_year").agg(*measures),
    "map_grid": f.groupBy("district_id", "event_year", "cell_y", "cell_x").agg(*measures[:3])
                 .filter(F.col("events") >= K_MIN),
}

# Q19: district mean = SUM(delay) / SUM(events), plus a split of the gap to the national mean
by_ds = f.groupBy("district_id", "detection_source").agg(F.sum("event_count").alias("n"),
                                                         F.sum("intervention_delay_min").alias("s"))
nat_src = by_ds.groupBy("detection_source").agg((F.sum("s") / F.sum("n")).alias("nat_src_mean"))
tot = by_ds.agg(F.sum("s"), F.sum("n")).first()
national = tot[0] / tot[1]
q19 = (by_ds.join(nat_src, "detection_source").groupBy("district_id")
       .agg(F.sum("n").alias("events"), F.sum("s").alias("delay_sum_min"),
            F.sum(F.when(F.col("detection_source") == "satellite", F.col("n")).otherwise(0)).alias("satellite_events"),
            F.sum(F.col("n") * F.col("nat_src_mean")).alias("expected_sum"))
       .withColumn("mean_delay_min", F.col("delay_sum_min") / F.col("events"))
       .withColumn("satellite_share", F.col("satellite_events") / F.col("events"))
       .withColumn("national_mean_min", F.lit(national))
       .withColumn("mix_effect_min", F.col("expected_sum") / F.col("events") - F.lit(national))
       .withColumn("within_effect_min", F.col("mean_delay_min") - F.col("expected_sum") / F.col("events"))
       .drop("expected_sum"))
tables["q19_district_delay"] = with_names(q19)

tmp = path("_tmp", RUN_ID, "gold")
catalog = []
for name, df in tables.items():
    df.coalesce(1).write.mode("overwrite").parquet(f"{tmp}/{name}")
    rows = spark.read.parquet(f"{tmp}/{name}").count()
    catalog.append((name, "03_gold.py", RUN_ID, now(), rows))
    print(f"GOLD {name:22s} rows={rows}")
dd.coalesce(1).write.mode("overwrite").parquet(f"{tmp}/dim_district")
catalog.append(("dim_district", "03_gold.py", RUN_ID, now(), dd.count()))
spark.createDataFrame(catalog, "table_name string, job string, run_id string, produced_at timestamp, rows long") \
    .coalesce(1).write.mode("overwrite").parquet(f"{tmp}/_catalog")

# every additive gold table must carry the same event total as the fact table
n = f.count()
for name in ["kpi_cube", "delay_hist", "hour_month", "parcel_year", "q19_district_delay"]:
    got = spark.read.parquet(f"{tmp}/{name}").agg(F.sum("events")).first()[0]
    assert got == n, f"{name}: {got} events, fact has {n}"
publish(spark, tmp, path("gold"))
log_run(spark, "03_gold.py", started, sum(c[4] for c in catalog))
spark.stop()
