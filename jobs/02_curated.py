"""Curated star schema (fact + dimensions, no exact coordinates) and post-load quality checks."""
from pyspark.sql import functions as F
from common import spark_session, path, publish, log_run, now, RUN_ID

started = now()
spark = spark_session("firewatch-02-curated")
events = spark.read.parquet(path("clean", "events"))


def dim(name):
    return spark.read.option("header", True).csv(path("raw", "dims", f"{name}.csv"))


d_district = dim("dim_district")
d_parcel = dim("dim_parcel").withColumn("parcel_area_ha", F.col("parcel_area_ha").cast("int"))
d_date = (events.select(F.to_date("detected_ts").alias("date")).distinct()
          .select(F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"), "date",
                  F.month("date").alias("month"), F.year("date").alias("year"),
                  F.month("date").isin(6, 7, 8, 9).alias("is_fire_season")))
fact = events.select(
    "event_id", F.date_format("detected_ts", "yyyyMMdd").cast("int").alias("date_key"),
    "event_year", "event_month", "event_hour", "parcel_id", "district_id", "vegetation_type", "cause",
    "detection_source", F.lit(1).alias("event_count"), "intervention_delay_min",
    (F.col("burned_area_ha") * 100).cast("long").alias("burned_centiha"),
    F.when(F.col("intervention_delay_min") <= 15, "A_le15")
     .when(F.col("intervention_delay_min") <= 30, "B_16_30")
     .when(F.col("intervention_delay_min") <= 60, "C_31_60")
     .otherwise("D_gt60").alias("delay_band"),
    "cell_y", "cell_x")

tmp = path("_tmp", RUN_ID, "fact")
fact.repartition("event_year").write.mode("overwrite").partitionBy("event_year").parquet(tmp)
publish(spark, tmp, path("curated", "fact_fire_event"))
for name, df in [("dim_district", d_district), ("dim_parcel", d_parcel), ("dim_date", d_date)]:
    df.coalesce(1).write.mode("overwrite").parquet(path("curated", name))

f = spark.read.parquet(path("curated", "fact_fire_event"))
n = f.count()
checks = [
    ("null_in_key_or_measure", f.filter(" OR ".join(f"{c} IS NULL" for c in
        ["event_id", "date_key", "parcel_id", "district_id", "intervention_delay_min", "burned_centiha"])).count()),
    ("duplicate_event_id", n - f.select("event_id").distinct().count()),
    ("orphan_parcel", f.join(d_parcel, "parcel_id", "left_anti").count()),
    ("orphan_district", f.join(d_district, "district_id", "left_anti").count()),
    ("orphan_date", f.join(d_date, "date_key", "left_anti").count()),
    ("parcel_district_mismatch", f.join(d_parcel.select("parcel_id", F.col("district_id").alias("d2")), "parcel_id")
        .filter("district_id <> d2").count()),
    ("area_out_of_range", f.filter("burned_centiha < 0 OR burned_centiha > 500000").count()),
    ("delay_out_of_range", f.filter("intervention_delay_min < 0 OR intervention_delay_min > 1440").count()),
    ("exact_coordinate_column", len([c for c in f.columns if c.lower() in ("latitude", "longitude", "lat", "lon")])),
]
spark.createDataFrame([(c, int(v), v == 0, RUN_ID) for c, v in checks],
                      "check_name string, violations long, passed boolean, run_id string") \
    .coalesce(1).write.mode("overwrite").parquet(path("quality", "dq_checks"))
for c, v in checks:
    print(f"CHECK {c:28s} violations={v} {'PASS' if v == 0 else 'FAIL'}")
log_run(spark, "02_curated.py", started, n)
assert all(v == 0 for _, v in checks), "quality gate failed: gold must not be rebuilt"
spark.stop()
