"""ELT: raw CSV -> clean events + restricted ignition points + rejects. Idempotent (overwrite)."""
from pyspark.sql import functions as F, types as T, Window
from common import spark_session, path, publish, log_run, now, RUN_ID

RAW_COLS = ["event_id", "detected_at", "reported_at", "parcel_id", "vegetation_type", "cause",
            "detection_source", "latitude", "longitude", "frp_mw", "confidence_pct",
            "intervention_delay_min", "burned_area_ha"]
RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType(), True) for c in RAW_COLS])
REQUIRED = [c for c in RAW_COLS if c not in ("frp_mw", "confidence_pct")]
TS = "yyyy-MM-dd HH:mm:ss"
GRID = 0.05  # degrees; about 5.6 km north-south and 4.5 km east-west at 36 N

started = now()
spark = spark_session("firewatch-01-elt-clean")
raw = spark.read.schema(RAW_SCHEMA).option("header", True).option("enforceSchema", False).csv(path("raw", "events"))


def dim(name):
    return spark.read.option("header", True).csv(path("raw", "dims", f"{name}.csv"))


parcels = dim("dim_parcel").select("parcel_id", "district_id")
veg = [r[0] for r in dim("dim_vegetation").collect()]
causes = [r[0] for r in dim("dim_cause").collect()]
sources = [r[0] for r in dim("dim_source").collect()]

typed = (raw
         .withColumn("detected_ts", F.to_timestamp("detected_at", TS))
         .withColumn("reported_ts", F.to_timestamp("reported_at", TS))
         .withColumn("lat", F.col("latitude").cast("double"))
         .withColumn("lon", F.col("longitude").cast("double"))
         .withColumn("delay_min", F.col("intervention_delay_min").cast("int"))
         .withColumn("area_ha", F.col("burned_area_ha").cast("decimal(10,2)"))
         .join(F.broadcast(parcels.withColumnRenamed("parcel_id", "p_id")), F.col("parcel_id") == F.col("p_id"), "left"))

missing = F.lit(False)
for c in REQUIRED:
    missing = missing | F.col(c).isNull()
bad_type = (F.col("detected_ts").isNull() | F.col("reported_ts").isNull() | F.col("lat").isNull()
            | F.col("lon").isNull() | F.col("delay_min").isNull() | F.col("area_ha").isNull())

# first matching rule wins
reason = (F.when(missing, "missing_value")
          .when(bad_type, "bad_type")
          .when((F.col("detected_ts") < F.lit("2016-01-01").cast("timestamp"))
                | (F.col("detected_ts") >= F.lit("2026-01-01").cast("timestamp")), "out_of_period")
          .when(~F.col("lat").between(30.2, 37.6) | ~F.col("lon").between(7.5, 11.7), "bad_coordinates")
          .when(F.col("area_ha") < 0, "negative_area")
          .when(F.col("area_ha") > 5000, "area_too_large")
          .when(~F.col("delay_min").between(0, 1440), "delay_out_of_range")
          .when(~F.col("vegetation_type").isin(veg) | ~F.col("cause").isin(causes)
                | ~F.col("detection_source").isin(sources), "unknown_category")
          .when(F.col("p_id").isNull(), "unknown_parcel"))
flagged = typed.withColumn("reject_reason", reason)

# duplicates are judged only among otherwise valid lines: keep the earliest field report
w = Window.partitionBy("event_id").orderBy(F.col("reported_ts"), F.col("detected_ts"), F.col("parcel_id"))
ranked = (flagged.filter(F.col("reject_reason").isNull())
          .withColumn("rn", F.row_number().over(w)))
valid = ranked.filter("rn = 1").drop("rn", "p_id", "reject_reason")
dups = ranked.filter("rn > 1").drop("rn").withColumn("reject_reason", F.lit("duplicate_event_id"))
rejects = (flagged.filter(F.col("reject_reason").isNotNull()).select(*RAW_COLS, "reject_reason")
           .unionByName(dups.select(*RAW_COLS, "reject_reason"))
           .withColumn("run_id", F.lit(RUN_ID)))

valid = valid.persist()
events = valid.select(
    "event_id", "detected_ts", "reported_ts",
    F.year("detected_ts").alias("event_year"), F.month("detected_ts").alias("event_month"),
    F.hour("detected_ts").alias("event_hour"),
    "parcel_id", "district_id", "vegetation_type", "cause", "detection_source",
    F.col("frp_mw").cast("double").alias("frp_mw"), F.col("confidence_pct").cast("int").alias("confidence_pct"),
    F.col("delay_min").alias("intervention_delay_min"), F.col("area_ha").alias("burned_area_ha"),
    # protected location: south-west corner of the 0.05 degree cell, as integer cell indexes
    F.floor(F.col("lat") / GRID).cast("int").alias("cell_y"),
    F.floor(F.col("lon") / GRID).cast("int").alias("cell_x"))
points = valid.select("event_id", F.year("detected_ts").alias("event_year"), "district_id",
                      F.col("lat").alias("latitude"), F.col("lon").alias("longitude"))

for df, zone, name in [(events, "clean", "events"), (points, "restricted", "ignition_points")]:
    tmp = path("_tmp", RUN_ID, name)
    df.repartition("event_year").write.mode("overwrite").partitionBy("event_year").parquet(tmp)
    publish(spark, tmp, path(zone, name))
rejects.coalesce(2).write.mode("overwrite").parquet(path("rejects", "events"))

staged = raw.count()
loaded = spark.read.parquet(path("clean", "events")).count()
rej = spark.read.parquet(path("rejects", "events"))
rejected = rej.count()
by_reason = {r["reject_reason"]: r["count"] for r in rej.groupBy("reject_reason").count().collect()}
ORDER = ["missing_value", "bad_type", "out_of_period", "bad_coordinates", "negative_area",
         "area_too_large", "delay_out_of_range", "unknown_category", "unknown_parcel", "duplicate_event_id"]
rules = [(i + 1, r, int(by_reason.get(r, 0)), float(100.0 * by_reason.get(r, 0) / staged), RUN_ID, now())
         for i, r in enumerate(ORDER)]
spark.createDataFrame(rules, "rule_order int, reason string, rejected_lines long, pct_of_staged double, run_id string, run_at timestamp") \
    .coalesce(1).write.mode("overwrite").parquet(path("quality", "dq_rules"))
spark.createDataFrame([(RUN_ID, now(), staged, loaded, rejected, staged == loaded + rejected,
                        bool(100.0 * rejected / staged <= 1.0))],
                      "run_id string, run_at timestamp, staged long, loaded long, rejected long, reconciled boolean, reject_rate_ok boolean") \
    .coalesce(1).write.mode("overwrite").parquet(path("quality", "dq_summary"))

print(f"RECONCILIATION staged={staged} loaded={loaded} rejected={rejected} ok={staged == loaded + rejected}")
for r in ORDER:
    print(f"  {r:22s} {by_reason.get(r, 0)}")
log_run(spark, "01_elt_clean.py", started, loaded)
assert staged == loaded + rejected, "reconciliation failed"
spark.stop()
