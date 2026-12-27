"""PySpark transformation jobs — the production engine from the diagram.

These are genuine Spark jobs implementing exactly the same rules as the
lightweight local engine in pipeline/transform.py (shared constants are
imported from there). They run when Java + PySpark are available
(TRANSFORM_ENGINE=spark, or auto with Spark present); otherwise the
runner uses the local engine and records that honestly in run history.

Enable real Spark: install a Java 17+ JDK, then
    pip install -r requirements-spark.txt
and set TRANSFORM_ENGINE=spark in .env. See README.
"""
from __future__ import annotations

import os
import shutil
from typing import Any

from pipeline.transform import (
    MAX_LEVEL_HEADROOM_M,
    MAX_LEVEL_MULTIPLE_OF_TYPICAL_HIGH,
    MIN_PLAUSIBLE_LEVEL_M,
)


def spark_available() -> tuple[bool, str]:
    """Return (available, plain-words reason). Never pretends."""
    try:
        import pyspark  # noqa: F401
    except ImportError:
        return False, "PySpark is not installed (optional extra: requirements-spark.txt)"
    java_home = os.environ.get("JAVA_HOME", "")
    java_bin = os.path.join(java_home, "bin", "java") if java_home else shutil.which("java")
    if not java_bin or not os.path.exists(str(java_bin)):
        return False, "Java runtime not found (Spark needs a Java 17+ JDK)"
    return True, "PySpark and Java available"


def get_spark(app_name: str = "FloodWatch"):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def clean_readings_spark(spark, raw_rows: list[dict[str, Any]],
                         typical_high_by_station: dict[str, float | None],
                         spike_jump_m: float):
    """Silver cleaning as a Spark job.

    Input rows: {station_id, dateTime, value, flow_cms?} (raw, untouched;
    level already normalised to metres, flow to m3/s by the adapters).
    Returns (clean_df, quarantine_df) as Spark DataFrames with the same
    rules/reasons as transform.clean_readings.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    df = spark.createDataFrame(
        [(r.get("station_id"), r.get("dateTime"), r.get("value"),
          r.get("flow_cms")) for r in raw_rows],
        ["station_id", "dateTime", "value_raw", "flow_raw"],
    )
    df = df.withColumn("ts", F.to_timestamp("dateTime")) \
           .withColumn("level_m", F.col("value_raw").cast("double")) \
           .withColumn("flow_cms", F.col("flow_raw").cast("double"))

    typical = spark.createDataFrame(
        [(k, v) for k, v in typical_high_by_station.items()],
        ["station_id", "typical_high_m"],
    )
    df = df.join(typical, on="station_id", how="left")
    df = df.withColumn(
        "max_plausible",
        F.when(F.col("typical_high_m").isNotNull(),
               F.col("typical_high_m") * MAX_LEVEL_MULTIPLE_OF_TYPICAL_HIGH + MAX_LEVEL_HEADROOM_M),
    )
    df = df.withColumn(
        "reason",
        F.when(F.col("ts").isNull(), "bad_timestamp")
        .when(F.col("level_m").isNull(), "missing_value")
        .when((F.col("level_m") < MIN_PLAUSIBLE_LEVEL_M)
              | (F.col("max_plausible").isNotNull() & (F.col("level_m") > F.col("max_plausible"))),
              "impossible_level"),
    )

    w = Window.partitionBy("station_id", "ts").orderBy(F.monotonically_increasing_id())
    df = df.withColumn("dup_rank", F.row_number().over(w))
    df = df.withColumn(
        "reason",
        F.when(F.col("reason").isNull() & (F.col("dup_rank") > 1),
               "duplicate_timestamp").otherwise(F.col("reason")),
    )

    ordered = Window.partitionBy("station_id").orderBy("ts")
    df = df.withColumn("prev_v", F.lag("level_m").over(ordered)) \
           .withColumn("next_v", F.lead("level_m").over(ordered))
    df = df.withColumn(
        "reason",
        F.when(
            F.col("reason").isNull()
            & F.col("prev_v").isNotNull() & F.col("next_v").isNotNull()
            & (F.abs(F.col("level_m") - F.col("prev_v")) > spike_jump_m)
            & (F.abs(F.col("level_m") - F.col("next_v")) > spike_jump_m)
            & (F.abs(F.col("next_v") - F.col("prev_v")) <= spike_jump_m),
            "spike_glitch",
        ).otherwise(F.col("reason")),
    )

    clean = df.filter(F.col("reason").isNull()).select(
        "station_id", "ts", "level_m", "flow_cms")
    quarantine = df.filter(F.col("reason").isNotNull()).select(
        "station_id", F.col("dateTime").alias("ts_raw"), "reason")
    return clean, quarantine


def station_current_spark(spark, readings_df, stations_df, weather_df,
                          station_cell: dict[str, str]):
    """Gold mart aggregation as a Spark job: latest level, 24h change,
    rise rate (regression slope over last 6h), rainfall sums, status.
    Mirrors transform.build_station_current."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    latest_w = Window.partitionBy("station_id").orderBy(F.col("ts").desc())
    latest = readings_df.withColumn("rn", F.row_number().over(latest_w)) \
        .filter(F.col("rn") == 1) \
        .select("station_id", F.col("ts").alias("latest_ts"),
                F.col("level_m").alias("latest_level_m"),
                *( [F.col("flow_cms").alias("latest_flow_cms")]
                   if "flow_cms" in readings_df.columns else [] ))

    joined = readings_df.join(latest.select("station_id", "latest_ts"), on="station_id")
    recent = joined.filter(
        F.col("ts") >= F.col("latest_ts") - F.expr("INTERVAL 6 HOURS"))
    recent = recent.withColumn(
        "x_hours",
        (F.unix_timestamp("ts") - F.unix_timestamp(
            F.min("ts").over(Window.partitionBy("station_id")))) / 3600.0)
    rise = recent.groupBy("station_id").agg(
        ((F.avg(F.col("x_hours") * F.col("level_m"))
          - F.avg("x_hours") * F.avg("level_m"))
         / F.when(F.avg(F.col("x_hours") ** 2) - F.avg("x_hours") ** 2 == 0, None)
           .otherwise(F.avg(F.col("x_hours") ** 2) - F.avg("x_hours") ** 2))
        .alias("rise_m_per_h"))

    day_ago = joined.filter(F.col("ts") <= F.col("latest_ts") - F.expr("INTERVAL 24 HOURS"))
    day_w = Window.partitionBy("station_id").orderBy(F.col("ts").desc())
    day_latest = day_ago.withColumn("rn", F.row_number().over(day_w)) \
        .filter(F.col("rn") == 1) \
        .select("station_id", F.col("level_m").alias("level_24h_ago"))

    rain = None
    if weather_df is not None:
        ref = weather_df.agg(F.max("ts").alias("ref")).collect()[0]["ref"]
        rain = weather_df.groupBy("cell_key").agg(
            F.sum(F.when(F.col("ts") > F.lit(ref) - F.expr("INTERVAL 24 HOURS"),
                         F.coalesce(F.col("precipitation_mm"), F.lit(0.0)))
                  .otherwise(0.0)).alias("rain_24h_mm"),
            F.sum(F.when(F.col("ts") > F.lit(ref) - F.expr("INTERVAL 72 HOURS"),
                         F.coalesce(F.col("precipitation_mm"), F.lit(0.0)))
                  .otherwise(0.0)).alias("rain_72h_mm"),
        )
        cell_map = spark.createDataFrame(
            list(station_cell.items()), ["station_id", "cell_key"])
        rain = cell_map.join(rain, on="cell_key", how="left").drop("cell_key")

    gold = stations_df.join(latest, on="station_id", how="left") \
        .join(rise, on="station_id", how="left") \
        .join(day_latest, on="station_id", how="left")
    if rain is not None:
        gold = gold.join(rain, on="station_id", how="left")
    gold = gold.withColumn(
        "change_24h_m", F.col("latest_level_m") - F.col("level_24h_ago")) \
        .withColumn(
            "pct_of_typical_high",
            F.when(F.col("typical_high_m").isNotNull() & (F.col("typical_high_m") != 0),
                   F.col("latest_level_m") / F.col("typical_high_m") * 100.0)) \
        .withColumn(
            "hours_to_typical_high",
            F.when(F.col("typical_high_m").isNotNull()
                   & (F.col("rise_m_per_h") > 0)
                   & (F.col("latest_level_m") < F.col("typical_high_m")),
                   (F.col("typical_high_m") - F.col("latest_level_m"))
                   / F.col("rise_m_per_h")))
    return gold
