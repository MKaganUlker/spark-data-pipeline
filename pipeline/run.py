"""Batch job: one month of trips -> valid / rejected split -> three analytics tables in Parquet."""

import argparse
import time
from datetime import date

from pyspark.sql import DataFrame, SparkSession

from pipeline import transform


def build_spark(app_name: str = "nyc-taxi-pipeline") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def build_outputs(trips: DataFrame, zones: DataFrame, month: date) -> dict[str, DataFrame]:
    valid, rejected = transform.split_valid(trips, month)
    valid, rejected = valid.cache(), rejected.cache()
    return {
        "rejected": rejected,
        "quality_report": transform.quality_report(rejected),
        "zone_revenue": transform.zone_revenue(valid, zones),
        "hourly_demand": transform.hourly_demand(valid),
        "daily_tips": transform.daily_tips(valid),
        "valid": valid,
    }


def main(month: str, input_dir: str, output_dir: str, show_only: bool = False) -> None:
    started = time.time()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    trips = transform.read_trips(spark, f"{input_dir}/trips_{month}.parquet")
    zones = transform.read_zones(spark, f"{input_dir}/zones.csv")
    out = build_outputs(trips, zones, date.fromisoformat(f"{month}-01"))

    counts = {"raw": trips.count(), "valid": out["valid"].count(), "rejected": out["rejected"].count()}
    if counts["raw"] != counts["valid"] + counts["rejected"]:
        raise SystemExit(f"rows lost or doubled by the quality step: {counts}")
    print(counts)
    for name in ("quality_report", "zone_revenue", "daily_tips"):
        print(name)
        out[name].show(10, truncate=False)

    if not show_only:
        for name in ("quality_report", "zone_revenue", "hourly_demand", "daily_tips"):
            out[name].coalesce(1).write.mode("overwrite").parquet(f"{output_dir}/{name}")
        out["rejected"].write.mode("overwrite").partitionBy("reason").parquet(f"{output_dir}/rejected")
    print(f"done in {time.time() - started:.0f} s")
    spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month", default="2024-01", help="YYYY-MM")
    p.add_argument("--input", default="data/raw")
    p.add_argument("--output", default="data/out")
    p.add_argument("--show-only", action="store_true", help="compute and print, write nothing")
    a = p.parse_args()
    main(a.month, a.input, a.output, a.show_only)
