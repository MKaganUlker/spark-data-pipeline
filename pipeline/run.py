"""Batch job: raw CSV -> cleaned orders -> three Parquet outputs."""

import argparse

from pyspark.sql import SparkSession

from pipeline import transform


def build_spark(app_name: str = "orders-pipeline") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def main(input_path: str, output_path: str) -> dict:
    spark = build_spark()
    raw = transform.read_raw(spark, input_path)
    orders = transform.clean(raw).cache()

    outputs = {
        "daily_revenue": (transform.daily_revenue(orders), ["country"]),
        "top_products": (transform.top_products(orders, 10), []),
        "customer_summary": (transform.customer_summary(orders), []),
    }
    counts = {"raw": raw.count(), "clean": orders.count()}
    counts["dropped"] = counts["raw"] - counts["clean"]
    for name, (df, partitions) in outputs.items():
        df.write.mode("overwrite").partitionBy(*partitions).parquet(f"{output_path}/{name}")
        counts[name] = df.count()

    for k, v in counts.items():
        print(f"{k:>17}: {v}")
    spark.stop()
    return counts


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="data/raw/orders.csv")
    p.add_argument("--output", default="data/out")
    a = p.parse_args()
    main(a.input, a.output)
