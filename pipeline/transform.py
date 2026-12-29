"""Pure transformation steps. Each takes and returns a DataFrame, so each is testable alone."""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

RAW_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("product", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("quantity", T.IntegerType()),
        T.StructField("unit_price", T.DoubleType()),
        T.StructField("order_ts", T.StringType()),
        T.StructField("status", T.StringType()),
    ]
)


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """Reads the CSV with an explicit schema: no inference, no silent type drift."""
    return spark.read.csv(path, header=True, schema=RAW_SCHEMA, mode="PERMISSIVE")


def clean(df: DataFrame) -> DataFrame:
    """Data-quality step.

    Drops rows without a customer, with non-positive quantity or price, or with an
    unparseable timestamp; keeps the latest version of each order_id.
    """
    typed = df.withColumn("order_ts", F.to_timestamp("order_ts"))
    valid = typed.where(
        F.col("customer_id").isNotNull()
        & (F.col("quantity") > 0)
        & (F.col("unit_price") > 0)
        & F.col("order_ts").isNotNull()
    )
    latest = Window.partitionBy("order_id").orderBy(F.col("order_ts").desc())
    return (
        valid.withColumn("_rn", F.row_number().over(latest))
        .where(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )


def daily_revenue(df: DataFrame) -> DataFrame:
    """Paid revenue per day and country."""
    return (
        df.where(F.col("status") == "paid")
        .groupBy(F.to_date("order_ts").alias("date"), "country")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"), F.count("*").alias("orders"))
        .orderBy("date", "country")
    )


def top_products(df: DataFrame, n: int = 10) -> DataFrame:
    """Best-selling products by paid revenue."""
    return (
        df.where(F.col("status") == "paid")
        .groupBy("product", "category")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"), F.sum("quantity").alias("units"))
        .orderBy(F.col("revenue").desc(), "product")
        .limit(n)
    )


def customer_summary(df: DataFrame) -> DataFrame:
    """One row per customer: paid orders, paid revenue, refund count, first and last order."""
    paid = F.col("status") == "paid"
    return df.groupBy("customer_id").agg(
        F.sum(F.when(paid, 1).otherwise(0)).alias("paid_orders"),
        F.round(F.sum(F.when(paid, F.col("revenue")).otherwise(0.0)), 2).alias("revenue"),
        F.sum(F.when(F.col("status") == "refunded", 1).otherwise(0)).alias("refunds"),
        F.min("order_ts").alias("first_order"),
        F.max("order_ts").alias("last_order"),
    )
