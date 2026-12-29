"""Pure transformation steps. Each takes and returns DataFrames, so each is testable alone."""

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

ZONE_SCHEMA = T.StructType(
    [
        T.StructField("zone_id", T.IntegerType()),
        T.StructField("borough", T.StringType()),
        T.StructField("zone", T.StringType()),
        T.StructField("service_zone", T.StringType()),
    ]
)
TRIP_KEY = ["vendor_id", "pickup_at", "dropoff_at", "pickup_zone_id", "dropoff_zone_id"]
MAX_HOURS = 4
MAX_MILES = 100


def read_trips(spark: SparkSession, path: str) -> DataFrame:
    """Picks and renames the needed columns; a missing column fails here, not halfway through."""
    c = F.col
    return spark.read.parquet(path).select(
        c("VendorID").cast("int").alias("vendor_id"),
        c("tpep_pickup_datetime").cast("timestamp").alias("pickup_at"),
        c("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_at"),
        c("PULocationID").cast("int").alias("pickup_zone_id"),
        c("DOLocationID").cast("int").alias("dropoff_zone_id"),
        c("trip_distance").cast("double").alias("miles"),
        c("payment_type").cast("int").alias("payment_type"),
        c("fare_amount").cast("double").alias("fare"),
        c("tip_amount").cast("double").alias("tip"),
        c("total_amount").cast("double").alias("total"),
    )


def read_zones(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.csv(path, header=True, schema=ZONE_SCHEMA)


def rejection_reason(month: date) -> Column:
    """First rule a trip breaks, or null for a valid trip.

    Every comparison with a null is null, so missing values are tested first.
    """
    start = F.lit(month).cast("timestamp")
    end = F.add_months(F.lit(month), 1).cast("timestamp")
    minutes = (F.unix_timestamp("dropoff_at") - F.unix_timestamp("pickup_at")) / 60
    required = ["pickup_at", "dropoff_at", "pickup_zone_id", "miles", "fare", "total"]
    missing = F.greatest(*[F.col(c).isNull() for c in required])
    return (
        F.when(missing, "missing_value")
        .when((F.col("pickup_at") < start) | (F.col("pickup_at") >= end), "outside_month")
        .when(minutes <= 0, "no_duration")
        .when(minutes > MAX_HOURS * 60, "too_long")
        .when((F.col("fare") <= 0) | (F.col("total") <= 0), "not_a_positive_fare")
        .when(F.col("miles") <= 0, "no_distance")
        .when(F.col("miles") > MAX_MILES, "too_far")
    )


def split_valid(trips: DataFrame, month: date) -> tuple[DataFrame, DataFrame]:
    """Returns (valid, rejected). Rejected rows keep their reason instead of disappearing.

    Together they always hold every input row. Repeats of the same trip are rejected as
    duplicates, but only among otherwise valid rows: a refund must not push out the real trip.
    """
    checked = trips.withColumn("reason", rejection_reason(month))
    broken = checked.where(F.col("reason").isNotNull())
    same_trip = Window.partitionBy(*TRIP_KEY).orderBy(F.col("total").desc(), F.col("miles").desc())
    ranked = checked.where(F.col("reason").isNull()).withColumn("_n", F.row_number().over(same_trip))
    duplicates = ranked.where(F.col("_n") > 1).drop("_n").withColumn("reason", F.lit("duplicate"))
    valid = (
        ranked.where(F.col("_n") == 1)
        .drop("_n", "reason")
        .withColumn("minutes", (F.unix_timestamp("dropoff_at") - F.unix_timestamp("pickup_at")) / 60)
    )
    return valid, broken.unionByName(duplicates)


def quality_report(rejected: DataFrame) -> DataFrame:
    return rejected.groupBy("reason").agg(F.count("*").alias("trips")).orderBy(F.col("trips").desc(), "reason")


def zone_revenue(valid: DataFrame, zones: DataFrame) -> DataFrame:
    """Trips and money per pickup zone. The lookup is tiny, so it is broadcast, not shuffled."""
    per_zone = valid.groupBy("pickup_zone_id").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total"), 2).alias("revenue"),
        F.round(F.avg("miles"), 2).alias("avg_miles"),
    )
    return (
        per_zone.join(F.broadcast(zones), F.col("pickup_zone_id") == F.col("zone_id"), "left")
        .select(
            "pickup_zone_id",
            F.coalesce("borough", F.lit("Unknown")).alias("borough"),
            F.coalesce("zone", F.lit("Unknown")).alias("zone"),
            "trips",
            "revenue",
            "avg_miles",
        )
        .orderBy(F.col("revenue").desc(), "pickup_zone_id")
    )


def hourly_demand(valid: DataFrame) -> DataFrame:
    """Trips and typical speed per weekday (1 = Monday) and hour.

    A month has five of some weekdays and four of others, so totals alone cannot be compared.
    """
    return (
        valid.groupBy((F.weekday("pickup_at") + 1).alias("weekday"), F.hour("pickup_at").alias("hour"))
        .agg(
            F.count("*").alias("trips"),
            F.round(F.count("*") / F.countDistinct(F.to_date("pickup_at"))).cast("int").alias("trips_per_day"),
            F.round(F.expr("percentile_approx(miles / (minutes / 60), 0.5)"), 1).alias("median_mph"),
        )
        .orderBy("weekday", "hour")
    )


def daily_tips(valid: DataFrame) -> DataFrame:
    """Tip share per day. Card payments only: cash tips are not recorded in this dataset."""
    return (
        valid.where(F.col("payment_type") == 1)
        .groupBy(F.to_date("pickup_at").alias("date"))
        .agg(F.count("*").alias("card_trips"), F.round(100 * F.sum("tip") / F.sum("fare"), 1).alias("tip_percent"))
        .orderBy("date")
    )
