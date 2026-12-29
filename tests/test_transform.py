from datetime import date, datetime

import pytest

from pipeline import transform as t

MONTH = date(2024, 1, 1)
TRIP_SCHEMA = (
    "vendor_id int, pickup_at timestamp_ntz, dropoff_at timestamp_ntz, pickup_zone_id int, dropoff_zone_id int, "
    "miles double, payment_type int, fare double, tip double, total double"
)
DEFAULT = {
    "vendor_id": 1,
    "pickup_at": datetime(2024, 1, 1, 10, 0),  # a Monday
    "dropoff_at": datetime(2024, 1, 1, 10, 30),
    "pickup_zone_id": 1,
    "dropoff_zone_id": 2,
    "miles": 5.0,
    "payment_type": 1,
    "fare": 20.0,
    "tip": 4.0,
    "total": 25.0,
}


def make(spark, *changes):
    """Builds trips from the defaults. Going through timestamp_ntz, as in the source files, keeps
    the times independent of the time zone of the machine running the tests."""
    df = spark.createDataFrame([tuple((DEFAULT | c).values()) for c in changes], TRIP_SCHEMA)
    return df.withColumns({c: df[c].cast("timestamp") for c in ("pickup_at", "dropoff_at")})


BROKEN = [
    ({"fare": None}, "missing_value"),
    ({"pickup_at": datetime(2023, 12, 31, 23, 59)}, "outside_month"),
    ({"pickup_at": datetime(2024, 2, 1), "dropoff_at": datetime(2024, 2, 1, 1)}, "outside_month"),
    ({"dropoff_at": DEFAULT["pickup_at"]}, "no_duration"),
    ({"dropoff_at": datetime(2024, 1, 1, 14, 1)}, "too_long"),
    ({"fare": -20.0, "total": -25.0}, "not_a_positive_fare"),
    ({"miles": 0.0}, "no_distance"),
    ({"miles": 100.5}, "too_far"),
]


def test_each_rule_rejects_with_its_reason(spark):
    # The vendor id marks the row, so one Spark job checks every rule.
    df = make(spark, *[c | {"vendor_id": i} for i, (c, _) in enumerate(BROKEN)])
    valid, rejected = t.split_valid(df, MONTH)
    assert valid.count() == 0
    assert {r.vendor_id: r.reason for r in rejected.collect()} == {i: why for i, (_, why) in enumerate(BROKEN)}


def test_boundary_values_are_valid(spark):
    df = make(
        spark,
        {"pickup_at": datetime(2024, 1, 1), "dropoff_at": datetime(2024, 1, 1, 4)},
        {"pickup_at": datetime(2024, 1, 31, 23, 59, 59), "dropoff_at": datetime(2024, 2, 1, 0, 10)},
        {"miles": 100.0},
    )
    valid, rejected = t.split_valid(df, MONTH)
    assert (valid.count(), rejected.count()) == (3, 0)


def test_duplicate_is_rejected_but_a_refund_does_not_replace_the_trip(spark):
    refund = {"fare": -20.0, "total": -25.0}
    valid, rejected = t.split_valid(make(spark, {}, {}, refund), MONTH)
    assert [r.total for r in valid.collect()] == [25.0]
    assert {r.reason: r.trips for r in t.quality_report(rejected).collect()} == {
        "duplicate": 1,
        "not_a_positive_fare": 1,
    }


def test_no_row_is_lost_when_every_column_can_be_null(spark):
    df = make(spark, {}, *[{c: None} for c in DEFAULT])
    valid, rejected = t.split_valid(df, MONTH)
    assert valid.count() + rejected.count() == len(DEFAULT) + 1


def test_zone_revenue_keeps_trips_from_unknown_zones(spark):
    zones = spark.createDataFrame([(1, "Queens", "JFK Airport", "Airports")], t.ZONE_SCHEMA)
    valid, _ = t.split_valid(make(spark, {}, {"vendor_id": 2, "miles": 7.0}, {"pickup_zone_id": 999}), MONTH)
    rows = [tuple(r) for r in t.zone_revenue(valid, zones).collect()]
    assert rows == [(1, "Queens", "JFK Airport", 2, 50.0, 6.0), (999, "Unknown", "Unknown", 1, 25.0, 5.0)]


def test_hourly_demand_starts_on_monday_and_averages_over_days(spark):
    sunday = {"pickup_at": datetime(2024, 1, 7, 23, 0), "dropoff_at": datetime(2024, 1, 7, 23, 15)}
    next_monday = {"pickup_at": datetime(2024, 1, 8, 10, 0), "dropoff_at": datetime(2024, 1, 8, 10, 30)}
    trips = [{}, {"vendor_id": 2}, {"vendor_id": 3}, next_monday, sunday]
    valid, _ = t.split_valid(make(spark, *trips), MONTH)
    assert [tuple(r) for r in t.hourly_demand(valid).collect()] == [(1, 10, 4, 2, 10.0), (7, 23, 1, 1, 20.0)]


def test_daily_tips_ignores_cash(spark):
    cash = {"vendor_id": 2, "payment_type": 2, "tip": 0.0}
    valid, _ = t.split_valid(make(spark, {}, cash), MONTH)
    assert [tuple(r) for r in t.daily_tips(valid).collect()] == [(date(2024, 1, 1), 1, 20.0)]


def test_read_trips_fails_on_a_missing_column(spark):
    spark.createDataFrame([(1,)], "VendorID int").createOrReplaceTempView("broken")

    class Reader:
        class read:  # noqa: N801
            parquet = staticmethod(lambda _: spark.table("broken"))

    with pytest.raises(Exception, match="tpep_pickup_datetime"):
        t.read_trips(Reader, "unused")
