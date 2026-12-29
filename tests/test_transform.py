from pipeline import transform
from pipeline.generate import generate

COLS = [f.name for f in transform.RAW_SCHEMA.fields]


def rows(spark, data):
    return spark.createDataFrame(data, schema=transform.RAW_SCHEMA)


def order(
    oid,
    cust="C1",
    country="TR",
    product="desk",
    cat="furniture",
    qty=1,
    price=10.0,
    ts="2026-01-01T10:00:00",
    status="paid",
):
    return (oid, cust, country, product, cat, qty, price, ts, status)


def test_clean_drops_invalid_rows(spark):
    df = rows(
        spark,
        [
            order("1"),
            order("2", cust=None),
            order("3", qty=0),
            order("4", qty=-1),
            order("5", price=0.0),
            order("6", ts="garbage"),
        ],
    )
    assert [r.order_id for r in transform.clean(df).collect()] == ["1"]


def test_clean_keeps_latest_duplicate(spark):
    df = rows(
        spark,
        [
            order("1", ts="2026-01-01T10:00:00", status="paid"),
            order("1", ts="2026-01-01T12:00:00", status="refunded"),
        ],
    )
    out = transform.clean(df).collect()
    assert len(out) == 1 and out[0].status == "refunded"


def test_clean_computes_revenue(spark):
    out = transform.clean(rows(spark, [order("1", qty=3, price=2.5)])).first()
    assert out.revenue == 7.5


def test_daily_revenue_counts_only_paid(spark):
    df = transform.clean(
        rows(
            spark,
            [
                order("1", qty=2, price=10.0),
                order("2", qty=1, price=5.0, ts="2026-01-01T18:00:00"),
                order("3", qty=9, price=9.0, status="refunded"),
                order("4", country="DE", qty=1, price=1.0),
            ],
        )
    )
    result = {(str(r.date), r.country): (r.revenue, r.orders) for r in transform.daily_revenue(df).collect()}
    assert result == {("2026-01-01", "DE"): (1.0, 1), ("2026-01-01", "TR"): (25.0, 2)}


def test_top_products_ranked_by_revenue(spark):
    df = transform.clean(
        rows(
            spark,
            [
                order("1", product="lamp", qty=1, price=5.0),
                order("2", product="desk", qty=1, price=50.0),
                order("3", product="pen", qty=10, price=1.0),
            ],
        )
    )
    assert [r.product for r in transform.top_products(df, 2).collect()] == ["desk", "pen"]


def test_customer_summary(spark):
    df = transform.clean(
        rows(
            spark,
            [
                order("1", cust="A", price=10.0, ts="2026-01-01T00:00:00"),
                order("2", cust="A", price=20.0, ts="2026-02-01T00:00:00", status="refunded"),
                order("3", cust="B", price=5.0),
            ],
        )
    )
    a = {r.customer_id: r for r in transform.customer_summary(df).collect()}["A"]
    assert (a.paid_orders, a.revenue, a.refunds) == (1, 10.0, 1)
    assert a.first_order < a.last_order


def test_generated_data_contains_the_planted_bad_rows(spark):
    data = generate(200)
    df = spark.createDataFrame([[str(r[c]) if r[c] != "" else None for c in COLS] for r in data], COLS)
    df = df.selectExpr(
        "order_id",
        "customer_id",
        "country",
        "product",
        "category",
        "cast(quantity as int) quantity",
        "cast(unit_price as double) unit_price",
        "order_ts",
        "status",
    )
    assert df.count() - transform.clean(df).count() == 5  # 4 invalid rows + 1 superseded duplicate
