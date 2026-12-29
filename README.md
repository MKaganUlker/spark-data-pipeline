# spark-data-pipeline

A batch ETL pipeline in **PySpark**: raw e-commerce orders (CSV) go through a data-quality
step and come out as three analytics tables in Parquet.

```
orders.csv ──read_raw (explicit schema)──► clean ──┬─► daily_revenue   (partitioned by country)
                                                    ├─► top_products
                                                    └─► customer_summary
```

## Steps

| Step | What it does |
|---|---|
| `read_raw` | Reads CSV with a fixed schema, so a bad file cannot silently change column types |
| `clean` | Drops rows with no customer, non-positive quantity/price or an unparseable timestamp; de-duplicates `order_id` keeping the latest version (window function); adds `revenue` |
| `daily_revenue` | Paid revenue and order count per day and country |
| `top_products` | Products ranked by paid revenue |
| `customer_summary` | Paid orders, revenue, refunds, first and last order per customer |

Every step is a pure function `DataFrame -> DataFrame` in `pipeline/transform.py`, so each
one is unit-tested on small in-memory data (`tests/test_transform.py`).

The sample data (`pipeline/generate.py`) is synthetic and seeded, with planted bad rows
(negative quantity, missing customer, zero price, broken timestamp, a later duplicate) that
the tests expect the cleaning step to remove.

## Run

Needs Java 8+ and Python 3.10+.

```bash
pip install -r requirements-dev.txt
pytest -q
python -m pipeline.generate
python -m pipeline.run --input data/raw/orders.csv --output data/out
```

CI (GitHub Actions, free) runs the tests and then the full job end to end on Linux.
The code uses only standard Spark APIs and runs in local mode; it has not been run on a
cluster or Databricks.

## How it was built

Written with AI coding agents (Claude Code).
