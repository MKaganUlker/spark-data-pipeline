# spark-data-pipeline

[![ci](https://github.com/MKaganUlker/spark-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/MKaganUlker/spark-data-pipeline/actions/workflows/ci.yml)

A batch pipeline in **PySpark** over real data: one month of New York yellow taxi trips
(2,964,624 rows for January 2024) is checked row by row, split into valid and rejected trips,
and turned into analytics tables in Parquet.

```mermaid
flowchart LR
    R[(trips.parquet<br/>2.96M rows)] --> S{Quality rules}
    S -->|96.7%| V[valid]
    S -->|3.3%, with a reason| X[(rejected)]
    X --> Q[(quality_report)]
    Z[(zones.csv)] -->|broadcast join| A
    V --> A[(zone_revenue)]
    V --> H[(hourly_demand)]
    V --> T[(daily_tips)]
```

## What the data looked like

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/demand-dark.svg">
  <img alt="Average taxi trips per day by weekday and hour; busiest on Thursday at 18:00" src="docs/demand-light.svg">
</picture>

The totals point to Wednesday at 18:00, but January 2024 had five Wednesdays and four Thursdays.
Per day, Thursday is busier, so `hourly_demand` reports both.

| Reason | Trips (January 2024) |
|---|---|
| no_distance | 55,855 |
| not_a_positive_fare (refunds, voids) | 38,260 |
| too_long (over 4 hours) | 1,878 |
| no_duration | 870 |
| too_far (over 100 miles) | 55 |
| outside_month | 18 |
| duplicate | 8 |

In total 96,944 trips (3.3%) are rejected. JFK Airport is the pickup zone with the most revenue,
11.2 million USD from 138,270 trips.

## Design decisions

- **Nothing disappears.** Rejected rows are written with the first rule they broke, and the job
  stops if valid + rejected does not equal the input.
- **Refunds are not duplicates.** Dropping repeats of the same trip key straight away would remove
  31,109 rows, and could keep the refund instead of the trip. Checking the rules first leaves 8 real duplicates.
- **Trips from unknown zones are kept**: the zone lookup is a left join.
- **Tips use card payments only**, because this dataset does not record cash tips.
- Every step is a function `DataFrame -> DataFrame` in `pipeline/transform.py`, tested on small
  in-memory rows, including the limits of each rule and a null in every column.

## Run

Needs Java 8+ and Python 3.10+. The download is about 50 MB.

```bash
pip install -r requirements-dev.txt
pytest -q
python -m pipeline.download --month 2024-01
python -m pipeline.run --month 2024-01              # tables in data/out
python -m pipeline.run --month 2024-01 --show-only  # print only (Windows without winutils)
```

CI (GitHub Actions, free) runs the tests and then the whole month end to end. The job runs in
Spark local mode; it has not been run on a cluster or Databricks.

Data: [NYC Taxi & Limousine Commission trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## How it was built

Written with AI coding agents (Claude Code).
