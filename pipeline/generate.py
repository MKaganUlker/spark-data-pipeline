"""Deterministic synthetic order data, including deliberately bad rows."""

import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

PRODUCTS = {
    "laptop": ("electronics", 950.0),
    "headphones": ("electronics", 120.0),
    "monitor": ("electronics", 240.0),
    "desk": ("furniture", 310.0),
    "chair": ("furniture", 180.0),
    "lamp": ("furniture", 45.0),
    "notebook": ("stationery", 4.5),
    "pen set": ("stationery", 12.0),
}
COUNTRIES = ["TR", "DE", "NL", "FR", "GB", "US"]
STATUSES = ["paid"] * 8 + ["refunded", "cancelled"]
FIELDS = ["order_id", "customer_id", "country", "product", "category", "quantity", "unit_price", "order_ts", "status"]


def generate(rows: int = 5000, seed: int = 42) -> list[dict]:
    rng = random.Random(seed)
    start = datetime(2026, 1, 1)
    out = []
    for i in range(rows):
        product = rng.choice(list(PRODUCTS))
        category, price = PRODUCTS[product]
        out.append(
            {
                "order_id": f"O{i:06d}",
                "customer_id": f"C{rng.randint(1, 600):04d}",
                "country": rng.choice(COUNTRIES),
                "product": product,
                "category": category,
                "quantity": rng.randint(1, 4),
                "unit_price": round(price * rng.uniform(0.9, 1.1), 2),
                "order_ts": (start + timedelta(minutes=rng.randint(0, 60 * 24 * 90))).isoformat(),
                "status": rng.choice(STATUSES),
            }
        )
    # Bad rows the pipeline must handle.
    out[10]["quantity"] = -2
    out[11]["customer_id"] = ""
    out[12]["unit_price"] = 0
    out[13]["order_ts"] = "not-a-date"
    dup = dict(out[20])
    dup["order_ts"] = (datetime.fromisoformat(dup["order_ts"]) + timedelta(hours=1)).isoformat()
    dup["status"] = "refunded"
    out.append(dup)
    return out


def write_csv(rows: list[dict], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--output", default="data/raw/orders.csv")
    p.add_argument("--rows", type=int, default=5000)
    a = p.parse_args()
    data = generate(a.rows)
    write_csv(data, Path(a.output))
    print(f"wrote {len(data)} rows to {a.output}")
