"""Generate synthetic invoice & control CSV data for the STAR2-style PySpark ETL demo.

Includes intentional duplicates, null customer IDs, and negative amounts so the
Validated layer visibly quarantines bad records and reconciles counts.
(100% synthetic data — no proprietary or employer records.)
"""

from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

OUT_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"


def generate(rows: int = 500, seed: int = 42) -> Path:
    rng = random.Random(seed)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = OUT_DIR / "invoices_stage.csv"

    regions = ["NORTH", "SOUTH", "EAST", "WEST"]
    statuses = ["OPEN", "VALIDATED", "POSTED", "SETTLED"]
    base_date = date(2026, 1, 1)

    records: list[dict[str, str]] = []
    for i in range(1, rows + 1):
        inv_id = f"INV-{10000 + i}"
        cust_id = f"CUST-{rng.randint(100, 199)}"
        inv_date = base_date + timedelta(days=rng.randint(0, 89))
        amount = round(rng.uniform(250.0, 25000.0), 2)
        region = rng.choice(regions)
        status = rng.choice(statuses)

        # Inject controlled data-quality issues (~5%)
        if i % 40 == 0:
            cust_id = ""  # Missing customer ID
        elif i % 55 == 0:
            amount = -abs(amount)  # Negative invoice amount

        records.append(
            {
                "invoice_id": inv_id,
                "customer_id": cust_id,
                "invoice_date": inv_date.isoformat(),
                "amount_inr": f"{amount:.2f}",
                "region": region,
                "lifecycle_status": status,
                "updated_at": f"{inv_date.isoformat()}T{rng.randint(0,23):02d}:15:00",
            }
        )

    # Inject 10 duplicate rows with newer updated_at timestamps
    for dup in records[:10]:
        newer = dict(dup)
        newer["updated_at"] = "2026-04-01T08:00:00"
        newer["lifecycle_status"] = "SETTLED"
        records.append(newer)

    fieldnames = [
        "invoice_id",
        "customer_id",
        "invoice_date",
        "amount_inr",
        "region",
        "lifecycle_status",
        "updated_at",
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    print(f"Generated {len(records)} synthetic rows -> {csv_path}")
    return csv_path


if __name__ == "__main__":
    generate()
