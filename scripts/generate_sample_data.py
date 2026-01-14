from __future__ import annotations

import argparse
import json
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

COUNTRIES = ["BR", "US", "MX", "AR"]
CURRENCIES = ["BRL", "USD", "EUR"]
PAYMENT_METHODS = ["credit_card", "pix", "debit_card", "paypal"]
EVENT_TYPES = ["page_view", "add_to_cart", "checkout_start"]


def dt_partition(base: Path, source: str, entity: str, date: str) -> Path:
    p = base / source / entity / f"dt={date}"
    p.mkdir(parents=True, exist_ok=True)
    return p


def main(date: str) -> None:
    project_root = Path.cwd()
    landing = project_root / "data" / "landing"
    reference = project_root / "data" / "reference"
    reference.mkdir(parents=True, exist_ok=True)

    rng = random.Random(42)
    day = datetime.fromisoformat(date)
    n_customers = 200
    n_tx = 1200
    n_events = 5000

    # Customers CSV
    customers = []
    for i in range(n_customers):
        cid = str(uuid.uuid4())
        signup = day - timedelta(days=rng.randint(0, 365))
        customers.append(
            {
                "customer_id": cid,
                "full_name": f"Customer {i}",
                "email": f"customer{i}@example.com",
                "country": rng.choice(COUNTRIES),
                "signup_ts": signup.isoformat(),
                "birth_date": (day - timedelta(days=365 * rng.randint(18, 70))).date().isoformat(),
            }
        )
    cust_df = pd.DataFrame(customers)
    cust_path = dt_partition(landing, "files", "customers", date) / "customers.csv"
    cust_df.to_csv(cust_path, index=False)

    # Transactions Parquet (and some updates to simulate CDC)
    tx = []
    for _ in range(n_tx):
        tid = str(uuid.uuid4())
        cid = customers[rng.randint(0, n_customers - 1)]["customer_id"]
        ts = day + timedelta(seconds=rng.randint(0, 86399))
        amount = round(rng.uniform(5, 500), 2)
        status = rng.choices(["approved", "declined", "refunded"], weights=[0.85, 0.1, 0.05])[0]
        updated_at = ts + timedelta(minutes=rng.randint(0, 120))
        tx.append(
            {
                "transaction_id": tid,
                "customer_id": cid,
                "event_ts": ts.isoformat(),
                "amount": amount,
                "currency": rng.choice(CURRENCIES),
                "payment_method": rng.choice(PAYMENT_METHODS),
                "status": status,
                "merchant_id": f"m_{rng.randint(1, 50)}",
                "updated_at": updated_at.isoformat(),
            }
        )

    # simulate updates: pick 30 tx and change status/amount with later updated_at
    for _i in range(30):
        row = tx[rng.randint(0, len(tx) - 1)]
        row["status"] = "refunded" if row["status"] == "approved" else row["status"]
        row["amount"] = round(float(row["amount"]) * rng.uniform(0.8, 1.2), 2)
        row["updated_at"] = (
            datetime.fromisoformat(row["updated_at"]) + timedelta(hours=6)
        ).isoformat()

    tx_df = pd.DataFrame(tx)
    tx_path = dt_partition(landing, "files", "transactions", date) / "transactions.parquet"
    tx_df.to_parquet(tx_path, index=False)

    # Events JSONL
    events_path = dt_partition(landing, "files", "events", date) / "events.jsonl"
    with events_path.open("w", encoding="utf-8") as f:
        for _ in range(n_events):
            cid = customers[rng.randint(0, n_customers - 1)]["customer_id"]
            ts = day + timedelta(seconds=rng.randint(0, 86399))
            ev = {
                "event_id": str(uuid.uuid4()),
                "customer_id": cid,
                "session_id": str(uuid.uuid4()),
                "event_ts": ts.isoformat(),
                "event_type": rng.choice(EVENT_TYPES),
                "page": rng.choice(["/", "/pdp", "/cart", "/checkout", "/search"]),
                "device_type": rng.choice(["mobile", "desktop"]),
                "ip": f"192.168.{rng.randint(0,255)}.{rng.randint(0,255)}",
                "user_agent": "sample-agent",
            }
            f.write(json.dumps(ev) + "\n")

    # Mock exchange rates fallback (reference)
    # Base USD rates for simplicity
    mock_rates = {
        "base": "USD",
        "date": date,
        "rates": {"USD": 1.0, "BRL": 5.0, "EUR": 0.9},
    }
    (reference / "fx_rates_mock.json").write_text(json.dumps(mock_rates), encoding="utf-8")

    print(f"Generated landing data for dt={date}")
    print(f"- {cust_path}")
    print(f"- {tx_path}")
    print(f"- {events_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="Partition date YYYY-MM-DD")
    args = parser.parse_args()
    main(args.date)
