import argparse
import json
import random
import uuid
from datetime import datetime, timezone

import boto3
from faker import Faker

fake = Faker()


def build_order(order_id: str, rep_id: str) -> dict:
    amount = round(random.uniform(250.0, 5000.0), 2)
    commission_rate = random.choice([0.05, 0.08, 0.10, 0.12])
    return {
        "order_id": order_id,
        "rep_id": rep_id,
        "territory": random.choice(["WEST", "NORTH", "SOUTH", "EAST"]),
        "drug_sku": f"SKU-{random.randint(100, 999)}",
        "amount": amount,
        "commission_rate": commission_rate,
        "event_time": datetime.now(timezone.utc).isoformat(),
        "customer_city": fake.city(),
    }


def main():
    parser = argparse.ArgumentParser(description="Send synthetic pharma orders to Kinesis")
    parser.add_argument("--stream", default="pharma-data-44-orders-stream")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--count", type=int, default=15)
    parser.add_argument("--reps", type=int, default=4)
    parser.add_argument("--duplicate-last", action="store_true", help="Replay the final order_id to test idempotency")
    args = parser.parse_args()

    client = boto3.client("kinesis", region_name=args.region)
    rep_ids = [f"REP-{i:03d}" for i in range(1, args.reps + 1)]

    orders = [
        build_order(order_id=str(uuid.uuid4()), rep_id=random.choice(rep_ids))
        for _ in range(args.count)
    ]
    if args.duplicate_last and orders:
        dup = dict(orders[-1])
        orders.append(dup)

    entries = [
        {
            "Data": json.dumps(o).encode("utf-8"),
            "PartitionKey": o["rep_id"],
        }
        for o in orders
    ]

    sent = 0
    for i in range(0, len(entries), 500):
        chunk = entries[i : i + 500]
        resp = client.put_records(StreamName=args.stream, Records=chunk)
        failed = resp.get("FailedRecordCount", 0)
        sent += len(chunk) - failed
        if failed:
            print(f"Warning: {failed} records failed in batch {i // 500}")

    print(f"Published {sent}/{len(orders)} records to {args.stream}")
    if args.duplicate_last and orders:
        print(f"Replayed duplicate order_id={orders[-1]['order_id']} for rep_id={orders[-1]['rep_id']}")


if __name__ == "__main__":
    main()
