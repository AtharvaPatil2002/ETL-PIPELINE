#!/usr/bin/env python3
"""
Phase 1: synthetic pharma sales data generator (raw zone).

Output layout (mirrors the S3 key layout you'll use for the raw zone):

    out/raw/reps/dt=2026-11-01/reps_20261101.csv
    out/raw/territories/dt=.../territories_YYYYMMDD.csv
    out/raw/products/dt=.../products_YYYYMMDD.csv
    out/raw/targets/dt=.../targets_YYYYMMDD.csv            (1st of each month + first run day)
    out/raw/transactions/dt=.../transactions_YYYYMMDD.csv
    out/raw/order_events/dt=.../order_events_YYYYMMDD.jsonl (JSON Lines, replayed as a stream in a later phase)
    out/_ground_truth/dq_manifest_YYYYMMDD.jsonl            (every defect injected; NOT part of the raw zone)

Usage:
    pip install faker
    python generate_pharma_data.py --start-date 2026-11-01 --days 30 --reps 60 --dirty-rate 0.05
    aws s3 sync out/raw s3://<your-bucket>/raw/
"""
import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from faker import Faker

# --------------------------------------------------------------------------- #
# Static reference data
# --------------------------------------------------------------------------- #
TERRITORIES = [
    ("Mumbai West", "West"), ("Mumbai Central", "West"), ("Pune", "West"),
    ("Ahmedabad", "West"), ("Nagpur", "West"), ("Delhi North", "North"),
    ("Delhi South", "North"), ("Gurugram", "North"), ("Lucknow", "North"),
    ("Chandigarh", "North"), ("Bengaluru", "South"), ("Chennai", "South"),
    ("Hyderabad", "South"), ("Kochi", "South"), ("Kolkata", "East"),
    ("Bhubaneswar", "East"),
]

# (name, therapeutic_area, list_price_inr) -- fictional brand names
PRODUCTS = [
    ("Cardivex 10mg", "Cardiology", 142.50), ("Lipidex 20", "Cardiology", 96.00),
    ("Glucotrol-M 500", "Diabetes", 78.25), ("Thyronorm 50", "Endocrine", 64.00),
    ("Respiralin Inhaler", "Respiratory", 310.00), ("Neurovia 75", "Neurology", 188.00),
    ("Psychotex 25", "CNS", 121.00), ("Oncoreg 250", "Oncology", 2450.00),
    ("Gastrozen 40", "Gastro", 58.00), ("Painaway SR", "Pain", 72.50),
    ("Dermacalm Cream", "Dermatology", 134.00), ("Immunoguard 20", "Immunology", 890.00),
    ("Antibix 500", "Infectious Disease", 165.00), ("Osteofix 70", "Orthopedics", 210.00),
    ("Hemoboost Fe", "Hematology", 99.00),
]

CUSTOMER_TYPES = ["Hospital", "Pharmacy", "Clinic", "Distributor"]

# Column orders (explicit so empty days still produce a valid header)
REP_COLS = ["rep_id", "rep_name", "email", "hire_date", "territory_id", "manager_id", "status"]
TERRITORY_COLS = ["territory_id", "territory_name", "zone"]
PRODUCT_COLS = ["product_id", "product_name", "therapeutic_area", "list_price", "currency"]
TARGET_COLS = ["target_id", "rep_id", "product_id", "target_month", "target_units", "target_revenue"]
TXN_COLS = [
    "transaction_id", "transaction_date", "rep_id", "territory_id", "product_id",
    "customer_id", "customer_type", "quantity", "unit_price", "discount_pct",
    "net_amount", "currency", "created_at",
]

BAD_DATE_LITERALS = ["2026-02-30", "2026-13-01", "00/00/0000", "not_a_date", "N/A", "31-31-2026"]
ALT_DATE_FORMATS = ["%d/%m/%Y", "%m-%d-%Y", "%Y/%m/%d", "%d %b %Y"]  # valid, but inconsistent


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def write_csv(path: Path, rows: list, cols: list):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


def write_jsonl(path: Path, rows: list):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def partition_path(root: Path, entity: str, d: date, ext: str) -> Path:
    return root / "raw" / entity / f"dt={d.isoformat()}" / f"{entity}_{d:%Y%m%d}.{ext}"


def rand_hex(rng: random.Random, n: int = 10) -> str:
    return f"{rng.getrandbits(n * 4):0{n}x}"


def rand_ts(rng: random.Random, d: date) -> datetime:
    """Random UTC timestamp roughly inside Indian business hours (03:30-12:30 UTC)."""
    secs = rng.randint(3 * 3600 + 1800, 12 * 3600 + 1800)
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc) + timedelta(seconds=secs)


def iso_z(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------- #
# Dirty data injection
# --------------------------------------------------------------------------- #
def make_bad_date(rng: random.Random, clean_value: str) -> str:
    kind = rng.choice(["alt_format", "impossible", "future", "garbage"])
    try:
        parsed = datetime.fromisoformat(clean_value[:10])
    except ValueError:
        parsed = datetime(2026, 1, 1)
    if kind == "alt_format":
        return parsed.strftime(rng.choice(ALT_DATE_FORMATS))
    if kind == "future":
        return "2099-01-01"
    return rng.choice(BAD_DATE_LITERALS)


def inject_dirt(rows, *, rng, rate, entity, day, key, nullable, null_values,
                manifest, date_field=None, rep_field=None, numeric_field=None):
    """
    Corrupt ~`rate` of rows. Defects: null_field, duplicate, bad_date,
    unknown_rep_id, plus conflicting_duplicate / negative_value when numeric_field is set.
    Every injected defect is appended to `manifest` so later phases can be tested.
    """
    out = []
    for row in rows:
        if rng.random() >= rate:
            out.append(row)
            continue

        defects = ["null_field", "duplicate"]
        if date_field:
            defects.append("bad_date")
        if rep_field:
            defects.append("unknown_rep_id")
        if numeric_field:
            defects += ["conflicting_duplicate", "negative_value"]
        defect = rng.choice(defects)

        row = dict(row)
        detail = None
        extra = None

        if defect == "null_field":
            detail = rng.choice(nullable)
            row[detail] = rng.choice(null_values)
        elif defect == "bad_date":
            detail = date_field
            row[date_field] = make_bad_date(rng, str(row[date_field]))
        elif defect == "unknown_rep_id":
            detail = rep_field
            row[rep_field] = f"REP{rng.randint(9000, 9999)}"
        elif defect == "negative_value":
            detail = numeric_field
            row[numeric_field] = -abs(row[numeric_field])
        elif defect == "duplicate":
            extra = dict(row)
        elif defect == "conflicting_duplicate":
            extra = dict(row)
            detail = numeric_field
            extra[numeric_field] = row[numeric_field] + rng.randint(1, 5)

        out.append(row)
        if extra is not None:
            out.append(extra)

        manifest.append({
            "entity": entity, "dt": day.isoformat(), "key": row.get(key),
            "defect": defect, "field": detail,
        })
    return out


# --------------------------------------------------------------------------- #
# Master data
# --------------------------------------------------------------------------- #
def build_territories():
    return [
        {"territory_id": f"T{i + 1:03d}", "territory_name": name, "zone": zone}
        for i, (name, zone) in enumerate(TERRITORIES)
    ]


def build_products():
    return [
        {"product_id": f"P{i + 1:04d}", "product_name": n, "therapeutic_area": a,
         "list_price": price, "currency": "INR"}
        for i, (n, a, price) in enumerate(PRODUCTS)
    ]


def build_reps(fake, rng, n_reps, territories, today):
    n_mgr = max(3, n_reps // 12)
    reps = []
    for i in range(n_reps):
        is_mgr = i < n_mgr
        reps.append({
            "rep_id": f"REP{i + 1:04d}",
            "rep_name": fake.name(),
            "email": None,  # filled below once the name is known
            "hire_date": fake.date_between(start_date="-8y", end_date="-6M").isoformat(),
            "territory_id": rng.choice(territories)["territory_id"],
            "manager_id": "" if is_mgr else f"REP{rng.randint(1, n_mgr):04d}",
            "status": "ACTIVE",
        })
        handle = reps[-1]["rep_name"].lower().replace(" ", ".").replace("..", ".")
        reps[-1]["email"] = f"{handle}{i + 1}@examplepharma.in"
    return reps


def build_customers(fake, rng, n=250):
    return [{"customer_id": f"CUST{i + 1:05d}", "customer_type": rng.choice(CUSTOMER_TYPES)}
            for i in range(n)]


def build_targets(rng, reps, products, d):
    rows = []
    price = {p["product_id"]: p["list_price"] for p in products}
    for rep in reps:
        for p in rng.sample(products, k=5):
            units = rng.randint(50, 500)
            rows.append({
                "target_id": f"TGT-{d:%Y%m}-{rep['rep_id']}-{p['product_id']}",
                "rep_id": rep["rep_id"],
                "product_id": p["product_id"],
                "target_month": d.strftime("%Y-%m"),
                "target_units": units,
                "target_revenue": round(units * price[p["product_id"]] * rng.uniform(0.9, 1.1), 2),
            })
    return rows


# --------------------------------------------------------------------------- #
# Daily facts: transactions + order events
# --------------------------------------------------------------------------- #
def build_transactions(rng, d, reps, products, customers, mean_per_rep):
    factor = 0.3 if d.weekday() >= 5 else 1.0
    rows = []
    for rep in reps:
        if rep["status"] != "ACTIVE":
            continue
        n = max(0, round(rng.gauss(mean_per_rep * factor, 1.5)))
        for _ in range(n):
            prod = rng.choice(products)
            cust = rng.choice(customers)
            qty = rng.choices([1, 2, 5, 10, 25, 50, 100], weights=[10, 15, 25, 25, 15, 7, 3])[0]
            disc = rng.choice([0, 0, 0, 5, 10, 15])
            price = prod["list_price"]
            rows.append({
                "transaction_id": f"TXN{d:%Y%m%d}{rand_hex(rng, 8)}".upper(),
                "transaction_date": d.isoformat(),
                "rep_id": rep["rep_id"],
                "territory_id": rep["territory_id"],
                "product_id": prod["product_id"],
                "customer_id": cust["customer_id"],
                "customer_type": cust["customer_type"],
                "quantity": qty,
                "unit_price": price,
                "discount_pct": disc,
                "net_amount": round(qty * price * (1 - disc / 100), 2),
                "currency": "INR",
                "created_at": iso_z(rand_ts(rng, d)),
            })
    return rows


def build_order_events(rng, d, txns):
    """Every transaction -> order_placed; ~85% shipped later; ~5% cancelled."""
    events = []

    def base(txn, etype, ts, details=None):
        return {
            "event_id": f"EVT-{rand_hex(rng, 12)}",
            "event_type": etype,
            "event_ts": iso_z(ts),
            "schema_version": 1,
            "order_id": txn["transaction_id"],
            "rep_id": txn["rep_id"],
            "customer_id": txn["customer_id"],
            "product_id": txn["product_id"],
            "quantity": txn["quantity"],
            "net_amount": txn["net_amount"],
            "currency": "INR",
            "details": details or {},
        }

    for t in txns:
        placed_at = datetime.strptime(t["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        events.append(base(t, "order_placed", placed_at,
                           {"channel": rng.choice(["field_rep", "portal", "phone"])}))
        r = rng.random()
        if r < 0.85:
            events.append(base(t, "order_shipped", placed_at + timedelta(minutes=rng.randint(30, 360)),
                               {"warehouse": rng.choice(["BOM-01", "DEL-02", "BLR-01", "CCU-01"]),
                                "carrier": rng.choice(["BlueDart", "Delhivery", "DTDC"])}))
        elif r < 0.90:
            events.append(base(t, "order_cancelled", placed_at + timedelta(minutes=rng.randint(10, 120)),
                               {"reason": rng.choice(["customer_request", "out_of_stock", "credit_hold"])}))

    # mild out-of-order delivery: swap ~10% of events with a near neighbour
    events.sort(key=lambda e: e["event_ts"])
    for i in range(len(events)):
        if rng.random() < 0.10:
            j = min(len(events) - 1, i + rng.randint(1, 5))
            events[i], events[j] = events[j], events[i]
    return events


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="out", help="output root directory")
    ap.add_argument("--start-date", default="2026-11-01", help="YYYY-MM-DD")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--reps", type=int, default=60)
    ap.add_argument("--tx-per-rep", type=float, default=3.0, help="mean transactions per rep per weekday")
    ap.add_argument("--dirty-rate", type=float, default=0.05, help="fraction of rows corrupted (0 to disable)")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    Faker.seed(args.seed)
    fake = Faker("en_IN")

    root = Path(args.out)
    start = date.fromisoformat(args.start_date)

    territories = build_territories()
    products = build_products()
    reps = build_reps(fake, rng, args.reps, territories, start)
    customers = build_customers(fake, rng)

    totals = {}
    for i in range(args.days):
        d = start + timedelta(days=i)
        manifest = []

        # --- slow-changing master data (daily snapshots) ---
        for rep in reps:                                    # territory transfers / attrition
            if rng.random() < 0.004:
                rep["territory_id"] = rng.choice(territories)["territory_id"]
            if rep["status"] == "ACTIVE" and rng.random() < 0.001:
                rep["status"] = "INACTIVE"
        for p in products:                                  # occasional price revisions
            if rng.random() < 0.01:
                p["list_price"] = round(p["list_price"] * 1.05, 2)

        dirt = dict(rng=rng, rate=args.dirty_rate, day=d, manifest=manifest)

        reps_out = inject_dirt(reps, entity="reps", key="rep_id", nullable=["email", "hire_date", "territory_id"],
                               null_values=["", "NULL"], date_field="hire_date", **dirt)
        write_csv(partition_path(root, "reps", d, "csv"), reps_out, REP_COLS)
        write_csv(partition_path(root, "territories", d, "csv"), territories, TERRITORY_COLS)
        write_csv(partition_path(root, "products", d, "csv"), products, PRODUCT_COLS)
        counts = {"reps": len(reps_out), "territories": len(territories), "products": len(products)}

        # --- targets: monthly, delivered on the 1st (and on the first run day) ---
        if d.day == 1 or i == 0:
            targets = build_targets(rng, reps, products, d)
            targets = inject_dirt(targets, entity="targets", key="target_id",
                                  nullable=["target_units", "target_revenue"], null_values=["", "NULL"],
                                  rep_field="rep_id", **dirt)
            write_csv(partition_path(root, "targets", d, "csv"), targets, TARGET_COLS)
            counts["targets"] = len(targets)

        # --- transactions ---
        txns_clean = build_transactions(rng, d, reps, products, customers, args.tx_per_rep)
        txns = inject_dirt(txns_clean, entity="transactions", key="transaction_id",
                           nullable=["product_id", "quantity", "unit_price", "customer_id", "territory_id"],
                           null_values=["", "NULL", "N/A"], date_field="transaction_date",
                           rep_field="rep_id", numeric_field="quantity", **dirt)
        write_csv(partition_path(root, "transactions", d, "csv"), txns, TXN_COLS)
        counts["transactions"] = len(txns)

        # --- order events (built from CLEAN transactions, then dirtied independently) ---
        events = build_order_events(rng, d, txns_clean)
        events = inject_dirt(events, entity="order_events", key="event_id",
                             nullable=["order_id", "product_id", "quantity", "event_type"],
                             null_values=[None], date_field="event_ts", rep_field="rep_id",
                             numeric_field="quantity", **dirt)
        write_jsonl(partition_path(root, "order_events", d, "jsonl"), events)
        counts["order_events"] = len(events)

        # --- ground truth for validating the DQ layer later ---
        write_jsonl(root / "_ground_truth" / f"dq_manifest_{d:%Y%m%d}.jsonl", manifest)

        for k, v in counts.items():
            totals[k] = totals.get(k, 0) + v
        totals["defects_injected"] = totals.get("defects_injected", 0) + len(manifest)
        print(f"{d}  " + "  ".join(f"{k}={v}" for k, v in counts.items()) + f"  defects={len(manifest)}")

    print("\nTOTALS:", json.dumps(totals, indent=2))
    print(f"Raw zone written to: {root / 'raw'}")


if __name__ == "__main__":
    main()
