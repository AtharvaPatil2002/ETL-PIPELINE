import csv
import importlib
import io
import json

import handler as validator_mod
from schemas import SCHEMAS

TXN_COLS = SCHEMAS["transactions"]["columns"]


def make_csv_bytes(rows: list[dict], cols: list[str] = TXN_COLS, encoding: str = "utf-8") -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=cols)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode(encoding)


def make_clean_row(idx: int, txn_date: str = "2026-11-01", txn_id: str | None = None) -> dict:
    tid = txn_id or f"TXN20261101{idx:08x}"
    return {
        "transaction_id": tid,
        "transaction_date": txn_date,
        "rep_id": "REP0001",
        "territory_id": "T001",
        "product_id": "P0001",
        "customer_id": "CUST00001",
        "customer_type": "Hospital",
        "quantity": "10",
        "unit_price": "100.0",
        "discount_pct": "0",
        "net_amount": "1000.0",
        "currency": "INR",
        "created_at": "2026-11-01T06:00:00Z",
    }


def make_s3_event(bucket: str, key: str) -> dict:
    return {
        "source": "aws.s3",
        "detail-type": "Object Created",
        "detail": {
            "bucket": {"name": bucket},
            "object": {"key": key},
        },
    }


def reload_handler(max_bad_pct: str = "5"):
    import os

    os.environ["MAX_BAD_ROW_PCT"] = max_bad_pct
    return importlib.reload(validator_mod)


def test_clean_transactions_csv_validated(lake_bucket):
    s3, bucket = lake_bucket
    mod = reload_handler("5")
    key = "raw/transactions/dt=2026-11-01/transactions_20261101.csv"
    payload = make_csv_bytes([make_clean_row(i) for i in range(10)])
    s3.put_object(Bucket=bucket, Key=key, Body=payload)

    report = mod.handler(make_s3_event(bucket, key), None)

    assert report["status"] == "validated"
    assert report["errors"] == []
    assert report["rows"] == 10
    assert report["bad_rows"] == 0

    validated_obj = s3.get_object(Bucket=bucket, Key="validated/transactions/dt=2026-11-01/transactions_20261101.csv")
    assert validated_obj["Body"].read() == payload

    log_obj = s3.get_object(Bucket=bucket, Key=f"_logs/validation/{key}.json")
    assert json.loads(log_obj["Body"].read())["status"] == "validated"


def test_missing_column_quarantined(lake_bucket):
    s3, bucket = lake_bucket
    mod = reload_handler("5")
    cols_without_amount = [c for c in TXN_COLS if c != "net_amount"]
    rows = [{k: v for k, v in make_clean_row(1).items() if k != "net_amount"}]
    payload = make_csv_bytes(rows, cols=cols_without_amount)

    key = "raw/transactions/dt=2026-11-01/missing_amount.csv"
    s3.put_object(Bucket=bucket, Key=key, Body=payload)

    report = mod.handler(make_s3_event(bucket, key), None)

    assert report["status"] == "quarantine"
    assert any(err.startswith("missing_columns:") for err in report["errors"])
    assert "net_amount" in report["errors"][0]

    q_key = "quarantine/transactions/dt=2026-11-01/missing_amount.csv"
    assert s3.get_object(Bucket=bucket, Key=q_key)["Body"].read() == payload
    reason = json.loads(s3.get_object(Bucket=bucket, Key=f"{q_key}.reason.json")["Body"].read())
    assert reason["status"] == "quarantine"


def test_zero_byte_file_quarantined(lake_bucket):
    s3, bucket = lake_bucket
    mod = reload_handler("5")
    key = "raw/transactions/dt=2026-11-01/empty.csv"
    s3.put_object(Bucket=bucket, Key=key, Body=b"")

    report = mod.handler(make_s3_event(bucket, key), None)

    assert report["status"] == "quarantine"
    assert "empty_file" in report["errors"]


def test_txt_extension_quarantined(lake_bucket):
    s3, bucket = lake_bucket
    mod = reload_handler("5")
    key = "raw/transactions/dt=2026-11-01/notes.txt"
    s3.put_object(Bucket=bucket, Key=key, Body=b"hello world")

    report = mod.handler(make_s3_event(bucket, key), None)

    assert report["status"] == "quarantine"
    assert "not_csv" in report["errors"]


def test_two_pct_bad_dates_validated_and_counted(lake_bucket):
    s3, bucket = lake_bucket
    mod = reload_handler("5")
    rows = []
    for i in range(50):
        r = make_clean_row(i)
        if i == 0:  # 1 of 50 = 2.0% <= 5%
            r["transaction_date"] = "2026-02-30"
        rows.append(r)

    key = "raw/transactions/dt=2026-11-01/two_pct_bad_dates.csv"
    s3.put_object(Bucket=bucket, Key=key, Body=make_csv_bytes(rows))

    report = mod.handler(make_s3_event(bucket, key), None)

    assert report["status"] == "validated"
    assert report["rows"] == 50
    assert report["bad_rows"] == 1
    assert any("bad_date:transaction_date" in ex["problems"] for ex in report["examples"])


def test_twenty_pct_null_keys_quarantined_threshold_exceeded(lake_bucket):
    s3, bucket = lake_bucket
    mod = reload_handler("5")
    rows = []
    for i in range(10):
        r = make_clean_row(i)
        if i < 2:  # 2 of 10 = 20% > 5%
            r["transaction_id"] = ""
        rows.append(r)

    key = "raw/transactions/dt=2026-11-01/twenty_pct_null_keys.csv"
    s3.put_object(Bucket=bucket, Key=key, Body=make_csv_bytes(rows))

    report = mod.handler(make_s3_event(bucket, key), None)

    assert report["status"] == "quarantine"
    assert report["rows"] == 10
    assert report["bad_rows"] == 2
    assert any(err.startswith("bad_row_pct_exceeds_") for err in report["errors"])


def test_duplicate_txn_ids_counted_as_bad_rows():
    mod = reload_handler("50")  # high threshold so file passes if below limit, checking bad_rows count
    r1 = make_clean_row(1, txn_id="TXN_DUP_001")
    r2 = make_clean_row(2, txn_id="TXN_DUP_001")
    r3 = make_clean_row(3, txn_id="TXN_UNIQ_003")

    stream = io.BytesIO(make_csv_bytes([r1, r2, r3]))
    errors, stats = mod.validate(SCHEMAS["transactions"], stream)

    assert errors == []
    assert stats["rows"] == 3
    assert stats["bad_rows"] == 1
    assert any("duplicate_key" in ex["problems"] for ex in stats["examples"])


def test_latin1_encoded_file_quarantined(lake_bucket):
    s3, bucket = lake_bucket
    mod = reload_handler("5")
    rows = [make_clean_row(1)]
    rows[0]["rep_name"] = "José García"  # requires Latin-1 / ISO-8859-1 if encoded as latin-1
    # Note: rep_name isn't in TXN_COLS, so put non-UTF-8 bytes directly in a CSV body
    latin1_bytes = (
        ",".join(TXN_COLS) + "\n"
        + "TXN001,2026-11-01,REP0001,T001,P0001,CUST00001,Hospital,10,100.0,0,1000.0,INR,2026-11-01T06:00:00Z\n"
        + "TXN002,2026-11-01,REP0001,T001,P0001,CUST00001,Hospital,10,100.0,0,1000.0,INR,\xe9\n"
    ).encode("latin-1")

    key = "raw/transactions/dt=2026-11-01/latin1.csv"
    s3.put_object(Bucket=bucket, Key=key, Body=latin1_bytes)

    report = mod.handler(make_s3_event(bucket, key), None)

    assert report["status"] == "quarantine"
    assert any(err.startswith("unreadable:") for err in report["errors"])