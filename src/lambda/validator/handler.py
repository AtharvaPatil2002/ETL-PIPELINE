import codecs
import csv
import json
import logging
import os
import time
from datetime import datetime, timezone

import boto3
from schemas import SCHEMAS

s3 = boto3.client("s3")
log = logging.getLogger()
log.setLevel(logging.INFO)
MAX_BAD_ROW_PCT = float(os.environ.get("MAX_BAD_ROW_PCT", "5"))


def row_problems(row, spec):
    p = [f"null:{c}" for c in spec["not_null"] if not (row.get(c) or "").strip()]
    for c in spec["dates"]:
        try:
            datetime.strptime(row[c], "%Y-%m-%d")
        except (ValueError, TypeError):
            p.append(f"bad_date:{c}")
    for c in spec["numerics"]:
        try:
            float(row[c])
        except (ValueError, TypeError):
            p.append(f"bad_number:{c}")
    return p


def validate(spec, body):
    reader = csv.DictReader(codecs.getreader("utf-8")(body))
    if reader.fieldnames is None:
        return ["empty_file"], {}
    missing = set(spec["columns"]) - set(reader.fieldnames)
    if missing:
        return [f"missing_columns:{sorted(missing)}"], {}
    rows = bad = 0
    seen = set()
    examples = []
    for line, row in enumerate(reader, start=2):
        rows += 1
        problems = row_problems(row, spec)
        key = tuple(row[k] for k in spec["key"])
        if key in seen:
            problems.append("duplicate_key")
        seen.add(key)
        if problems:
            bad += 1
            if len(examples) < 20:
                examples.append({"line": line, "problems": problems})
    stats = {"rows": rows, "bad_rows": bad, "examples": examples}
    if rows == 0:
        return ["no_data_rows"], stats
    if bad / rows * 100 > MAX_BAD_ROW_PCT:
        return [f"bad_row_pct_exceeds_{MAX_BAD_ROW_PCT}"], stats
    return [], stats


def _run_dq_check(event):
    database = os.environ.get("DQ_DATABASE", "pharma_data_44_curated")
    table = os.environ.get("DQ_TABLE", "transactions")
    bucket = os.environ["DQ_BUCKET"]
    output_location = f"s3://{bucket}/_athena_results/dq_checks/"
    min_rows = int(os.environ.get("DQ_MIN_ROWS", "1"))
    region = os.environ.get("AWS_REGION", "ap-south-1")

    athena = boto3.client("athena", region_name=region)
    query = f'SELECT COUNT(*) AS row_count FROM "{database}"."{table}"'
    resp = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": output_location},
    )
    qid = resp["QueryExecutionId"]

    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            break
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(f"Athena DQ query {state}: {status.get('StateChangeReason')}")
        time.sleep(1)

    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    row_count = int(rows[1]["Data"][0]["VarCharValue"])
    if row_count < min_rows:
        raise ValueError(
            f"DQ check failed: {database}.{table} has {row_count} rows (< {min_rows})"
        )

    report = {
        "mode": "dq_check",
        "status": "PASSED",
        "database": database,
        "table": table,
        "row_count": row_count,
        "query_execution_id": qid,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }
    log.info(json.dumps(report))
    return report


def handler(event, context):
    if isinstance(event, dict) and event.get("mode") == "dq_check":
        return _run_dq_check(event)

    bucket = event["detail"]["bucket"]["name"]
    key = event["detail"]["object"]["key"]        # EventBridge keys are not URL-encoded
    entity = key.split("/")[1]                    # raw/<entity>/dt=YYYY-MM-DD/file.csv
    errors, stats = [], {}

    head = s3.head_object(Bucket=bucket, Key=key)
    if not key.endswith(".csv"):
        errors.append("not_csv")
    elif head["ContentLength"] == 0:
        errors.append("empty_file")
    elif entity not in SCHEMAS:
        errors.append(f"unknown_entity:{entity}")
    else:
        try:
            body = s3.get_object(Bucket=bucket, Key=key)["Body"]
            errors, stats = validate(SCHEMAS[entity], body)
        except (UnicodeDecodeError, csv.Error) as e:
            errors = [f"unreadable:{type(e).__name__}"]
        # any other exception propagates -> retry / DLQ

    status = "quarantine" if errors else "validated"
    dest = key.replace("raw/", f"{status}/", 1)
    s3.copy_object(CopySource={"Bucket": bucket, "Key": key}, Bucket=bucket, Key=dest)

    report = {
        "source": key,
        "etag": head["ETag"],
        "entity": entity,
        "status": status,
        "errors": errors,
        **stats,
        "validated_at": datetime.now(timezone.utc).isoformat(),
    }
    s3.put_object(
        Bucket=bucket,
        Key=f"_logs/validation/{key}.json",
        Body=json.dumps(report),
        ContentType="application/json",
    )
    if errors:
        s3.put_object(Bucket=bucket, Key=dest + ".reason.json", Body=json.dumps(report))
    log.info(json.dumps(report))
    return report