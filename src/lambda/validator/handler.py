import codecs, csv, json, logging, os
from datetime import datetime, timezone
import boto3
from schemas import SCHEMAS

s3 = boto3.client("s3")
log = logging.getLogger(); log.setLevel(logging.INFO)
MAX_BAD_ROW_PCT = float(os.environ.get("MAX_BAD_ROW_PCT", "5"))


def row_problems(row, spec):
    p = [f"null:{c}" for c in spec["not_null"] if not (row.get(c) or "").strip()]
    for c in spec["dates"]:
        try: datetime.strptime(row[c], "%Y-%m-%d")
        except (ValueError, TypeError): p.append(f"bad_date:{c}")
    for c in spec["numerics"]:
        try: float(row[c])
        except (ValueError, TypeError): p.append(f"bad_number:{c}")
    return p


def validate(spec, body):
    reader = csv.DictReader(codecs.getreader("utf-8")(body))
    if reader.fieldnames is None:
        return ["empty_file"], {}
    missing = set(spec["columns"]) - set(reader.fieldnames)
    if missing:
        return [f"missing_columns:{sorted(missing)}"], {}
    rows = bad = 0; seen = set(); examples = []
    for line, row in enumerate(reader, start=2):
        rows += 1
        problems = row_problems(row, spec)
        key = tuple(row[k] for k in spec["key"])
        if key in seen: problems.append("duplicate_key")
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


def handler(event, context):
    bucket = event["detail"]["bucket"]["name"]
    key = event["detail"]["object"]["key"]        # EventBridge keys are not URL-encoded
    entity = key.split("/")[1]                    # raw/<entity>/dt=YYYY-MM-DD/file.csv
    errors, stats = [], {}

    head = s3.head_object(Bucket=bucket, Key=key)
    if not key.endswith(".csv"):             errors.append("not_csv")
    elif head["ContentLength"] == 0:         errors.append("empty_file")
    elif entity not in SCHEMAS:              errors.append(f"unknown_entity:{entity}")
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

    report = {"source": key, "etag": head["ETag"], "entity": entity, "status": status,
              "errors": errors, **stats,
              "validated_at": datetime.now(timezone.utc).isoformat()}
    s3.put_object(Bucket=bucket, Key=f"_logs/validation/{key}.json",
                  Body=json.dumps(report), ContentType="application/json")
    if errors:
        s3.put_object(Bucket=bucket, Key=dest + ".reason.json", Body=json.dumps(report))
    log.info(json.dumps(report))
    return report