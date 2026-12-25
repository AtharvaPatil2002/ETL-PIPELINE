import base64
import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

dynamodb = boto3.resource("dynamodb")

PAYOUTS_TABLE_NAME = os.environ["PAYOUTS_TABLE"]
PROCESSED_TABLE_NAME = os.environ["PROCESSED_ORDERS_TABLE"]
PROCESSED_TTL_SECONDS = int(os.environ.get("PROCESSED_TTL_SECONDS", "604800"))

payouts_table = dynamodb.Table(PAYOUTS_TABLE_NAME)
processed_table = dynamodb.Table(PROCESSED_TABLE_NAME)


def _claim_order(order_id: str, rep_id: str) -> bool:
    expires_at = int(time.time()) + PROCESSED_TTL_SECONDS
    try:
        processed_table.put_item(
            Item={
                "order_id": order_id,
                "rep_id": rep_id,
                "processed_at": datetime.now(timezone.utc).isoformat(),
                "expires_at": expires_at,
            },
            ConditionExpression="attribute_not_exists(order_id)",
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def handler(event, context):
    records = event.get("Records", [])
    processed_count = 0
    duplicate_count = 0

    for record in records:
        raw_payload = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
        payload = json.loads(raw_payload)

        order_id = str(payload["order_id"])
        rep_id = str(payload["rep_id"])
        amount = Decimal(str(payload["amount"]))
        commission_rate = Decimal(str(payload["commission_rate"]))
        event_time = str(payload.get("event_time") or datetime.now(timezone.utc).isoformat())

        if not _claim_order(order_id, rep_id):
            duplicate_count += 1
            continue

        payout_delta = (amount * commission_rate).quantize(Decimal("0.01"))
        now_iso = datetime.now(timezone.utc).isoformat()

        payouts_table.update_item(
            Key={"rep_id": rep_id},
            UpdateExpression=(
                "ADD running_payout :payout, order_count :one "
                "SET last_order_id = :oid, last_event_time = :etime, updated_at = :now"
            ),
            ExpressionAttributeValues={
                ":payout": payout_delta,
                ":one": 1,
                ":oid": order_id,
                ":etime": event_time,
                ":now": now_iso,
            },
        )
        processed_count += 1

    return {
        "batch_records": len(records),
        "processed": processed_count,
        "duplicates_skipped": duplicate_count,
    }
