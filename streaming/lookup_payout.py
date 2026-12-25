import argparse
import json
from decimal import Decimal

import boto3


def _default(obj):
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError(type(obj))


def main():
    parser = argparse.ArgumentParser(description="Lookup rep payouts from DynamoDB")
    parser.add_argument("--table", default="pharma-data-44-rep-payouts")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--rep-id", default=None, help="Optional specific REP-XXX id")
    args = parser.parse_args()

    table = boto3.resource("dynamodb", region_name=args.region).Table(args.table)
    if args.rep_id:
        resp = table.get_item(Key={"rep_id": args.rep_id})
        item = resp.get("Item")
        print(json.dumps(item or {"error": "not_found"}, indent=2, default=_default))
    else:
        items = table.scan().get("Items", [])
        items.sort(key=lambda x: x.get("rep_id", ""))
        print(json.dumps(items, indent=2, default=_default))


if __name__ == "__main__":
    main()
