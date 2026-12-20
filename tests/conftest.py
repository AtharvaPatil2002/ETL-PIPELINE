import os
import sys
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

VALIDATOR_DIR = Path(__file__).resolve().parents[1] / "src" / "lambda" / "validator"
if str(VALIDATOR_DIR) not in sys.path:
    sys.path.insert(0, str(VALIDATOR_DIR))


@pytest.fixture
def aws_env():
    os.environ["AWS_ACCESS_KEY_ID"] = "testing"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "testing"
    os.environ["AWS_SECURITY_TOKEN"] = "testing"
    os.environ["AWS_SESSION_TOKEN"] = "testing"
    os.environ["AWS_DEFAULT_REGION"] = "ap-south-1"
    os.environ["MAX_BAD_ROW_PCT"] = "5"


@pytest.fixture
def lake_bucket(aws_env):
    with mock_aws():
        client = boto3.client("s3", region_name="ap-south-1")
        bucket = "test-pharma-lake"
        client.create_bucket(
            Bucket=bucket,
            CreateBucketConfiguration={"LocationConstraint": "ap-south-1"},
        )
        yield client, bucket