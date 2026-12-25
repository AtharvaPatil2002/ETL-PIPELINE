locals {
  streaming_enabled = var.enable_streaming
}

# ---------------------------------------------------------------------------
# Kinesis Data Stream (partitioned by rep_id)
# ---------------------------------------------------------------------------
resource "aws_kinesis_stream" "orders" {
  count = local.streaming_enabled ? 1 : 0

  name             = "${var.project_prefix}-orders-stream"
  retention_period = 24

  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }

  tags = var.tags
}

# ---------------------------------------------------------------------------
# DynamoDB: Running Payouts + Idempotency Guard
# ---------------------------------------------------------------------------
resource "aws_dynamodb_table" "rep_payouts" {
  count = local.streaming_enabled ? 1 : 0

  name         = "${var.project_prefix}-rep-payouts"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "rep_id"

  attribute {
    name = "rep_id"
    type = "S"
  }

  tags = var.tags
}

resource "aws_dynamodb_table" "processed_orders" {
  count = local.streaming_enabled ? 1 : 0

  name         = "${var.project_prefix}-processed-orders"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "order_id"

  attribute {
    name = "order_id"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  tags = var.tags
}

# ---------------------------------------------------------------------------
# Firehose: Kinesis -> S3 (JSON + GZIP)
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "firehose_assume" {
  statement {
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }
    actions = ["sts:AssumeRole"]
  }
}

resource "aws_iam_role" "firehose_orders" {
  count = local.streaming_enabled ? 1 : 0

  name               = "${var.project_prefix}-orders-firehose-role"
  assume_role_policy = data.aws_iam_policy_document.firehose_assume.json
  tags               = var.tags
}

data "aws_iam_policy_document" "firehose_orders" {
  statement {
    effect = "Allow"
    actions = [
      "s3:AbortMultipartUpload",
      "s3:GetBucketLocation",
      "s3:GetObject",
      "s3:ListBucket",
      "s3:ListBucketMultipartUploads",
      "s3:PutObject"
    ]
    resources = [
      aws_s3_bucket.lake["raw"].arn,
      "${aws_s3_bucket.lake["raw"].arn}/*"
    ]
  }

  statement {
    effect = "Allow"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:GetShardIterator",
      "kinesis:GetRecords",
      "kinesis:ListShards"
    ]
    resources = [aws_kinesis_stream.orders[0].arn]
  }

  statement {
    effect = "Allow"
    actions = [
      "logs:PutLogEvents"
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "firehose_orders" {
  count = local.streaming_enabled ? 1 : 0

  name   = "${var.project_prefix}-orders-firehose-policy"
  role   = aws_iam_role.firehose_orders[0].id
  policy = data.aws_iam_policy_document.firehose_orders.json
}

resource "aws_kinesis_firehose_delivery_stream" "orders_to_s3" {
  count = local.streaming_enabled ? 1 : 0

  name        = "${var.project_prefix}-orders-firehose"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.orders[0].arn
    role_arn           = aws_iam_role.firehose_orders[0].arn
  }

  extended_s3_configuration {
    role_arn            = aws_iam_role.firehose_orders[0].arn
    bucket_arn          = aws_s3_bucket.lake["raw"].arn
    prefix              = "streaming/orders/dt=!{timestamp:yyyy-MM-dd}/"
    error_output_prefix = "streaming/orders_errors/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"
    buffering_size      = 5
    buffering_interval  = 60
    compression_format  = "GZIP"
  }

  tags = var.tags

  depends_on = [aws_iam_role_policy.firehose_orders]
}

# ---------------------------------------------------------------------------
# Lambda Consumer: Kinesis -> DynamoDB Running Payout
# ---------------------------------------------------------------------------
data "archive_file" "payout_consumer_zip" {
  count = local.streaming_enabled ? 1 : 0

  type        = "zip"
  source_file = "${path.module}/../streaming/payout_consumer.py"
  output_path = "${path.module}/.terraform/payout_consumer.zip"
}

data "aws_iam_policy_document" "payout_lambda_assume" {
  statement {
    effect = "Allow"
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
    actions = ["sts:AssumeRole"]
  }
}

resource "aws_iam_role" "payout_consumer" {
  count = local.streaming_enabled ? 1 : 0

  name               = "${var.project_prefix}-payout-consumer-role"
  assume_role_policy = data.aws_iam_policy_document.payout_lambda_assume.json
  tags               = var.tags
}

data "aws_iam_policy_document" "payout_consumer" {
  statement {
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents"
    ]
    resources = ["arn:aws:logs:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:*"]
  }

  statement {
    effect = "Allow"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards",
      "kinesis:SubscribeToShard"
    ]
    resources = [aws_kinesis_stream.orders[0].arn]
  }

  statement {
    effect = "Allow"
    actions = [
      "dynamodb:PutItem",
      "dynamodb:UpdateItem"
    ]
    resources = [
      aws_dynamodb_table.rep_payouts[0].arn,
      aws_dynamodb_table.processed_orders[0].arn
    ]
  }
}

resource "aws_iam_role_policy" "payout_consumer" {
  count = local.streaming_enabled ? 1 : 0

  name   = "${var.project_prefix}-payout-consumer-policy"
  role   = aws_iam_role.payout_consumer[0].id
  policy = data.aws_iam_policy_document.payout_consumer.json
}

resource "aws_lambda_function" "payout_consumer" {
  count = local.streaming_enabled ? 1 : 0

  function_name    = "${var.project_prefix}-payout-consumer"
  role             = aws_iam_role.payout_consumer[0].arn
  handler          = "payout_consumer.handler"
  runtime          = "python3.12"
  filename         = data.archive_file.payout_consumer_zip[0].output_path
  source_code_hash = data.archive_file.payout_consumer_zip[0].output_base64sha256
  timeout          = 30

  environment {
    variables = {
      PAYOUTS_TABLE           = aws_dynamodb_table.rep_payouts[0].name
      PROCESSED_ORDERS_TABLE  = aws_dynamodb_table.processed_orders[0].name
      PROCESSED_TTL_SECONDS   = "604800"
    }
  }

  tags = var.tags

  depends_on = [aws_iam_role_policy.payout_consumer]
}

resource "aws_lambda_event_source_mapping" "orders_to_payout_consumer" {
  count = local.streaming_enabled ? 1 : 0

  event_source_arn                   = aws_kinesis_stream.orders[0].arn
  function_name                      = aws_lambda_function.payout_consumer[0].arn
  starting_position                  = "LATEST"
  batch_size                         = 25
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 3
  parallelization_factor             = 1
  maximum_record_age_in_seconds      = 3600
}
