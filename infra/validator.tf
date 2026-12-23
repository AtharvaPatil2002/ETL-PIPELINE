# Package validator Lambda source (handler.py, schemas.py)
data "archive_file" "validator" {
  type        = "zip"
  source_dir  = "${path.module}/../src/lambda/validator"
  output_path = "${path.module}/.terraform/validator.zip"
}

# Dead-letter queue for failed EventBridge -> Lambda invocations
resource "aws_sqs_queue" "validator_dlq" {
  name                      = "${var.project_prefix}-validator-dlq"
  message_retention_seconds = 1209600 # 14 days
}

resource "aws_sqs_queue_policy" "validator_dlq" {
  queue_url = aws_sqs_queue.validator_dlq.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "AllowEventBridgeToSendMessage"
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.validator_dlq.arn
      Condition = {
        ArnEquals = {
          "aws:SourceArn" = aws_cloudwatch_event_rule.raw_created.arn
        }
      }
    }]
  })
}

# Least-privilege IAM role for the validator Lambda (raw/* validation + Athena DQ gate)
resource "aws_iam_role" "validator" {
  name = "${var.project_prefix}-validator-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "validator" {
  name = "${var.project_prefix}-validator-policy"
  role = aws_iam_role.validator.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "${aws_cloudwatch_log_group.validator.arn}:*"
      },
      {
        Effect = "Allow"
        Action = ["s3:GetObject"]
        Resource = [
          "${aws_s3_bucket.lake["raw"].arn}/raw/*",
          "${aws_s3_bucket.lake["raw"].arn}/curated/*",
          "${aws_s3_bucket.lake["raw"].arn}/_athena_results/dq_checks/*"
        ]
      },
      {
        Effect = "Allow"
        Action = ["s3:PutObject"]
        Resource = [
          "${aws_s3_bucket.lake["raw"].arn}/validated/*",
          "${aws_s3_bucket.lake["raw"].arn}/quarantine/*",
          "${aws_s3_bucket.lake["raw"].arn}/_logs/validation/*",
          "${aws_s3_bucket.lake["raw"].arn}/_athena_results/dq_checks/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "s3:GetBucketLocation",
          "s3:ListBucket"
        ]
        Resource = aws_s3_bucket.lake["raw"].arn
      },
      {
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults",
          "athena:StopQueryExecution"
        ]
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetTable",
          "glue:GetPartitions"
        ]
        Resource = "*"
      }
    ]
  })
}

resource "aws_cloudwatch_log_group" "validator" {
  name              = "/aws/lambda/${var.project_prefix}-validator"
  retention_in_days = 14
}

resource "aws_lambda_function" "validator" {
  function_name    = "${var.project_prefix}-validator"
  role             = aws_iam_role.validator.arn
  handler          = "handler.handler"
  runtime          = "python3.12"
  filename         = data.archive_file.validator.output_path
  source_code_hash = data.archive_file.validator.output_base64sha256
  timeout          = 60
  memory_size      = 256

  environment {
    variables = {
      MAX_BAD_ROW_PCT = "5"
      DQ_DATABASE     = aws_glue_catalog_database.curated.name
      DQ_TABLE        = "transactions"
      DQ_BUCKET       = aws_s3_bucket.lake["raw"].id
      DQ_MIN_ROWS     = "1"
    }
  }

  depends_on = [aws_cloudwatch_log_group.validator]
}

# S3 -> EventBridge (only one notification resource per bucket)
resource "aws_s3_bucket_notification" "raw" {
  bucket      = aws_s3_bucket.lake["raw"].id
  eventbridge = true
}

resource "aws_cloudwatch_event_rule" "raw_created" {
  name = "${var.project_prefix}-raw-object-created"
  event_pattern = jsonencode({
    source        = ["aws.s3"]
    "detail-type" = ["Object Created"]
    detail = {
      bucket = { name = [aws_s3_bucket.lake["raw"].id] }
      object = { key = [{ prefix = "raw/" }] } # prevents recursive triggers
    }
  })
}

resource "aws_cloudwatch_event_target" "validator" {
  rule = aws_cloudwatch_event_rule.raw_created.name
  arn  = aws_lambda_function.validator.arn
  retry_policy {
    maximum_retry_attempts       = 3
    maximum_event_age_in_seconds = 3600
  }
  dead_letter_config { arn = aws_sqs_queue.validator_dlq.arn }
}

resource "aws_lambda_permission" "events" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.validator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.raw_created.arn
}