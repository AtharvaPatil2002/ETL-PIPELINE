resource "aws_glue_catalog_database" "curated" {
  name = "pharma_data_44_curated"
}

resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.lake["raw"].id
  key    = "_scripts/transform_curated.py"
  source = "${path.module}/../src/glue/transform_curated.py"
  etag   = filemd5("${path.module}/../src/glue/transform_curated.py")
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "pharma-data-44-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

data "aws_iam_policy_document" "glue_policy" {
  statement {
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:ListBucket",
    ]
    resources = [
      aws_s3_bucket.lake["raw"].arn,
      "${aws_s3_bucket.lake["raw"].arn}/*",
    ]
  }

  statement {
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
      "glue:BatchCreatePartition",
      "glue:BatchGetPartition",
      "glue:UpdatePartition",
      "glue:DeletePartition",
    ]
    resources = ["*"]
  }

  statement {
    effect = "Allow"
    actions = [
      "glue:PublishDataQuality",
      "glue:GetDataQualityResult",
    ]
    resources = ["*"]
  }

  statement {
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["arn:aws:logs:*:*:*"]
  }

  statement {
    effect = "Allow"
    actions = [
      "cloudwatch:PutMetricData",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "glue" {
  name   = "pharma-data-44-glue-policy"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_policy.json
}

resource "aws_glue_job" "curated_transform" {
  name         = "pharma-data-44-curated-transform"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "4.0"

  worker_type       = "G.1X"
  number_of_workers = 2
  timeout           = 10
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.lake["raw"].id}/${aws_s3_object.glue_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--BUCKET_NAME"                  = aws_s3_bucket.lake["raw"].id
    "--DATABASE_NAME"                = aws_glue_catalog_database.curated.name
    "--INPUT_PREFIX"                 = "validated"
    "--OUTPUT_PREFIX"                = "curated"
    "--TempDir"                      = "s3://${aws_s3_bucket.lake["raw"].id}/_glue_temp/"
    "--enable-metrics"               = "true"
    "--enable-observability-metrics" = "true"
  }

  depends_on = [aws_s3_object.glue_script]
}

resource "aws_glue_crawler" "curated" {
  name          = "pharma-data-44-curated-crawler"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.curated.name

  s3_target {
    path = "s3://${aws_s3_bucket.lake["raw"].id}/curated/"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DEPRECATE_IN_DATABASE"
  }
}