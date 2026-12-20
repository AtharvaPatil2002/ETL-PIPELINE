terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  # Uses AWS_REGION or the region set in `aws configure` (e.g., ap-south-1)
}

variable "project_prefix" {
  type        = string
  description = "Globally unique prefix for the three S3 buckets"
}

locals {
  buckets = {
    raw       = "${var.project_prefix}-raw"
    processed = "${var.project_prefix}-processed"
    staging   = "${var.project_prefix}-staging"
  }

  raw_zone_prefixes = toset([
    "raw/",
    "quarantine/",
    "curated/",
    "marts/",
  ])
}

resource "aws_s3_bucket" "lake" {
  for_each = local.buckets
  bucket   = each.value

  tags = {
    Project = "pharma-etl-pipeline"
    Layer   = each.key
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  for_each = aws_s3_bucket.lake
  bucket   = aws_s3_bucket.lake[each.key].id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "lake" {
  for_each = aws_s3_bucket.lake
  bucket   = aws_s3_bucket.lake[each.key].id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  for_each = aws_s3_bucket.lake
  bucket   = aws_s3_bucket.lake[each.key].id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_object" "raw_zone_prefixes" {
  for_each = local.raw_zone_prefixes
  bucket   = aws_s3_bucket.lake["raw"].id
  key      = each.value

  depends_on = [
    aws_s3_bucket_public_access_block.lake,
    aws_s3_bucket_versioning.lake,
    aws_s3_bucket_server_side_encryption_configuration.lake,
  ]
}

output "bucket_names" {
  value = { for k, b in aws_s3_bucket.lake : k => b.bucket }
}

output "raw_zone_prefixes" {
  value = [for k, obj in aws_s3_object.raw_zone_prefixes : obj.key]
}