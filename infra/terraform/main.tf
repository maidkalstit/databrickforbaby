terraform {
  required_version = "~> 1.17.2"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.74.0"
    }
  }
}

variable "aws_account_id" {
  description = "AWS account ID for the Daily Papers dev project."
  type        = string
}

provider "aws" {
  region              = "ap-southeast-2"
  allowed_account_ids = [var.aws_account_id]
}

resource "aws_s3_bucket" "raw" {
  bucket_prefix = "daily-papers-dev-raw-"

  tags = {
    Project     = "Daily Papers"
    Environment = "dev"
  }
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket = aws_s3_bucket.raw.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

output "raw_bucket_name" {
  description = "Name of the S3 bucket that stores source files."
  value       = aws_s3_bucket.raw.id
}
