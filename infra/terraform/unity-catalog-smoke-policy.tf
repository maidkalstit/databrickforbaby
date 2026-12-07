resource "aws_iam_role_policy" "unity_catalog_smoke_read" {
  name = "read-daily-papers-smoke"
  role = aws_iam_role.unity_catalog_smoke_reader.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = "s3:GetBucketLocation"
        Resource = aws_s3_bucket.raw.arn
      },
      {
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = aws_s3_bucket.raw.arn
        Condition = {
          StringLike = { "s3:prefix" = ["raw/smoke", "raw/smoke/*"] }
        }
      },
      {
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${aws_s3_bucket.raw.arn}/raw/smoke/*"
      },
      {
        Effect   = "Allow"
        Action   = "sts:AssumeRole"
        Resource = aws_iam_role.unity_catalog_smoke_reader.arn
      }
    ]
  })
}