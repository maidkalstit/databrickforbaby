resource "aws_iam_role_policy" "github_actions_read_raw_snapshots" {
  name = "read-daily-papers-raw-snapshots"
  role = aws_iam_role.github_actions_raw_writer.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "s3:GetObject"
      Resource = "${aws_s3_bucket.raw.arn}/raw/snapshots/sha256/*/data.json"
    }]
  })
}