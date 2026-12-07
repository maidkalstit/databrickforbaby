resource "aws_iam_role_policy" "github_actions_ready_manifests" {
  name = "read-write-daily-papers-ready-manifests"
  role = aws_iam_role.github_actions_raw_writer.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["s3:PutObject", "s3:GetObject"]
      Resource = [
        "${aws_s3_bucket.raw.arn}/ready/*/06-00/manifest.json",
        "${aws_s3_bucket.raw.arn}/ready/*/12-00/manifest.json",
        "${aws_s3_bucket.raw.arn}/ready/*/21-00/manifest.json",
      ]
    }]
  })
}