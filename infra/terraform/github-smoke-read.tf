resource "aws_iam_role_policy" "github_actions_read_smoke_fixture" {
  name = "read-daily-papers-smoke-fixture"
  role = aws_iam_role.github_actions_raw_writer.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "s3:GetObject"
      Resource = "${aws_s3_bucket.raw.arn}/raw/smoke/fb8c5113ab58e9d8e35f2279a1ffbc302bf18549b4c27c2aeeed7e82c7121a1b/papers.jsonl"
    }]
  })
}