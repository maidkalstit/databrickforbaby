resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

resource "aws_iam_role" "github_actions_raw_writer" {
  name = "daily-papers-dev-github-raw-writer"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = "sts:AssumeRoleWithWebIdentity"
      Principal = {
        Federated = aws_iam_openid_connect_provider.github.arn
      }
      Condition = {
        StringEquals = {
          "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
          "token.actions.githubusercontent.com:sub" = "repo:maidkalstit@131141337/databrickforbaby@1472560563:ref:refs/heads/main"
        }
      }
    }]
  })
}

resource "aws_iam_role_policy" "github_actions_write_raw" {
  name = "write-daily-papers-raw-objects"
  role = aws_iam_role.github_actions_raw_writer.name

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "s3:PutObject"
      Resource = "${aws_s3_bucket.raw.arn}/raw/*"
    }]
  })
}

output "github_actions_role_arn" {
  description = "IAM role that GitHub Actions assumes to upload raw files."
  value       = aws_iam_role.github_actions_raw_writer.arn
}
