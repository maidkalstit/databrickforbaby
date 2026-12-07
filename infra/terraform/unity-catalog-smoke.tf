
variable "unity_catalog_smoke_external_id" {
  description = "External ID from the Databricks smoke storage credential."
  type        = string
  sensitive   = true
}

locals {
  unity_catalog_smoke_reader_name = "daily-papers-dev-uc-smoke-reader"
}

resource "aws_iam_role" "unity_catalog_smoke_reader" {
  name = local.unity_catalog_smoke_reader_name

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = "sts:AssumeRole"
      Principal = {
        AWS = [
          "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL",
          "arn:aws:iam::${var.aws_account_id}:role/${local.unity_catalog_smoke_reader_name}"
        ]
      }
      Condition = {
        StringEquals = { "sts:ExternalId" = var.unity_catalog_smoke_external_id }
      }
    }]
  })
}

output "unity_catalog_smoke_reader_arn" {
  value = aws_iam_role.unity_catalog_smoke_reader.arn
}