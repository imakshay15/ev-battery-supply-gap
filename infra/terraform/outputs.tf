output "lake_bucket" {
  description = "Name of the S3 data lake bucket."
  value       = aws_s3_bucket.lake.bucket
}

output "ec2_instance_id" {
  description = "Instance ID of the Docker host."
  value       = aws_instance.pipeline.id
}

output "ssm_connect_command" {
  description = "Open a shell on the server (needs the Session Manager plugin)."
  value       = "aws ssm start-session --target ${aws_instance.pipeline.id} --region ${var.aws_region}"
}

output "lambda_name" {
  value = aws_lambda_function.ingest.function_name
}

output "glue_crawler_name" {
  value = aws_glue_crawler.gold.name
}

output "glue_database" {
  value = aws_glue_catalog_database.gold.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.main.name
}
