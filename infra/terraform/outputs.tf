output "region" {
  description = "Region of every resource."
  value       = var.aws_region
}

output "lake_bucket" {
  description = "Name of the S3 data lake bucket."
  value       = aws_s3_bucket.lake.bucket
}

output "ec2_instance_id" {
  description = "Instance ID of the Docker host."
  value       = aws_instance.pipeline.id
}

output "ssm_shell_command" {
  description = "Open a shell on the host (needs the Session Manager plugin). No SSH key, no open port."
  value       = "aws ssm start-session --region ${var.aws_region} --target ${aws_instance.pipeline.id}"
}

output "dashboard_tunnel_command" {
  description = "Forward the dashboard to http://localhost:8501 on your laptop."
  value       = "aws ssm start-session --region ${var.aws_region} --target ${aws_instance.pipeline.id} --document-name AWS-StartPortForwardingSession --parameters portNumber=${var.dashboard_port},localPortNumber=8501"
}

output "mcp_tunnel_command" {
  description = "Forward the MCP HTTP endpoint to http://localhost:8765/mcp (bearer token required)."
  value       = "aws ssm start-session --region ${var.aws_region} --target ${aws_instance.pipeline.id} --document-name AWS-StartPortForwardingSession --parameters portNumber=${var.mcp_port},localPortNumber=8765"
}

output "lambda_name" {
  description = "Ingest Lambda function name."
  value       = aws_lambda_function.ingest.function_name
}

output "run_pipeline_document" {
  description = "SSM document that runs the pipeline on the host."
  value       = aws_ssm_document.run_pipeline.name
}

output "deploy_document" {
  description = "SSM document that installs a released bundle on the host."
  value       = aws_ssm_document.deploy.name
}

output "glue_crawler_name" {
  description = "Crawler that catalogs gold/."
  value       = aws_glue_crawler.gold.name
}

output "glue_database" {
  description = "Glue database holding the Gold tables."
  value       = aws_glue_catalog_database.gold.name
}

output "athena_workgroup" {
  description = "Athena workgroup with encrypted results and a scan limit."
  value       = aws_athena_workgroup.main.name
}

output "alerts_topic_arn" {
  description = "SNS topic for alarms (confirm the subscription e-mail)."
  value       = aws_sns_topic.alerts.arn
}

output "ssm_log_group" {
  description = "CloudWatch log group with SSM command output (pipeline and deploy runs)."
  value       = aws_cloudwatch_log_group.ssm.name
}
