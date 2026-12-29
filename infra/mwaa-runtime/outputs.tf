output "mwaa_environment_name" {
  value = aws_mwaa_environment.parcelpulse.name
}

output "airflow_webserver_url" {
  value = aws_mwaa_environment.parcelpulse.webserver_url
}

output "nat_gateway_id" {
  description = "Delete this runtime root after the evidence session to stop NAT charges."
  value       = aws_nat_gateway.mwaa.id
}
