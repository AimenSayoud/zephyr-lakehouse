output "adls_account_name" {
  description = "Provisioned Azure ADLS Gen2 storage account name."
  value       = azurerm_storage_account.adls.name
}

output "medallion_filesystems" {
  description = "Created ADLS Gen2 medallion filesystems."
  value       = [for fs in azurerm_storage_data_lake_gen2_filesystem.medallion : fs.name]
}

output "runner_identity_client_id" {
  description = "Least-privilege Managed Identity client ID for Airflow/Spark jobs."
  value       = azurerm_user_assigned_identity.pipeline_runner.client_id
}
