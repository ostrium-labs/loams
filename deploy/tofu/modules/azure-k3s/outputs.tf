output "vm_id" {
  description = "The virtual machine."
  value       = azurerm_linux_virtual_machine.this.id
}

output "bucket_url" {
  description = "The engine's LOAMS_BUCKET."
  value       = "az://${local.container}/loams"
}

output "storage_account" {
  description = "The storage account (AZURE_STORAGE_ACCOUNT_NAME)."
  value       = azurerm_storage_account.this.name
}

output "key_vault" {
  description = "The Key Vault holding the secrets. Create <secret_prefix>-tailnet-authkey in it after apply."
  value       = local.vault_name
}

output "secret_prefix" {
  description = "The Key Vault secret name prefix the install reads."
  value       = local.prefix
}

output "kubeconfig" {
  description = "An admin kubeconfig for the k3s API on the tailnet (valid one year)."
  value       = module.home.kubeconfig
  sensitive   = true
}

output "api_url" {
  description = "The k3s API on the tailnet."
  value       = module.home.api_url
}

output "cost_items" {
  description = "Estimated monthly cost lines using the SKUs and units in deploy/tofu/prices.toml."
  value       = local.cost_items
}

output "cloud" {
  value = "azure"
}

output "region" {
  value = var.location
}

output "workload_identity" {
  description = "The VM's user-assigned managed identity client ID."
  value       = azurerm_user_assigned_identity.vm.client_id
}
