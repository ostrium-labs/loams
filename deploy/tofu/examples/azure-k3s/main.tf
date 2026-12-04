# A Loams home on one Azure VM running k3s.
# For your own root, use:
#   source = "git::https://github.com/ostrium-labs/loams.git//deploy/tofu/modules/azure-k3s?ref=v<release>"
#
# After apply, put the Tailscale auth key in the vault yourself (the VM retries).
#   az keyvault secret set --vault-name "$(tofu output -raw key_vault)" \
#     --name "$(tofu output -raw secret_prefix)-tailnet-authkey" --value "$TS_AUTHKEY"
# State and plan encryption is enforced by encryption.tf.

terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.0"
    }
  }
}

variable "subscription_id" {
  type = string
}

variable "name" {
  description = "Names the VM, identities, network and (with a random suffix) the storage account and vault."
  type        = string
  default     = "loams"
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{1,9}$", var.name))
    error_message = "name is 2 to 10 lowercase letters and digits, starting with a letter (storage account names allow no dash)."
  }
}

variable "location" {
  description = "The Azure region."
  type        = string
  default     = "eastus"
}

variable "resource_group_name" {
  description = "An existing resource group. null creates loams-<name>."
  type        = string
  default     = null
}

variable "release" {
  description = "The Loams release to install, which also sets the operator chart tag."
  type        = string
  default     = "0.1.4"
  validation {
    condition     = can(regex("^[0-9]+\\.[0-9]+\\.[0-9]+([-.][0-9A-Za-z.]+)?$", var.release))
    error_message = "release is a version such as 0.1.4, never latest."
  }
}

variable "size" {
  description = "small (Standard_D2s_v5, 2 vCPU and 8 GiB) or medium (Standard_D4s_v5, 4 vCPU and 16 GiB)."
  type        = string
  default     = "small"
  validation {
    condition     = contains(["small", "medium"], var.size)
    error_message = "size is small or medium."
  }
}

variable "vm_size" {
  description = "Overrides size's VM size (x86-64 with Premium SSD and Trusted Launch support)."
  type        = string
  default     = null
}

variable "admin_ssh_public_key" {
  description = "An SSH public key for the VM's admin user (Azure requires one). Nothing can reach SSH: the NSG allows no inbound; use `az vm run-command` or Bastion for a shell."
  type        = string
}

variable "key_vault_name" {
  description = "An existing Key Vault (Azure RBAC mode) that holds the secrets; the deployer needs Key Vault Administrator on it. null creates one (and the bucket's key in it)."
  type        = string
  default     = null
}

variable "purge_protection" {
  description = "Purge protection on the vault the module creates. The storage account's customer-managed key requires it; destroying the vault then only soft-deletes it."
  type        = bool
  default     = true
}

variable "address_space" {
  description = "The new virtual network's range."
  type        = string
  default     = "10.20.0.0/24"
}

variable "tags" {
  description = "Extra tags."
  type        = map(string)
  default     = {}
}

variable "tailnet_domain" {
  description = "The tailnet's DNS name, for example tail1234.ts.net. The API is https://<hostname>.<tailnet_domain>:6443."
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{0,251}$", var.tailnet_domain))
    error_message = "tailnet_domain is a lowercase DNS name (letters, digits, . and -)."
  }
}

variable "home_spec" {
  description = "The home LoamsCluster's spec (the chart's home.spec). The Secrets it names (access identity and OpenFGA databases) are derived from it."
  type        = any
}

variable "operator_values" {
  description = "Other values for the operator chart; home.create and home.spec are set by the module."
  type        = any
  default     = {}
}

variable "access_db" {
  description = "local (a Postgres StatefulSet in the home) or external (access_db_dsn)."
  type        = string
  default     = "local"
  validation {
    condition     = contains(["local", "external"], var.access_db)
    error_message = "access_db is local or external."
  }
}

variable "access_db_dsn" {
  description = "The managed Postgres DSN when access_db is external."
  type        = string
  default     = null
  sensitive   = true
  validation {
    condition     = var.access_db_dsn == null || can(regex("^postgres(ql)?://", var.access_db_dsn))
    error_message = "access_db_dsn is a postgres:// or postgresql:// URL."
  }
}

variable "chart_digest" {
  description = "Pins the operator chart by its manifest digest (sha256:<64 hex>). Empty means not pinned; the bootstrap records the digest it saw."
  type        = string
  default     = ""
  validation {
    condition     = can(regex("^(sha256:[0-9a-f]{64})?$", var.chart_digest))
    error_message = "chart_digest is sha256:<64 hex digits>, or empty."
  }
}

provider "azurerm" {
  subscription_id = var.subscription_id
  features {}
}

module "target" {
  source = "../../modules/azure-k3s"

  name                 = var.name
  location             = var.location
  resource_group_name  = var.resource_group_name
  release              = var.release
  size                 = var.size
  vm_size              = var.vm_size
  admin_ssh_public_key = var.admin_ssh_public_key
  key_vault_name       = var.key_vault_name
  purge_protection     = var.purge_protection
  address_space        = var.address_space
  tags                 = var.tags
  tailnet_domain       = var.tailnet_domain
  home_spec            = var.home_spec
  operator_values      = var.operator_values
  access_db            = var.access_db
  access_db_dsn        = var.access_db_dsn
  chart_digest         = var.chart_digest
}

output "kubeconfig" {
  value     = module.target.kubeconfig
  sensitive = true
}

output "api_url" {
  value = module.target.api_url
}

output "cost_items" {
  value = module.target.cost_items
}

output "bucket_url" {
  value = module.target.bucket_url
}

output "cloud" {
  value = module.target.cloud
}

output "region" {
  value = module.target.region
}

output "workload_identity" {
  value = module.target.workload_identity
}

output "vm_id" {
  value = module.target.vm_id
}

output "storage_account" {
  value = module.target.storage_account
}

output "key_vault" {
  value = module.target.key_vault
}

output "secret_prefix" {
  value = module.target.secret_prefix
}
