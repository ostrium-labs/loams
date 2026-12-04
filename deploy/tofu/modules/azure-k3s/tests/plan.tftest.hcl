# Offline tests (mock providers): `tofu test` in this directory.
# The azure-k3s module is azure-vm's network, storage account, key and identities around the k3s home.

mock_provider "azurerm" {
  mock_data "azurerm_client_config" {
    defaults = {
      tenant_id = "00000000-0000-0000-0000-000000000001"
      object_id = "00000000-0000-0000-0000-000000000002"
    }
  }
  mock_data "azurerm_key_vault" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/my-rg/providers/Microsoft.KeyVault/vaults/my-existing-vault" }
  }
  mock_resource "azurerm_key_vault" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.KeyVault/vaults/loams-tt-ab12c" }
  }
  mock_resource "azurerm_user_assigned_identity" {
    defaults = {
      id           = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.ManagedIdentity/userAssignedIdentities/loams-tt"
      client_id    = "11111111-2222-3333-4444-555555555555"
      principal_id = "66666666-7777-8888-9999-000000000000"
    }
  }
  mock_resource "azurerm_subnet" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.Network/virtualNetworks/loams-tt/subnets/loams" }
  }
  mock_resource "azurerm_network_security_group" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.Network/networkSecurityGroups/loams-tt" }
  }
  mock_resource "azurerm_public_ip" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.Network/publicIPAddresses/loams-tt" }
  }
  mock_resource "azurerm_network_interface" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.Network/networkInterfaces/loams-tt" }
  }
  mock_resource "azurerm_storage_account" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.Storage/storageAccounts/loamsttab12c" }
  }
  mock_resource "azurerm_storage_container" {
    defaults = { id = "/subscriptions/00000000-0000-0000-0000-000000000003/resourceGroups/loams-tt/providers/Microsoft.Storage/storageAccounts/loamsttab12c/blobServices/default/containers/loams" }
  }
  mock_resource "azurerm_key_vault_key" {
    defaults = { versionless_id = "https://v.vault.azure.net/keys/k" }
  }
}
mock_provider "random" {
  mock_resource "random_string" {
    defaults = { result = "ab12c" }
  }
}

mock_provider "tls" {
  mock_resource "tls_private_key" {
    defaults = {
      private_key_pem    = "-----BEGIN EC PRIVATE KEY-----\nTESTKEY\n-----END EC PRIVATE KEY-----\n"
      public_key_pem     = "-----BEGIN PUBLIC KEY-----\nTESTPUB\n-----END PUBLIC KEY-----\n"
      public_key_openssh = "ssh-rsa AAAAB3NzaC1yc2EAAAADAQABAAABAQGENERATED generated\n"
    }
  }
  mock_resource "tls_self_signed_cert" {
    defaults = {
      cert_pem = "-----BEGIN CERTIFICATE-----\nTESTCA\n-----END CERTIFICATE-----\n"
    }
  }
  mock_resource "tls_cert_request" {
    defaults = {
      cert_request_pem = "-----BEGIN CERTIFICATE REQUEST-----\nTESTCSR\n-----END CERTIFICATE REQUEST-----\n"
    }
  }
  mock_resource "tls_locally_signed_cert" {
    defaults = {
      cert_pem = "-----BEGIN CERTIFICATE-----\nTESTCLIENT\n-----END CERTIFICATE-----\n"
    }
  }
}


variables {
  name                 = "tt"
  release              = "0.1.4"
  tailnet_domain       = "tail1234.ts.net"
  home_spec            = {}
  admin_ssh_public_key = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIH9OjnkE0o4EtaT13C4gFzGzsh7c8CnPzRLxozHphCnr test"
}

run "defaults_never_public" {
  command = plan

  assert {
    condition     = length(azurerm_network_security_group.this.security_rule) == 0
    error_message = "the NSG has no rule of its own; Azure's defaults deny inbound from the internet"
  }
  assert {
    condition     = azurerm_linux_virtual_machine.this.disable_password_authentication
    error_message = "no password login"
  }
  assert {
    condition     = azurerm_linux_virtual_machine.this.size == "Standard_D2s_v5"
    error_message = "small is Standard_D2s_v5"
  }
  assert {
    condition     = azurerm_linux_virtual_machine.this.secure_boot_enabled && azurerm_linux_virtual_machine.this.vtpm_enabled
    error_message = "trusted launch"
  }
}

run "storage_has_no_shared_key_and_is_private" {
  command = plan

  assert {
    condition     = azurerm_storage_account.this.shared_access_key_enabled == false
    error_message = "account keys are off: access is by managed identity only"
  }
  assert {
    condition     = azurerm_storage_account.this.allow_nested_items_to_be_public == false && azurerm_storage_account.this.min_tls_version == "TLS1_2"
    error_message = "no public blobs, TLS 1.2"
  }
  assert {
    condition     = azurerm_storage_account.this.blob_properties[0].versioning_enabled && azurerm_storage_account.this.blob_properties[0].delete_retention_policy[0].days == 30
    error_message = "versioning and soft delete"
  }
  assert {
    condition     = azurerm_role_assignment.vm_blobs.role_definition_name == "Storage Blob Data Contributor" && azurerm_role_assignment.vm_secrets.role_definition_name == "Key Vault Secrets User" && azurerm_role_assignment.storage_key.role_definition_name == "Key Vault Crypto Service Encryption User"
    error_message = "the three roles of roles.md"
  }
}

run "existing_vault_creates_none" {
  command = plan

  variables {
    key_vault_name      = "my-existing-vault"
    resource_group_name = "my-rg"
  }

  assert {
    condition     = length(azurerm_key_vault.this) == 0 && length(azurerm_resource_group.this) == 0
    error_message = "an existing vault and resource group are used, not created"
  }
}

run "rejects_a_latest_release" {
  command = plan

  variables {
    release = "latest"
  }

  expect_failures = [var.release]
}

run "custom_data_is_k3s_not_compose" {
  command = plan

  assert {
    condition     = strcontains(module.home.user_data, "/usr/local/bin/loams-k3s-bootstrap") && !strcontains(module.home.user_data, "docker-ce")
    error_message = "cloud-init installs k3s without Docker"
  }
  assert {
    condition     = azurerm_linux_virtual_machine.this.custom_data == base64gzip(module.home.user_data)
    error_message = "the VM receives compressed k3s cloud-init"
  }
  assert {
    condition     = !can(regex("AZURE_STORAGE_ACCOUNT_KEY|AZURE_STORAGE_SAS|CLIENT_SECRET", module.home.user_data))
    error_message = "cloud-init supplies a managed identity without storage keys or client secrets"
  }
  assert {
    condition     = output.api_url == "https://loams-tt.tail1234.ts.net:6443" && output.workload_identity == azurerm_user_assigned_identity.vm.client_id
    error_message = "the API uses the tailnet and the workload identity is the managed identity's client ID"
  }
}

run "secrets_created" {
  command = plan

  assert {
    condition     = azurerm_key_vault_secret.k3s_ca.name == "loams-tt-k3s-ca" && azurerm_key_vault_secret.access_db.name == "loams-tt-access-db"
    error_message = "the CA and database secret names match the bootstrap"
  }
  assert {
    condition     = azurerm_key_vault_secret.k3s_ca.value == module.home.ca_bundle_json && azurerm_key_vault_secret.access_db.value == module.home.access_db_json
    error_message = "the Key Vault contains the CA and database payloads produced by k3s-home"
  }
}

run "cost_items_small" {
  command = plan

  assert {
    condition = toset([for item in output.cost_items : "${item.sku}|${item.quantity}|${item.unit}"]) == toset([
      "azure/vm/Standard_D2s_v5|730|hour",
      "azure/disk/premium-ssd-p6|1|month",
      "azure/network/public-ipv4|730|hour",
      "azure/keyvault/key|1|month",
    ])
    error_message = "cost items use the price-table units for the VM, disk, IP and Key Vault key"
  }
  assert {
    condition     = azurerm_linux_virtual_machine.this.os_disk[0].storage_account_type == "Premium_LRS" && azurerm_linux_virtual_machine.this.os_disk[0].disk_size_gb == 60
    error_message = "the 60 GiB OS disk uses the Premium SSD P6 price tier"
  }
}

run "every_resource_tagged" {
  command = plan

  variables {
    tags = { loams-deploy = "incorrect" }
  }

  assert {
    condition = alltrue([for tags in [
      azurerm_resource_group.this[0].tags,
      azurerm_user_assigned_identity.vm.tags,
      azurerm_user_assigned_identity.storage.tags,
      azurerm_key_vault.this[0].tags,
      azurerm_key_vault_key.storage.tags,
      azurerm_key_vault_secret.setup_token[0].tags,
      azurerm_key_vault_secret.k3s_ca.tags,
      azurerm_key_vault_secret.access_db.tags,
      azurerm_storage_account.this.tags,
      azurerm_virtual_network.this.tags,
      azurerm_network_security_group.this.tags,
      azurerm_public_ip.this.tags,
      azurerm_network_interface.this.tags,
      azurerm_linux_virtual_machine.this.tags,
    ] : tags["loams-deploy"] == "tt"])
    error_message = "every taggable resource carries the deployment name"
  }
}
