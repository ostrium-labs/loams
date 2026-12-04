data "azurerm_client_config" "current" {}

resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

locals {
  create_rg    = var.resource_group_name == null
  rg_name      = local.create_rg ? azurerm_resource_group.this[0].name : var.resource_group_name
  create_vault = var.key_vault_name == null
  prefix       = coalesce(var.secret_prefix, "loams-${var.name}")
  account_name = "loams${var.name}${random_string.suffix.result}"
  vault_name   = local.create_vault ? "loams-${var.name}-${random_string.suffix.result}" : var.key_vault_name
  vault_id     = local.create_vault ? azurerm_key_vault.this[0].id : data.azurerm_key_vault.existing[0].id
  container    = "loams"
  vm_size      = coalesce(var.vm_size, var.size == "small" ? "Standard_D2s_v5" : "Standard_D4s_v5")
  tags         = merge({ "loams-install" = var.name, "loams-managed-by" = "opentofu" }, var.tags, { "loams-deploy" = var.name })
  setup_token  = var.create_setup_token ? random_id.setup_token[0].hex : null

  vm_skus = {
    "Standard_D2s_v5" = "azure/vm/Standard_D2s_v5"
    "Standard_D4s_v5" = "azure/vm/Standard_D4s_v5"
  }
  cost_items = [
    { sku = lookup(local.vm_skus, local.vm_size, "azure/vm/${local.vm_size}"), quantity = 730, unit = "hour", note = "the VM, ${local.vm_size}, 730 hours" },
    { sku = "azure/disk/premium-ssd-p6", quantity = 1, unit = "month", note = "the Premium SSD OS disk" },
    { sku = "azure/network/public-ipv4", quantity = 730, unit = "hour", note = "outbound public IPv4, 730 hours" },
    { sku = "azure/keyvault/key", quantity = 1, unit = "month", note = "the Blob encryption key; Key Vault transactions vary" },
  ]

  custom_data = base64gzip(module.home.user_data)
}

resource "azurerm_resource_group" "this" {
  count    = local.create_rg ? 1 : 0
  name     = "loams-${var.name}"
  location = var.location
  tags     = local.tags
}

# --- identities: the VM's (no key anywhere) and the storage account's --------------
resource "azurerm_user_assigned_identity" "vm" {
  name                = "loams-${var.name}"
  resource_group_name = local.rg_name
  location            = var.location
  tags                = local.tags
}

resource "azurerm_user_assigned_identity" "storage" {
  name                = "loams-${var.name}-storage"
  resource_group_name = local.rg_name
  location            = var.location
  tags                = local.tags
}

# --- the Key Vault: secrets, and the key for the storage account ---------------------
resource "azurerm_key_vault" "this" {
  count                      = local.create_vault ? 1 : 0
  name                       = local.vault_name
  resource_group_name        = local.rg_name
  location                   = var.location
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  purge_protection_enabled   = var.purge_protection
  soft_delete_retention_days = 30
  tags                       = local.tags
}

data "azurerm_key_vault" "existing" {
  count               = local.create_vault ? 0 : 1
  name                = var.key_vault_name
  resource_group_name = local.rg_name
}

# The deployer creates the key and bootstrap secrets.
resource "azurerm_role_assignment" "deployer" {
  count                = local.create_vault ? 1 : 0
  scope                = local.vault_id
  role_definition_name = "Key Vault Administrator"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_key_vault_key" "storage" {
  name         = "loams-${var.name}-storage"
  key_vault_id = local.vault_id
  key_type     = "RSA"
  key_size     = 2048
  key_opts     = ["unwrapKey", "wrapKey"]
  tags         = local.tags
  depends_on   = [azurerm_role_assignment.deployer]
}

resource "azurerm_role_assignment" "storage_key" {
  scope                = local.vault_id
  role_definition_name = "Key Vault Crypto Service Encryption User"
  principal_id         = azurerm_user_assigned_identity.storage.principal_id
}

resource "azurerm_role_assignment" "vm_secrets" {
  scope                = local.vault_id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.vm.principal_id
}

resource "random_id" "setup_token" {
  count       = var.create_setup_token ? 1 : 0
  byte_length = 32
}

resource "azurerm_key_vault_secret" "setup_token" {
  count        = var.create_setup_token ? 1 : 0
  name         = "${local.prefix}-setup-token"
  value        = local.setup_token
  key_vault_id = local.vault_id
  tags         = local.tags
  depends_on   = [azurerm_role_assignment.deployer]
}

resource "azurerm_key_vault_secret" "k3s_ca" {
  name         = "${local.prefix}-k3s-ca"
  value        = module.home.ca_bundle_json
  key_vault_id = local.vault_id
  tags         = local.tags
  depends_on   = [azurerm_role_assignment.deployer]
}

resource "azurerm_key_vault_secret" "access_db" {
  name         = "${local.prefix}-access-db"
  value        = module.home.access_db_json
  key_vault_id = local.vault_id
  tags         = local.tags
  depends_on   = [azurerm_role_assignment.deployer]
}

# --- the storage account: private data plane auth only, versioned, with the key -------
resource "azurerm_storage_account" "this" {
  name                            = local.account_name
  resource_group_name             = local.rg_name
  location                        = var.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true
  tags                            = local.tags

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.storage.id]
  }

  customer_managed_key {
    key_vault_key_id          = azurerm_key_vault_key.storage.versionless_id
    user_assigned_identity_id = azurerm_user_assigned_identity.storage.id
  }

  blob_properties {
    versioning_enabled = true
    delete_retention_policy {
      days = 30
    }
    container_delete_retention_policy {
      days = 30
    }
  }

  depends_on = [azurerm_role_assignment.storage_key]
}

resource "azurerm_storage_container" "this" {
  name                  = local.container
  storage_account_id    = azurerm_storage_account.this.id
  container_access_type = "private"
}

resource "azurerm_role_assignment" "vm_blobs" {
  scope                = azurerm_storage_container.this.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.vm.principal_id
}

# --- the network: an NSG with no allow rule (Azure's defaults deny inbound from the internet)
resource "azurerm_virtual_network" "this" {
  name                = "loams-${var.name}"
  resource_group_name = local.rg_name
  location            = var.location
  address_space       = [var.address_space]
  tags                = local.tags
}

resource "azurerm_subnet" "this" {
  name                 = "loams"
  resource_group_name  = local.rg_name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = [var.address_space]
}

resource "azurerm_network_security_group" "this" {
  name                = "loams-${var.name}"
  resource_group_name = local.rg_name
  location            = var.location
  tags                = local.tags
  # No security_rule block: nothing can connect in.
}

resource "azurerm_subnet_network_security_group_association" "this" {
  subnet_id                 = azurerm_subnet.this.id
  network_security_group_id = azurerm_network_security_group.this.id
}

resource "azurerm_public_ip" "this" {
  name                = "loams-${var.name}"
  resource_group_name = local.rg_name
  location            = var.location
  allocation_method   = "Static"
  sku                 = "Standard"
  tags                = local.tags
}

resource "azurerm_network_interface" "this" {
  name                = "loams-${var.name}"
  resource_group_name = local.rg_name
  location            = var.location
  tags                = local.tags

  ip_configuration {
    name                          = "primary"
    subnet_id                     = azurerm_subnet.this.id
    private_ip_address_allocation = "Dynamic"
    public_ip_address_id          = azurerm_public_ip.this.id # outbound only: the NSG allows no inbound
  }
}

# --- the VM ----------------------------------------------------------------------------------
module "home" {
  source = "../k3s-home"

  cloud           = "azure"
  release         = var.release
  hostname        = "loams-${var.name}"
  tailnet_domain  = var.tailnet_domain
  deployment      = var.name
  home_spec       = var.home_spec
  operator_values = var.operator_values
  access_db       = var.access_db
  access_db_dsn   = var.access_db_dsn
  chart_digest    = var.chart_digest
  container       = local.container
  storage_account = local.account_name
  vault           = local.vault_name
  client_id       = azurerm_user_assigned_identity.vm.client_id
  secret_prefix   = local.prefix

  target_facts = {
    deployment        = var.name
    target            = "azure-k3s"
    cloud             = "azure"
    region            = var.location
    bucket_url        = "az://${local.container}"
    workload_identity = azurerm_user_assigned_identity.vm.client_id
  }
}

resource "azurerm_linux_virtual_machine" "this" {
  name                            = "loams-${var.name}"
  resource_group_name             = local.rg_name
  location                        = var.location
  size                            = local.vm_size
  admin_username                  = "loams"
  disable_password_authentication = true
  network_interface_ids           = [azurerm_network_interface.this.id]
  custom_data                     = local.custom_data
  secure_boot_enabled             = true
  vtpm_enabled                    = true
  tags                            = local.tags

  admin_ssh_key {
    username   = "loams"
    public_key = var.admin_ssh_public_key
  }

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.vm.id]
  }

  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "Premium_LRS"
    disk_size_gb         = 60
  }

  source_image_reference {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = "latest"
  }

  # A new image release must not replace a running install: upgrade with `loams upgrade`.
  lifecycle {
    ignore_changes = [custom_data, source_image_reference[0].version]

    precondition {
      condition     = floor(length(trimsuffix(trimsuffix(local.custom_data, "="), "=")) * 3 / 4) <= 65535
      error_message = "Azure VM custom data allows 65,535 decoded bytes. Shrink home_spec or operator_values."
    }
  }

  depends_on = [
    azurerm_subnet_network_security_group_association.this,
    azurerm_role_assignment.vm_secrets,
    azurerm_role_assignment.vm_blobs,
    azurerm_key_vault_secret.setup_token,
    azurerm_key_vault_secret.k3s_ca,
    azurerm_key_vault_secret.access_db,
  ]
}
