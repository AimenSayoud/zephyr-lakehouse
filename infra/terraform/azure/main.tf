terraform {
  required_version = ">= 1.6.0"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
}

resource "azurerm_resource_group" "lakehouse" {
  name     = "${var.project_name}-${var.environment}-rg"
  location = var.location

  tags = {
    project     = var.project_name
    environment = var.environment
    managed_by  = "terraform"
  }
}

# Azure Data Lake Storage Gen2 (Hierarchical Namespace enabled) for Iceberg & Parquet medallion layers
resource "azurerm_storage_account" "adls" {
  name                            = replace("${var.project_name}${var.environment}adls", "-", "")
  resource_group_name             = azurerm_resource_group.lakehouse.name
  location                        = azurerm_resource_group.lakehouse.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  account_kind                    = "StorageV2"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false

  tags = azurerm_resource_group.lakehouse.tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "medallion" {
  for_each           = toset(["bronze", "silver", "quarantine", "gold"])
  name               = each.value
  storage_account_id = azurerm_storage_account.adls.id
}

resource "azurerm_storage_management_policy" "lifecycle" {
  storage_account_id = azurerm_storage_account.adls.id

  rule {
    name    = "archive-raw-bronze"
    enabled = true
    filters {
      prefix_match = ["bronze/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than    = 30
        tier_to_archive_after_days_since_modification_greater_than = 180
      }
    }
  }
}

resource "azurerm_user_assigned_identity" "pipeline_runner" {
  name                = "${var.project_name}-${var.environment}-runner-mi"
  location            = azurerm_resource_group.lakehouse.location
  resource_group_name = azurerm_resource_group.lakehouse.name
}

resource "azurerm_role_assignment" "adls_contributor" {
  scope                = azurerm_storage_account.adls.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.pipeline_runner.principal_id
}
