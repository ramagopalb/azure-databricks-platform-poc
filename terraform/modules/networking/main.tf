terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
  }
}

variable "resource_group_name" { type = string }
variable "location"            { type = string; default = "uksouth" }
variable "vnet_name"           { type = string }
variable "vnet_address_space"  { type = list(string); default = ["10.0.0.0/16"] }
variable "environment"         { type = string }
variable "tags"                { type = map(string); default = {} }

# ─── VNet ────────────────────────────────────────────────────────────

resource "azurerm_virtual_network" "this" {
  name                = var.vnet_name
  resource_group_name = var.resource_group_name
  location            = var.location
  address_space       = var.vnet_address_space

  tags = merge(var.tags, { environment = var.environment, managed_by = "terraform" })
}

# ─── Subnets (required for Databricks VNet injection) ────────────────

resource "azurerm_subnet" "databricks_public" {
  name                 = "databricks-public"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = ["10.0.1.0/24"]

  delegation {
    name = "databricks"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet" "databricks_private" {
  name                 = "databricks-private"
  resource_group_name  = var.resource_group_name
  virtual_network_name = azurerm_virtual_network.this.name
  address_prefixes     = ["10.0.2.0/24"]

  delegation {
    name = "databricks"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

# ─── NSGs ────────────────────────────────────────────────────────────

resource "azurerm_network_security_group" "databricks_public" {
  name                = "nsg-databricks-public-${var.environment}"
  resource_group_name = var.resource_group_name
  location            = var.location

  security_rule {
    name                       = "allow-databricks-worker-to-worker"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "VirtualNetwork"
  }

  security_rule {
    name                       = "allow-databricks-control-plane"
    priority                   = 110
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_range     = "22"
    source_address_prefix      = "AzureDatabricks"
    destination_address_prefix = "VirtualNetwork"
  }

  tags = merge(var.tags, { environment = var.environment, managed_by = "terraform" })
}

resource "azurerm_network_security_group" "databricks_private" {
  name                = "nsg-databricks-private-${var.environment}"
  resource_group_name = var.resource_group_name
  location            = var.location

  security_rule {
    name                       = "allow-databricks-worker-to-worker"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "VirtualNetwork"
    destination_address_prefix = "VirtualNetwork"
  }

  tags = merge(var.tags, { environment = var.environment, managed_by = "terraform" })
}

resource "azurerm_subnet_network_security_group_association" "public" {
  subnet_id                 = azurerm_subnet.databricks_public.id
  network_security_group_id = azurerm_network_security_group.databricks_public.id
}

resource "azurerm_subnet_network_security_group_association" "private" {
  subnet_id                 = azurerm_subnet.databricks_private.id
  network_security_group_id = azurerm_network_security_group.databricks_private.id
}

# ─── Outputs ─────────────────────────────────────────────────────────

output "vnet_id"                                   { value = azurerm_virtual_network.this.id }
output "public_subnet_name"                        { value = azurerm_subnet.databricks_public.name }
output "private_subnet_name"                       { value = azurerm_subnet.databricks_private.name }
output "public_subnet_nsg_association_id"          { value = azurerm_subnet_network_security_group_association.public.id }
output "private_subnet_nsg_association_id"         { value = azurerm_subnet_network_security_group_association.private.id }
