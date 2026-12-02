variable "hcloud_token" {
  description = "Hetzner Cloud API token (defaults to HCLOUD_TOKEN env var when null)."
  type        = string
  default     = null
  sensitive   = true
}

variable "name" {
  description = "Foundation name prefix for network, firewalls, SSH key, and chunk-store volume."
  type        = string
  default     = "ucloud-sandboxes-production"
}

variable "foundation_env" {
  description = "Value of the ucloud-sandboxes/foundation label."
  type        = string
  default     = "production"
}

variable "location" {
  description = "Hetzner Cloud location for servers, primary IPs, and volumes."
  type        = string
  default     = "hel1"
}

variable "network_zone" {
  description = "Hetzner Cloud private network zone."
  type        = string
  default     = "eu-central"
}

variable "network_cidr" {
  description = "Private network CIDR."
  type        = string
  default     = "10.42.0.0/16"
}

variable "subnet_cidr" {
  description = "Private subnet CIDR."
  type        = string
  default     = "10.42.0.0/24"
}

variable "gateway_private_ip" {
  description = "Static private IP of the gateway VM (also used as the network default egress route)."
  type        = string
  default     = "10.42.0.2"
}

variable "store_private_ip" {
  description = "Static private IP of the chunk-store VM."
  type        = string
  default     = "10.42.0.200"
}

variable "ssh_public_key" {
  description = "SSH public key material for bootstrap access to gateway, store, and workers."
  type        = string
}

variable "gateway_ssh_source_cidrs" {
  description = "Operator CIDRs allowed to reach SSH (port 22) on the gateway firewall."
  type        = list(string)
  default     = []
}

variable "server_image" {
  description = "Base OS image for newly created permanent VMs."
  type        = string
  default     = "ubuntu-26.04"
}

variable "gateway_server_name" {
  description = "Hetzner server name for the gateway VM."
  type        = string
  default     = "ucloud-sandboxes-gateway"
}

variable "gateway_server_type" {
  description = "Hetzner server type for the gateway VM."
  type        = string
  default     = "cpx32"
}

variable "store_server_name" {
  description = "Hetzner server name for the store VM."
  type        = string
  default     = "ucloud-sandboxes-store"
}

variable "store_server_type" {
  description = "Hetzner server type for the store VM."
  type        = string
  default     = "cpx32"
}

variable "chunk_store_volume_size_gb" {
  description = "Size in GiB of the persistent Hetzner volume attached to the store VM."
  type        = number
  default     = 1000
}

variable "gateway_primary_ip_name" {
  description = "Hetzner Primary IPv4 resource name for the gateway VM."
  type        = string
  default     = "ucloud-sandboxes-gateway-ipv4"
}

variable "store_primary_ip_name" {
  description = "Hetzner Primary IPv4 resource name for the store VM."
  type        = string
  default     = "ucloud-sandboxes-store-ipv4"
}
