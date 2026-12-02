locals {
  foundation_labels = {
    "ucloud-sandboxes/foundation" = var.foundation_env
    "ucloud-sandboxes/managed"    = "true"
  }
}

resource "hcloud_network" "main" {
  name                     = var.name
  ip_range                 = var.network_cidr
  expose_routes_to_vswitch = false
  labels                   = local.foundation_labels
}

resource "hcloud_network_subnet" "main" {
  network_id   = hcloud_network.main.id
  type         = "cloud"
  network_zone = var.network_zone
  ip_range     = var.subnet_cidr
}

resource "hcloud_network_route" "egress" {
  network_id  = hcloud_network.main.id
  destination = "0.0.0.0/0"
  gateway     = var.gateway_private_ip

  depends_on = [hcloud_network_subnet.main]
}

resource "hcloud_ssh_key" "init" {
  name       = "${var.name}-init"
  public_key = trimspace(var.ssh_public_key)
  labels     = local.foundation_labels
}

resource "hcloud_firewall" "workers" {
  name   = "${var.name}-workers"
  labels = local.foundation_labels
}

resource "hcloud_firewall" "gateway" {
  name   = "${var.name}-gateway"
  labels = local.foundation_labels

  dynamic "rule" {
    for_each = length(var.gateway_ssh_source_cidrs) > 0 ? [1] : []
    content {
      description = "Operator SSH"
      direction   = "in"
      protocol    = "tcp"
      port        = "22"
      source_ips  = var.gateway_ssh_source_cidrs
    }
  }

  rule {
    description = "ACME and HTTPS redirect"
    direction   = "in"
    protocol    = "tcp"
    port        = "80"
    source_ips  = ["0.0.0.0/0", "::/0"]
  }

  rule {
    description = "Sandbox SDK HTTPS"
    direction   = "in"
    protocol    = "tcp"
    port        = "443"
    source_ips  = ["0.0.0.0/0", "::/0"]
  }
}

resource "hcloud_primary_ip" "gateway" {
  name        = var.gateway_primary_ip_name
  location    = var.location
  type        = "ipv4"
  auto_delete = false

  lifecycle {
    prevent_destroy = true
  }
}

resource "hcloud_primary_ip" "store" {
  name        = var.store_primary_ip_name
  location    = var.location
  type        = "ipv4"
  auto_delete = false

  lifecycle {
    prevent_destroy = true
  }
}

resource "hcloud_volume" "chunk_store" {
  name     = "${var.name}-chunk-store"
  size     = var.chunk_store_volume_size_gb
  location = var.location
  format   = "ext4"
  labels = {
    "ucloud-sandboxes/manual" = "true"
    "ucloud-sandboxes/role"   = "store"
  }

  lifecycle {
    prevent_destroy = true
    ignore_changes  = [format]
  }
}

resource "hcloud_server" "gateway" {
  name         = var.gateway_server_name
  server_type  = var.gateway_server_type
  image        = var.server_image
  location     = var.location
  ssh_keys     = [hcloud_ssh_key.init.id]
  firewall_ids = [hcloud_firewall.gateway.id]
  keep_disk    = true
  labels = {
    "ucloud-sandboxes/manual" = "true"
    "ucloud-sandboxes/role"   = "gateway"
  }

  public_net {
    ipv4_enabled = true
    ipv4         = hcloud_primary_ip.gateway.id
    ipv6_enabled = false
  }

  lifecycle {
    ignore_changes = [image, ssh_keys, user_data]
  }
}

resource "hcloud_server_network" "gateway" {
  server_id  = hcloud_server.gateway.id
  network_id = hcloud_network.main.id
  ip         = var.gateway_private_ip

  depends_on = [hcloud_network_subnet.main]
}

resource "hcloud_server" "store" {
  name         = var.store_server_name
  server_type  = var.store_server_type
  image        = var.server_image
  location     = var.location
  ssh_keys     = [hcloud_ssh_key.init.id]
  firewall_ids = [hcloud_firewall.workers.id]
  keep_disk    = true
  labels = {
    "ucloud-sandboxes/manual" = "true"
    "ucloud-sandboxes/role"   = "store"
  }

  public_net {
    ipv4_enabled = true
    ipv4         = hcloud_primary_ip.store.id
    ipv6_enabled = false
  }

  lifecycle {
    ignore_changes = [image, ssh_keys, user_data]
  }
}

resource "hcloud_server_network" "store" {
  server_id  = hcloud_server.store.id
  network_id = hcloud_network.main.id
  ip         = var.store_private_ip

  depends_on = [hcloud_network_subnet.main]
}

resource "hcloud_volume_attachment" "chunk_store" {
  volume_id = hcloud_volume.chunk_store.id
  server_id = hcloud_server.store.id
  automount = false
}
