output "network_id" {
  value = hcloud_network.main.id
}

output "ssh_key_id" {
  value = hcloud_ssh_key.init.id
}

output "worker_firewall_id" {
  value = hcloud_firewall.workers.id
}

output "gateway_firewall_id" {
  value = hcloud_firewall.gateway.id
}

output "gateway_public_ip" {
  value = hcloud_primary_ip.gateway.ip_address
}

output "gateway_private_ip" {
  value = var.gateway_private_ip
}

output "store_public_ip" {
  value = hcloud_primary_ip.store.ip_address
}

output "store_private_ip" {
  value = var.store_private_ip
}

output "chunk_store_volume_id" {
  value = hcloud_volume.chunk_store.id
}

output "chunk_store_volume_device" {
  value = hcloud_volume.chunk_store.linux_device
}
