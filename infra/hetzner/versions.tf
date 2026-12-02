terraform {
  required_version = ">= 1.8.0"

  required_providers {
    hcloud = {
      source  = "hetznercloud/hcloud"
      version = "~> 1.49"
    }
  }

  # Optional remote S3 state (e.g., Hetzner Object Storage).
  # Pass `-backend-config=.deploy/<env>/backend.hcl` to `tofu init`.
  # To keep local state while testing, run `tofu init -backend=false` or omit the backend block.
}

provider "hcloud" {
  # Reads HCLOUD_TOKEN from the environment by default.
  token = var.hcloud_token
}
