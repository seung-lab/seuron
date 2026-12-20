locals {
  subnetwork_regions = toset(concat(
    [local.props.subnetwork],
    [for w in local.props.workerInstanceGroups : w.subnetwork],
    local.easyseg_cfg == null ? [] : [local.easyseg_cfg.subnetwork],
    local.nfs_cfg == null ? [] : [local.nfs_cfg.subnetwork],
  ))
  subnet_cidrs = [for slot in range(16) : cidrsubnet("172.31.0.0/16", 4, slot)]
  subnetwork_ranges = {
    for region in local.subnetwork_regions : region => try(
      local.props.subnetworkCIDRs[region],
      local.subnet_cidrs[region == local.props.subnetwork ? 0 : 1 + parseint(substr(sha256(region), 0, 8), 16) % 15]
    )
  }

  firewall_allowed_ip_ranges = try(local.props.firewallAllowedIPRanges, null)
}

resource "google_compute_network" "network" {
  name                    = "${var.deployment}-network"
  auto_create_subnetworks = false
  mtu                     = 8896

  lifecycle {
    precondition {
      condition = (
        length(distinct(values(local.subnetwork_ranges))) == length(local.subnetwork_regions) &&
        alltrue([for cidr in values(local.subnetwork_ranges) : contains(local.subnet_cidrs, cidr)])
      )
      error_message = "Each region needs a unique /20 in 172.31.0.0/16. Pin conflicting ranges with subnetworkCIDRs: ${jsonencode(local.subnetwork_ranges)}."
    }
  }
}

resource "google_compute_subnetwork" "subnetwork" {
  for_each = local.subnetwork_ranges

  name                     = "${var.deployment}-${each.key}-subnetwork"
  region                   = each.key
  ip_cidr_range            = each.value
  private_ip_google_access = true
  network                  = google_compute_network.network.id
}

resource "google_compute_firewall" "internal" {
  name          = "${var.deployment}-firewall-internal"
  network       = google_compute_network.network.id
  source_ranges = values(local.subnetwork_ranges)

  allow {
    protocol = "tcp"
  }

  allow {
    protocol = "udp"
  }
}

resource "google_compute_firewall" "external" {
  for_each = try(length(local.firewall_allowed_ip_ranges), 0) == 0 ? {} : {
    "${var.deployment}-ssh-firewall"             = "22"
    "${var.deployment}-firewall-bootstrap-https" = "443"
  }

  name          = each.key
  network       = google_compute_network.network.id
  source_ranges = local.firewall_allowed_ip_ranges

  allow {
    protocol = "tcp"
    ports    = [each.value]
  }
}
