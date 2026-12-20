locals {
  nfs_pd_ssd_size_gb = try(coalesce(local.nfs_cfg.pdSSDSizeGB), null)
  nfs_local_ssds     = try(coalesce(local.nfs_cfg.numLocalScratchSSD), null)

  nfs_startup_script = local.nfs_cfg == null ? null : templatefile("${path.module}/templates/nfs_server_startup.sh.tftpl", {
    install_ops_agent      = local.scripts.install_ops_agent
    install_docker         = local.scripts.install_docker
    persistent_disk        = local.nfs_pd_ssd_size_gb != null
    mount_scratch_share    = templatefile("${path.module}/templates/mount_scratch.sh.tftpl", { mountpoint = "/share" })
    env_script             = local.worker_env_scripts.plain
    memory_monitor_command = format(local.docker_run, local.worker_env_flags.plain, local.seuron_image, local.memory_monitor)
    worker_command         = format(local.docker_run, "${local.worker_env_flags.plain} -p 8793:8793", local.seuron_image, format(local.celery_worker, 1, "nfs"))
  })
}

resource "google_compute_disk" "nfs_server_data" {
  count = local.nfs_pd_ssd_size_gb == null ? 0 : 1

  name = "${local.nfs_name}-data"
  zone = local.nfs_cfg.zone
  type = "pd-ssd"
  size = local.nfs_pd_ssd_size_gb
}

resource "google_compute_instance" "nfs_server" {
  count = local.nfs_cfg == null ? 0 : 1

  name         = local.nfs_name
  zone         = local.nfs_cfg.zone
  machine_type = local.nfs_cfg.machineType
  tags         = ["princeton-access"]

  labels = {
    vmrole     = "nfs-server"
    location   = local.nfs_cfg.zone
    deployment = var.deployment
  }

  boot_disk {
    initialize_params {
      image = local.boot_image
      size  = 100
      type  = try(coalesce(local.nfs_cfg.diskType), can(regex(local.hyperdisk_only_re, local.nfs_cfg.machineType)) ? "hyperdisk-balanced" : "pd-balanced")
    }
  }

  dynamic "attached_disk" {
    for_each = google_compute_disk.nfs_server_data

    content {
      source      = attached_disk.value.id
      device_name = "nfs-share"
    }
  }

  dynamic "scratch_disk" {
    for_each = local.nfs_local_ssds == null ? [] : range(local.nfs_local_ssds)

    content {
      interface   = "NVME"
      device_name = "local-ssd-${scratch_disk.value}"
    }
  }

  network_interface {
    network    = google_compute_network.network.id
    subnetwork = google_compute_subnetwork.subnetwork[local.nfs_cfg.subnetwork].id
    nic_type   = "GVNIC"

    access_config {}
  }

  metadata = {
    startup-script = sensitive(local.nfs_startup_script)
  }

  service_account {
    scopes = local.service_account_scopes.nfs_server
  }

  allow_stopping_for_update = true

  lifecycle {
    ignore_changes = [boot_disk[0].initialize_params[0].image]

    precondition {
      condition     = alltrue([for n in [local.nfs_pd_ssd_size_gb, local.nfs_local_ssds] : n > 0 && n == floor(n) if n != null])
      error_message = "NFS disk sizes and counts must be positive integers."
    }

    precondition {
      condition = (
        (local.nfs_pd_ssd_size_gb != null) != (local.nfs_local_ssds != null) ||
        (local.nfs_pd_ssd_size_gb == null && local.nfs_local_ssds == null && length(regexall("lssd", local.nfs_cfg.machineType)) > 0)
      )
      error_message = "nfsServer: set exactly one of pdSSDSizeGB and numLocalScratchSSD, or use a lssd machine type."
    }
  }
}
