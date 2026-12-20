locals {
  basic_auth_username = try(tostring(local.nginx_cfg.user), "")
  basic_auth_password = try(tostring(local.nginx_cfg.password), "")

  manager_env = merge(
    {
      VENDOR                     = "Google"
      SLACK_TOKEN                = try(local.slack_cfg.botToken, "")
      SLACK_APP_TOKEN            = try(local.slack_cfg.appToken, "")
      SLACK_NOTIFICATION_CHANNEL = try(local.slack_cfg.notificationChannel, "seuron-alerts")
      DEPLOYMENT                 = var.deployment
      ZONE                       = local.zone
      SEURON_TAG                 = local.seuron_image
      POSTGRES_USER              = local.postgres_user
      POSTGRES_PASSWORD          = local.postgres_password
      POSTGRES_DB                = local.postgres_db
      GRAFANA_USERNAME           = try(local.grafana_cfg.user, "airflow")
      GRAFANA_PASSWORD           = try(local.grafana_cfg.password, "airflow")
    },
    local.basic_auth_username != "" && local.basic_auth_password != "" ? {
      BASIC_AUTH_USERNAME = local.basic_auth_username
      BASIC_AUTH_PASSWORD = local.basic_auth_password
    } : {},
    try(local.props.enableJupyterInterface, false) == true ? { ENABLE_JUPYTER_INTERFACE = "True" } : {},
    local.airflow_env,
  )

  manager_startup_script = templatefile("${path.module}/templates/manager_startup.sh.tftpl", {
    env_script        = templatefile("${path.module}/templates/environment.sh.tftpl", { env = local.manager_env })
    install_docker    = local.scripts.install_docker
    install_ops_agent = local.scripts.install_ops_agent
    compose_location  = local.props.composeLocation
    nfs_server        = local.nfs_hostname
  })
}

resource "google_compute_instance" "manager" {
  name         = local.manager_name
  zone         = local.zone
  machine_type = local.props.managerMachineType
  tags         = ["princeton-access", "http-server", "https-server"]

  labels = {
    vmrole     = "manager"
    location   = local.zone
    deployment = var.deployment
  }

  boot_disk {
    initialize_params {
      image = local.boot_image
      size  = 50
      type  = try(coalesce(local.props.managerDiskType), can(regex(local.hyperdisk_only_re, local.props.managerMachineType)) ? "hyperdisk-balanced" : "pd-ssd")
    }
  }

  network_interface {
    network    = google_compute_network.network.id
    subnetwork = google_compute_subnetwork.subnetwork[local.props.subnetwork].id
    nic_type   = "GVNIC"

    access_config {}
  }

  metadata = merge(
    {
      startup-script = sensitive(local.manager_startup_script)
      redeploy       = "false"
      cluster-info   = jsonencode(local.cluster_info)
    },
    local.easyseg_cfg == null ? {} : {
      easyseg-worker = jsonencode(merge(local.easyseg_cfg, {
        name     = google_compute_instance.easyseg_worker[0].name
        hostname = "${local.easyseg_name}.${local.easyseg_cfg.zone}.${local.dns_suffix}"
      }))
    },
    local.nfs_cfg == null ? {} : {
      nfs-server = jsonencode(merge(local.nfs_cfg, {
        name     = google_compute_instance.nfs_server[0].name
        hostname = local.nfs_hostname
      }))
    },
  )

  service_account {
    scopes = local.service_account_scopes.manager
  }

  allow_stopping_for_update = true

  lifecycle {
    ignore_changes = [
      metadata["redeploy"],
      boot_disk[0].initialize_params[0].image,
    ]

    precondition {
      condition     = trimspace(local.remote_workspace_folder) != ""
      error_message = "Set airflow.remoteWorkspaceFolder to a shared GCS workspace."
    }
  }
}

output "manager" {
  value = google_compute_instance.manager.name
}

output "manager_ip" {
  value = google_compute_instance.manager.network_interface[0].access_config[0].nat_ip
}
