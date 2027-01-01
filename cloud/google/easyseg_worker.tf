locals {
  easyseg_accelerator_type = try(coalesce(local.easyseg_cfg.gpuWorkerAcceleratorType), null)
  easyseg_flavor           = local.easyseg_accelerator_type == null ? "cpu" : "gpu"
  easyseg_env_flags        = local.worker_env_flags[local.easyseg_flavor]

  easyseg_startup_script = local.easyseg_cfg == null ? null : templatefile("${path.module}/templates/easyseg_worker_startup.sh.tftpl", {
    install_docker        = local.scripts.install_docker
    install_ops_agent     = local.scripts.install_ops_agent
    install_nvidia_docker = local.scripts.install_nvidia_docker
    use_gpu               = local.easyseg_accelerator_type != null
    env_script            = local.worker_env_scripts[local.easyseg_flavor]
    command = join(" & \n", [
      format(local.docker_run, local.easyseg_env_flags, local.seuron_image, local.memory_monitor),
      format(local.docker_run, "${local.easyseg_env_flags} -p 8793:8793", local.seuron_image, format(local.celery_worker, 2, "gpu")),
      format(local.docker_run, local.easyseg_env_flags, local.seuron_image, format(local.celery_worker, 1, "atomic")),
      format(local.docker_run, "${local.easyseg_env_flags} --restart on-failure", local.seuron_image, "python custom/task_execution.py --queue igneous --concurrency 0 >& /dev/null"),
      format(local.docker_run, local.easyseg_env_flags, local.seuron_image, format(local.celery_worker, 1, "synaptor-cpu")),
      format(local.docker_run, local.easyseg_env_flags, local.seuron_image, format(local.celery_worker, 1, "synaptor-gpu")),
    ])
  })
}

resource "google_compute_instance" "easyseg_worker" {
  count = local.easyseg_cfg == null ? 0 : 1

  name         = local.easyseg_name
  zone         = local.easyseg_cfg.zone
  machine_type = local.easyseg_cfg.machineType
  tags         = ["princeton-access"]

  labels = {
    vmrole     = "easyseg-worker"
    location   = local.easyseg_cfg.zone
    deployment = var.deployment
  }

  boot_disk {
    initialize_params {
      image = local.boot_image
      size  = 50
      type  = try(coalesce(local.easyseg_cfg.diskType), can(regex(local.hyperdisk_only_re, local.easyseg_cfg.machineType)) ? "hyperdisk-balanced" : "pd-ssd")
    }
  }

  network_interface {
    network    = google_compute_network.network.id
    subnetwork = google_compute_subnetwork.subnetwork[local.easyseg_cfg.subnetwork].id
    nic_type   = "GVNIC"

    access_config {}
  }

  scheduling {
    provisioning_model  = "STANDARD"
    automatic_restart   = true
    on_host_maintenance = "TERMINATE"
  }

  dynamic "guest_accelerator" {
    for_each = local.easyseg_accelerator_type == null ? [] : [local.easyseg_accelerator_type]

    content {
      type  = guest_accelerator.value
      count = 1
    }
  }

  metadata = {
    startup-script = sensitive(local.easyseg_startup_script)
  }

  service_account {
    scopes = local.service_account_scopes.worker
  }

  allow_stopping_for_update = true

  lifecycle {
    ignore_changes = [boot_disk[0].initialize_params[0].image]
  }
}
