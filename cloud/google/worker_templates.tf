locals {
  gpu_worker_types    = ["gpu", "custom-gpu", "synaptor-gpu", "deepem-gpu"]
  celery_worker_types = ["gpu", "atomic", "synaptor-cpu", "synaptor-gpu", "synaptor-seggraph", "deepem-gpu"]
  worker_types        = concat(local.celery_worker_types, ["composite", "mega", "igneous", "custom-cpu", "custom-gpu"])

  workers = [
    for w in local.props.workerInstanceGroups : {
      name = join("-", compact([
        var.deployment, w.type, try(w.preemptible, false) == true ? "spot" : "standard", w.zone, try(w.groupId, null)
      ]))
      cfg           = w
      type          = w.type
      zone          = w.zone
      spot          = try(w.preemptible, false) == true
      use_gpu       = contains(local.gpu_worker_types, w.type)
      gpu_count     = w.type == "deepem-gpu" ? tonumber(try(coalesce(w.gpuWorkerAcceleratorCount), 1)) : 1
      use_hugepages = try(w.reserveHugePages, false) == true
      image         = try(coalesce(w.workerImage), local.seuron_image)
      concurrency   = tonumber(try(coalesce(w.concurrency), 1))
      size_limit    = tonumber(w.sizeLimit)
      env_flags     = local.worker_env_flags[contains(local.gpu_worker_types, w.type) ? "gpu" : "cpu"]
      layers = [for c in try(w.workerConcurrencies[*], []) : {
        layer       = tonumber(c.layer)
        concurrency = tonumber(c.concurrency)
      }]
    }
  ]
  workers_by_name = { for w in local.workers : w.name => w... }
  worker_groups   = { for name, groups in local.workers_by_name : name => groups[0] }

  worker_commands = {
    for name, w in local.worker_groups : name => lookup({
      celery = format(local.docker_run, "${w.env_flags} -p 8793:8793", w.image,
        format(local.celery_worker, w.concurrency, w.type)
      )
      composite = join(" & \n", concat(
        [format(local.docker_run, "${w.env_flags} -p 8793:8793", w.image, format(local.celery_worker, 1, "atomic"))],
        [for c in w.layers : format(local.docker_run, w.env_flags, w.image, format(local.celery_worker, c.concurrency, "composite_${c.layer}"))],
      ))
      igneous    = format(local.docker_run, w.env_flags, w.image, "python custom/task_execution.py --queue igneous --concurrency ${w.concurrency} >& /dev/null")
      custom-cpu = format(local.docker_run, w.env_flags, w.image, "custom/worker_cpu.sh ${w.concurrency} >& /dev/null")
      custom-gpu = format(local.docker_run, "${w.env_flags} --gpus all -e CONDA_INSTALL_PYTORCH=\"true\"", w.image, "custom/worker_gpu.sh ${w.concurrency} >& /dev/null")
    }, contains(local.celery_worker_types, w.type) ? "celery" : w.type == "mega" ? "composite" : w.type, "")
  }

  worker_startup_scripts = {
    for name, w in local.worker_groups : name => templatefile("${path.module}/templates/worker_startup.sh.tftpl", {
      mount_scratch_tmp     = templatefile("${path.module}/templates/mount_scratch.sh.tftpl", { mountpoint = "/tmp" })
      install_ops_agent     = local.scripts.install_ops_agent
      install_docker        = local.scripts.install_docker
      install_nvidia_docker = local.scripts.install_nvidia_docker
      nfs_server            = w.type == "igneous" ? local.nfs_hostname : null
      use_hugepages         = w.use_hugepages
      use_gpu               = w.use_gpu
      env_script            = local.worker_env_scripts[w.use_gpu ? "gpu" : "cpu"]
      command = join("& \n", [
        format(local.docker_run, "${w.env_flags} --network host", w.image, local.memory_monitor),
        local.worker_commands[name],
      ])
    })
  }
}

resource "google_compute_instance_template" "worker" {
  for_each = local.worker_groups

  name_prefix  = "${substr(each.key, 0, 36)}-"
  region       = each.value.cfg.subnetwork
  machine_type = each.value.cfg.machineType
  tags         = ["princeton-access"]

  labels = {
    vmrole     = each.value.type
    location   = each.value.zone
    deployment = var.deployment
  }

  disk {
    source_image = local.boot_image
    disk_type    = try(coalesce(each.value.cfg.diskType), can(regex(local.hyperdisk_only_re, each.value.cfg.machineType)) ? "hyperdisk-balanced" : "pd-balanced")
    disk_size_gb = try(coalesce(each.value.cfg.diskSizeGb), 20)
    boot         = true
    auto_delete  = true
  }

  network_interface {
    network    = google_compute_network.network.id
    subnetwork = google_compute_subnetwork.subnetwork[each.value.cfg.subnetwork].id
    nic_type   = "GVNIC"

    access_config {}
  }

  scheduling {
    provisioning_model          = each.value.spot ? "SPOT" : "STANDARD"
    preemptible                 = each.value.spot
    automatic_restart           = !each.value.spot
    on_host_maintenance         = each.value.spot || each.value.use_gpu ? "TERMINATE" : null
    instance_termination_action = each.value.spot ? "STOP" : null
  }

  dynamic "guest_accelerator" {
    for_each = each.value.use_gpu ? [each.value.cfg] : []

    content {
      type  = guest_accelerator.value.gpuWorkerAcceleratorType
      count = each.value.gpu_count
    }
  }

  metadata = {
    startup-script = sensitive(local.worker_startup_scripts[each.key])
  }

  service_account {
    scopes = local.service_account_scopes.worker
  }

  lifecycle {
    create_before_destroy = true

    precondition {
      condition     = length(local.workers_by_name[each.key]) == 1
      error_message = "Duplicate worker group ${each.key}. Set a distinct groupId on groups sharing a type, provisioning model and zone."
    }

    precondition {
      condition = (
        (try(each.value.cfg.groupId, null) == null || can(regex("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$", each.value.cfg.groupId))) &&
        length(each.key) <= 63
      )
      error_message = "Use a lowercase alphanumeric groupId with optional internal hyphens. The full group name must fit in 63 characters: ${each.key}."
    }

    precondition {
      condition = (
        each.value.size_limit >= 0 && floor(each.value.size_limit) == each.value.size_limit &&
        each.value.concurrency > 0 && floor(each.value.concurrency) == each.value.concurrency
      )
      error_message = "Worker group ${each.key} requires integer sizeLimit >= 0 and integer concurrency > 0."
    }

    precondition {
      condition     = contains(local.worker_types, each.value.type)
      error_message = "Unknown worker type: ${each.value.type}"
    }

    precondition {
      condition     = !each.value.use_gpu || try(each.value.cfg.gpuWorkerAcceleratorType, null) != null
      error_message = "Worker groups of type ${each.value.type} need gpuWorkerAcceleratorType."
    }

    precondition {
      condition = !contains(["composite", "mega"], each.value.type) || try(
        alltrue([for c in each.value.layers : c.layer == floor(c.layer) && c.concurrency > 0 && floor(c.concurrency) == c.concurrency]) &&
        length(distinct(each.value.layers[*].layer)) == length(each.value.layers) &&
        max(each.value.layers[*].layer...) - min(each.value.layers[*].layer...) + 1 == length(each.value.layers),
        false
      )
      error_message = "The layers in workerConcurrencies of ${each.value.type} worker groups must be consecutive."
    }
  }
}
