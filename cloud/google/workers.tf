resource "google_compute_instance_group_manager" "worker" {
  for_each = local.worker_groups

  name               = each.key
  zone               = each.value.zone
  base_instance_name = length(each.key) <= 58 ? each.key : "${substr(each.key, 0, 47)}-${substr(sha256(each.key), 0, 10)}"
  target_size        = 0

  version {
    instance_template = google_compute_instance_template.worker[each.key].self_link_unique
  }

  lifecycle {
    ignore_changes = [target_size]
  }
}

locals {
  cluster_info = [
    for w in local.workers : merge(
      w.cfg,
      {
        name        = google_compute_instance_group_manager.worker[w.name].name
        sizeLimit   = w.size_limit
        concurrency = w.concurrency
      },
      contains(["composite", "mega"], w.type) ? { workerConcurrencies = w.layers } : {},
      w.type == "deepem-gpu" ? { gpuWorkerAcceleratorCount = w.gpu_count } : {}
    )
  ]
}

output "worker_instance_groups" {
  value = { for group in local.cluster_info : group.name => group.type }
}
