locals {
  config_path = substr(var.config_file, 0, 1) == "/" ? var.config_file : "${path.module}/${var.config_file}"
  raw_config  = yamldecode(file(local.config_path))

  props = try(one(local.raw_config.resources).properties, local.raw_config)

  slack_cfg    = try({ for k, v in local.props.slack : k => v if v != null }, {})
  airflow_cfg  = try({ for k, v in local.props.airflow : k => v if v != null }, {})
  postgres_cfg = try({ for k, v in local.props.postgres : k => v if v != null }, {})
  nginx_cfg    = try({ for k, v in local.props.nginx : k => v if v != null }, {})
  grafana_cfg  = try({ for k, v in local.props.grafana : k => v if v != null }, {})

  easyseg_cfg = try(local.props.easysegWorker, null)
  nfs_cfg     = try(local.props.nfsServer, null)

  zone         = local.props.zone
  seuron_image = local.props.seuronImage

  dns_suffix       = "c.${var.project}.internal"
  manager_name     = "${var.deployment}-bootstrap"
  manager_hostname = "${local.manager_name}.${local.zone}.${local.dns_suffix}"
  nfs_name         = "${var.deployment}-nfs-server"
  nfs_hostname     = local.nfs_cfg == null ? null : "${local.nfs_name}.${local.nfs_cfg.zone}.${local.dns_suffix}"
  easyseg_name     = "${var.deployment}-easyseg-worker"

  boot_image        = "projects/ubuntu-os-accelerator-images/global/images/family/ubuntu-accelerator-2404-amd64-with-nvidia-580"
  hyperdisk_only_re = "^(a3-ultragpu|a4|a5|c4|g4|h4|m4|n4|x4|x5|z4)"
}
