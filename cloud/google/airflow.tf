resource "random_id" "airflow" {
  for_each    = { fernet = 32, secret = 16, jwt = 32 }
  byte_length = each.value
}

locals {
  scripts = {
    for name in ["install_docker", "install_nvidia_docker", "install_ops_agent"] :
    name => chomp(file("${path.module}/scripts/${name}.sh"))
  }

  generated_keys = {
    for name, key in random_id.airflow : name => replace(replace(key.b64_std, "+", "-"), "/", "_")
  }

  postgres_user     = try(local.postgres_cfg.user, "airflow")
  postgres_password = try(local.postgres_cfg.password, "airflow")
  postgres_db       = try(local.postgres_cfg.database, "airflow")
  sql_alchemy_conn  = "postgresql+psycopg2://${local.postgres_user}:${local.postgres_password}@${local.manager_hostname}/${local.postgres_db}"

  remote_workspace_folder = try(local.airflow_cfg.remoteWorkspaceFolder, local.airflow_cfg.remoteLogFolder, "")

  airflow_env = {
    AIRFLOW__CORE__HOSTNAME_CALLABLE         = "common.google_api.gce_hostname"
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN      = local.sql_alchemy_conn
    AIRFLOW__CORE__FERNET_KEY                = try(local.airflow_cfg.fernetKey, local.generated_keys.fernet)
    AIRFLOW__CELERY__BROKER_URL              = "amqp://${local.manager_hostname}"
    AIRFLOW__CELERY__CELERY_RESULT_BACKEND   = "db+${local.sql_alchemy_conn}"
    AIRFLOW__API__SECRET_KEY                 = try(local.airflow_cfg.secretKey, local.generated_keys.secret)
    AIRFLOW__API_AUTH__JWT_SECRET            = try(local.airflow_cfg.jwtSecretKey, local.generated_keys.jwt)
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL  = "http://${local.manager_hostname}:8080/airflow/execution/"
    AIRFLOW_API_BASE_URL                     = "http://${local.manager_hostname}:8080/airflow/"
    _AIRFLOW_WWW_USER_USERNAME               = try(local.airflow_cfg.user, "airflow")
    _AIRFLOW_WWW_USER_PASSWORD               = try(local.airflow_cfg.password, "airflow")
    AIRFLOW__LOGGING__REMOTE_LOGGING         = "True"
    AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID     = "GCSConn"
    AIRFLOW__LOGGING__BASE_LOG_FOLDER        = "/usr/local/airflow/logs"
    AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER = "${local.remote_workspace_folder}/logs/${var.deployment}"
    AIRFLOW__METRICS__STATSD_ON              = "True"
    AIRFLOW__METRICS__STATSD_HOST            = local.manager_hostname
    AIRFLOW__METRICS__STATSD_PORT            = "9125"
    REDIS_SERVER                             = local.manager_hostname
    REMOTE_WORKSPACE_FOLDER                  = local.remote_workspace_folder
  }

  worker_envs = {
    plain = local.airflow_env
    cpu   = merge(local.airflow_env, { HAVE_GPUS = "False" })
    gpu   = merge(local.airflow_env, { HAVE_GPUS = "True" })
  }

  worker_env_scripts = {
    for flavor, env in local.worker_envs : flavor => templatefile("${path.module}/templates/environment.sh.tftpl", { env = env })
  }

  worker_env_flags = {
    for flavor, env in local.worker_envs : flavor => join(" ", [for k in keys(env) : "-e ${k}"])
  }

  docker_run     = "docker run --pull always -v /var/run/docker.sock:/var/run/docker.sock -v /share:/share -v /tmp:/tmp -v /var/log/airflow/logs:$${AIRFLOW__LOGGING__BASE_LOG_FOLDER} %s %s %s"
  celery_worker  = "airflow celery worker --without-gossip --without-mingle -c %s -q %s"
  memory_monitor = "python utils/memory_monitor.py $${AIRFLOW__CELERY__BROKER_URL} bot-message-queue >& /dev/null"

  service_account_scopes = {
    manager = [
      "https://www.googleapis.com/auth/cloud-platform",
      "https://www.googleapis.com/auth/compute",
      "https://www.googleapis.com/auth/servicecontrol",
      "https://www.googleapis.com/auth/service.management.readonly",
      "https://www.googleapis.com/auth/logging.write",
      "https://www.googleapis.com/auth/monitoring.write",
      "https://www.googleapis.com/auth/trace.append",
      "https://www.googleapis.com/auth/devstorage.read_only",
      "https://www.googleapis.com/auth/cloud.useraccounts.readonly",
    ]
    worker = [
      "https://www.googleapis.com/auth/logging.write",
      "https://www.googleapis.com/auth/monitoring.write",
      "https://www.googleapis.com/auth/devstorage.read_write",
    ]
    nfs_server = [
      "https://www.googleapis.com/auth/compute",
      "https://www.googleapis.com/auth/logging.write",
      "https://www.googleapis.com/auth/monitoring.write",
      "https://www.googleapis.com/auth/devstorage.read_write",
    ]
  }
}
