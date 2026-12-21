#!/bin/bash
set -euo pipefail

action=apply
if [[ ${1:-} == --destroy ]]; then
    action=delete
    shift
fi
if (( $# < 2 || $# > 3 )) || [[ ! $1 =~ ^[a-z0-9][a-z0-9.:-]*$ || ! $2 =~ ^[a-z][a-z0-9-]*$ ]]; then
    echo "Usage: $0 [--destroy] PROJECT DEPLOYMENT [CONFIG.yaml]" >&2
    exit 2
fi

project=$1
deployment=$2
location=${INFRA_MANAGER_LOCATION:-us-central1}
resource="projects/$project/locations/$location/deployments/$deployment"
if [[ $action == delete ]]; then
    exec gcloud infra-manager deployments delete "$resource" --project="$project"
fi

here=$(cd -- "$(dirname -- "$0")" && pwd)
config=${3:-"$here/cloud-deployment.yaml"}
if [[ ! -f $config || ! -r $config ]]; then
    echo "Cannot read configuration: $config" >&2
    exit 1
fi

account=${INFRA_MANAGER_SERVICE_ACCOUNT:-$(gcloud projects describe "$project" --format='value(projectNumber)')-compute@developer.gserviceaccount.com}

umask 077
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
mkdir "$stage/scripts" "$stage/templates"
cp -- "$config" "$stage/config.yaml"
cp "$here"/{versions,variables,config,network,airflow,worker_templates,workers,easyseg_worker,nfs_server,manager}.tf "$stage/"
cp "$here"/scripts/install_{docker,nvidia_docker,ops_agent}.sh "$stage/scripts/"
cp "$here"/templates/{environment,mount_scratch,manager_startup,worker_startup,easyseg_worker_startup,nfs_server_startup}.sh.tftpl "$stage/templates/"

gcloud infra-manager deployments apply "$resource" \
    --project="$project" \
    --service-account="projects/$project/serviceAccounts/$account" \
    --local-source="$stage" \
    --input-values="project=$project,deployment=$deployment,config_file=config.yaml"
