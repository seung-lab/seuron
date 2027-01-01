#!/bin/bash
set -euo pipefail

action=apply
if [[ ${1:-} == --destroy ]]; then
    action=destroy
    shift
fi
if (( $# < 2 || $# > 3 )) || [[ ! $1 =~ ^[a-z0-9][a-z0-9.:-]*$ || ! $2 =~ ^[a-z][a-z0-9-]*$ ]]; then
    echo "Usage: $0 [--destroy] PROJECT DEPLOYMENT [CONFIG.yaml]" >&2
    exit 2
fi

umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd)
dir=${XDG_STATE_HOME:-"$HOME/.local/state"}/seuron/$1/$2
[[ $dir == /* ]] || dir=$PWD/$dir
state=$dir/terraform.tfstate
if [[ $action == destroy && ! -s $state ]]; then
    echo "No local Terraform state found at $state" >&2
    exit 1
fi

config=${3:-"$here/cloud-deployment.yaml"}
if [[ $# == 2 && -s $state && -f $dir/config.path ]]; then
    config=$(<"$dir/config.path")
fi
[[ $config == /* ]] || config=$PWD/$config
if [[ ! -f $config || ! -r $config ]]; then
    echo "Cannot read configuration: $config" >&2
    exit 1
fi

mkdir -p "$dir"
echo "Configuration: $config"
echo "Local Terraform state: $state"
if [[ -z ${GOOGLE_OAUTH_ACCESS_TOKEN:-} && -z ${GOOGLE_CREDENTIALS:-} &&
      -z ${GOOGLE_APPLICATION_CREDENTIALS:-} && -z ${GOOGLE_CLOUD_KEYFILE_JSON:-} &&
      -z ${GCLOUD_KEYFILE_JSON:-} ]] && command -v gcloud >/dev/null; then
    GOOGLE_OAUTH_ACCESS_TOKEN=$(gcloud auth print-access-token)
    export GOOGLE_OAUTH_ACCESS_TOKEN
fi
export TF_WORKSPACE=default
terraform -chdir="$here" init -input=false
terraform -chdir="$here" "$action" -state="$state" \
    -var="project=$1" -var="deployment=$2" -var="config_file=$config"

if [[ $action == apply ]]; then
    printf '%s\n' "$config" > "$dir/config.path"
fi
