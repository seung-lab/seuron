from time import sleep
from datetime import datetime, timedelta, timezone

from requests import Response
from airflow.sdk import Variable
from slack_message import slack_message
import json
from common import google_api


def list_managed_instances(instance_group):
    return google_api.list_managed_instances(instance_group)


def get_instance_property(instance_zone, instance, key):
    return google_api.get_instance_property(instance_zone, instance, key)


def delete_instances(ig, instances):
    return google_api.delete_instances(ig, instances)


def get_cluster_target_size(project_id, instance_groups):
    total_size = 0
    for ig in instance_groups:
        info = google_api.instance_group_manager_info(project_id, ig)
        total_size += info['targetSize']
    return total_size

def get_cluster_errors(project_id, instance_groups):
    msg = []
    for ig in instance_groups:
        items = google_api.instance_group_manager_error(project_id, ig)

        if len(items.get("items", [])) == 0:
            continue

        item = items["items"][0]

        dt = datetime.fromisoformat(item.get('timestamp'))
        now = datetime.now(timezone.utc)

        if now - timedelta(minutes=10) <= dt <= now:
            msg.append(f"Instance Group: {ig['name']}")
            msg.append(f"Error: {item['error']['code']}")
            msg.append(f"Message: {item['error']['message']}")
    return msg

def get_cluster_size(project_id, instance_groups):
    total_size = 0
    for ig in instance_groups:
        info = google_api.instance_group_info(project_id, ig)
        total_size += info['size']
    return total_size

def reset_cluster(key, initial_size):
    from dag_utils import get_connection
    run_metadata = Variable.get("run_metadata", deserialize_json=True, default={})
    if not run_metadata.get("manage_clusters", True):
        return
    try:
        project_id = google_api.get_project_id()
        cluster_info = json.loads(get_connection("InstanceGroups").extra)
    except:
        slack_message(":exclamation:Failed to load the cluster information from connection {}".format("InstanceGroups"))
        slack_message(":exclamation:Cannot reset cluster {}".format(key))
        return

    if key not in cluster_info:
        slack_message(":exclamation:Cannot find the cluster information for key {}".format(key))
        slack_message(":exclamation:Cannot reset cluster {}".format(key))
        return

    total_size = get_cluster_target_size(project_id, cluster_info[key])

    try:
        target_sizes = Variable.get("cluster_target_size", deserialize_json=True)
        target_size = target_sizes[key]
        total_size = target_size
    except:
        slack_message(":information_source: Cannot obtain the target size of cluster {}".format(key))

    slack_message(":information_source:Start resetting {} instances in cluster {}".format(total_size, key))
    ramp_down_cluster(key, 0)
    slack_message(":information_source:Reduce the number of instances to 0, wait 5 min to spin them up again")
    sleep(300)
    ramp_up_cluster(key, initial_size, total_size)
    slack_message(":information_source:{} instances in cluster {} restarted".format(total_size, key))


def resize_instance_group(ig, size):
    slack_message(f":information_source: resize instance group {ig['name']} to {size} instances", notification=True)
    return google_api.resize_instance_group(ig, size)


def resize_cluster(instance_groups, size):
    project_id = google_api.get_project_id()

    total_size = get_cluster_target_size(project_id, instance_groups)

    max_size = 0
    for ig in instance_groups:
        max_size += ig['max_size']

    if size > max_size:
        slack_message(":information_source:Limit the number of instances to {} instead of {}".format(max_size, size))

    downsize = False
    if size < total_size:
        downsize = True

    target_size = size
    for ig in instance_groups:
        info_group_manager = google_api.instance_group_manager_info(project_id, ig)
        info_group = google_api.instance_group_info(project_id, ig)
        ig_size = min(target_size, ig['max_size'])
        if ig_size < info_group["size"] and not downsize:
            continue
        if info_group_manager["targetSize"] > (info_group["size"]*2):
            ig_size = min(ig_size, info_group["size"]+1)
        response = google_api.resize_instance_group(ig, ig_size)
        print(json.dumps(response, indent=2))
        slack_message(":information_source: resize instance group {} to {} instances".format(ig['name'], ig_size), notification=True)
        target_size -= ig_size
        if not downsize and target_size == 0:
            break
        if downsize and target_size <= 0:
            target_size = 0
        sleep(30)

    return min(size, max_size)

def redistribute_instances(key, instance_groups, target_size, move_instances=False):
    project_id = google_api.get_project_id()
    slack_message(f":recycle: Redistribute instances in cluster {key} with target size {target_size}")

    ig_statuses = []
    unstable_indices = []

    # First pass: identify unstable IGs
    for i, ig in enumerate(instance_groups):
        manager_info = google_api.instance_group_manager_info(project_id, ig)
        ig_info = google_api.instance_group_info(project_id, ig)
        current_size = ig_info.get('size', 0)
        ig_target_size = manager_info.get('targetSize', 0)
        is_unstable = ig_target_size > current_size

        ig_statuses.append({
            'ig': ig,
            'current': current_size,
            'target': ig_target_size,
            'initial_target': ig_target_size,
            'is_unstable': is_unstable,
        })
        if is_unstable:
            unstable_indices.append(i)

    if not unstable_indices:
        slack_message(f"No unstable instance groups found for cluster {key}. No redistribution needed.")
        return

    # Shrink unstable IGs and calculate deficit
    total_deficit = 0
    for i in unstable_indices:
        status = ig_statuses[i]
        ig = status['ig']

        if move_instances:
            deficit = status['target']
            new_ig_size = 0
            slack_message(f"Moving all instances from unstable instance group {ig['name']}")
        else:
            deficit = status['target'] - status['current']
            new_ig_size = max(status['current'], 1)

        if deficit > 0:
            total_deficit += deficit
            slack_message(f"Planning to shrink unstable instance group {ig['name']} from {status['target']} to {new_ig_size}")
            ig_statuses[i]['target'] = new_ig_size

    total_requested = sum(status['initial_target'] for status in ig_statuses)
    reduce_by = max(0, total_requested - target_size)

    if reduce_by > 0:
        slack_message(f"Target size {target_size} is smaller than total requested {total_requested}. Reducing requested instances by {reduce_by}.")
        if total_deficit >= reduce_by:
            total_deficit -= reduce_by
            reduce_by = 0
        else:
            reduce_by -= total_deficit
            total_deficit = 0

        if reduce_by > 0:
            slack_message(f"Still need to reduce {reduce_by} instances. Reducing from largest IGs.")
            while reduce_by > 0:
                max_idx = max(range(len(ig_statuses)), key=lambda i: ig_statuses[i]['target'])
                if ig_statuses[max_idx]['target'] <= 0:
                    break
                ig_statuses[max_idx]['target'] -= 1
                reduce_by -= 1

    if total_deficit == 0:
        changed = any(status['target'] != status['initial_target'] for status in ig_statuses)
        if not changed:
            slack_message(f"Cluster {key} was unstable but no deficit to redistribute.")
            return
        else:
            slack_message(f"Cluster {key} deficit absorbed by target reduction.")

    if total_deficit > 0:
        slack_message(f"Total deficit of {total_deficit} instances. Attempting to redistribute.")

        # Second pass: redistribute deficit in a "ring" configuration.
        last_unstable_index = unstable_indices[-1]
        start_index = last_unstable_index + 1

        # Create a "ring" of indices to check, starting from the one after the last unstable IG.
        indices_after = list(range(start_index, len(instance_groups)))
        indices_before = list(range(0, start_index))
        indices_to_check = indices_after + indices_before

        slack_message(f"Redistributing deficit in a ring, starting after index {last_unstable_index}.")

        for current_ig_index in indices_to_check:
            if total_deficit <= 0:
                break

            if current_ig_index in unstable_indices:
                continue

            status = ig_statuses[current_ig_index]
            ig = status['ig']
            current_target = status['target']
            available_capacity = ig['max_size'] - current_target

            if available_capacity > 0:
                to_add = min(total_deficit, available_capacity)
                new_size = current_target + to_add
                slack_message(f"Planning to scale up {ig['name']} from {current_target} to {new_size} to compensate for deficit.")
                total_deficit -= to_add
                ig_statuses[current_ig_index]['target'] = new_size

        if total_deficit > 0:
            # Even distribution of remaining deficit across all IGs with available capacity
            available_igs = []
            for idx, status in enumerate(ig_statuses):
                capacity = status['ig']['max_size'] - status['target']
                if capacity > 0:
                    available_igs.append((idx, capacity))

            if available_igs:
                num_available = len(available_igs)
                base = total_deficit // num_available
                remainder = total_deficit % num_available

                slack_message(
                    f"Evenly distributing remaining deficit of {total_deficit} "
                    f"across {num_available} available instance groups."
                )

                for i, (idx, capacity) in enumerate(available_igs):
                    share = base + (1 if i < remainder else 0)
                    to_add = min(share, capacity)
                    if to_add > 0:
                        status = ig_statuses[idx]
                        new_size = status['target'] + to_add
                        slack_message(
                            f"Planning to scale up {status['ig']['name']} from "
                            f"{status['target']} to {new_size} (even distribution)."
                        )
                        ig_statuses[idx]['target'] = new_size
                        total_deficit -= to_add

            if total_deficit > 0:
                slack_message(
                    f":warning: Could not redistribute all of {total_deficit} "
                    f"deficit for cluster {key}."
                )

    # Apply final updates
    for status in ig_statuses:
        if status['target'] != status['initial_target']:
            slack_message(f"Applying final target size: {status['target']} for instance group {status['ig']['name']} (was {status['initial_target']})")
            google_api.resize_instance_group(status['ig'], status['target'])


def ramp_up_cluster(key, initial_size, total_size):
    run_metadata = Variable.get("run_metadata", deserialize_json=True, default={})
    if not run_metadata.get("manage_clusters", True):
        return
    already_at_size = False
    try:
        target_sizes = Variable.get("cluster_target_size", deserialize_json=True)
        already_at_size = target_sizes.get(key, 0) >= total_size
        target_sizes[key] = total_size
        Variable.set("cluster_target_size", target_sizes, serialize_json=True)
        slack_message(":information_source: ramping up cluster {} to {} instances, starting from {} instances".format(key, total_size, min(initial_size, total_size)))
        increase_instance_group_size(key, min(initial_size, total_size))
    except:
        increase_instance_group_size(key, total_size)
    if not already_at_size:
        sleep(60)
    Variable.set("cluster_target_size", target_sizes, serialize_json=True)

def ramp_down_cluster(key, total_size):
    run_metadata = Variable.get("run_metadata", deserialize_json=True, default={})
    if not run_metadata.get("manage_clusters", True):
        return
    if Variable.get("batch_keep_cluster", default_var="false") == "true":
        slack_message(f":recycle: Batch mode: keeping {key} cluster alive for next job")
        return
    try:
        target_sizes = Variable.get("cluster_target_size", deserialize_json=True)
        target_sizes[key] = total_size
        Variable.set("cluster_target_size", target_sizes, serialize_json=True)
        reduce_instance_group_size(key, total_size)
    except:
        reduce_instance_group_size(key, total_size)
    sleep(60)
    Variable.set("cluster_target_size", target_sizes, serialize_json=True)


def increase_instance_group_size(key, size):
    from dag_utils import get_connection
    try:
        project_id = google_api.get_project_id()
        cluster_info = json.loads(get_connection("InstanceGroups").extra)
    except:
        slack_message(":exclamation:Failed to load the cluster information from connection {}".format("InstanceGroups"))
        slack_message(":exclamation:Cannot increase the size of the cluster to {} instances".format(size))
        return

    if key not in cluster_info:
        slack_message(":exclamation:Cannot find the cluster information for key {}".format(key))
        slack_message(":exclamation:Cannot increase the size of the cluster to {} instances".format(size))
        return

    total_size = get_cluster_target_size(project_id, cluster_info[key])
    if total_size > size:
        slack_message(":arrow_up: No need to scale up the cluster ({} instances requested, {} instances running)".format(size, total_size))
        return
    else:
        real_size = resize_cluster(cluster_info[key], size)
        slack_message(":arrow_up: Scale up cluster {} to {} instances".format(key, real_size))

def reduce_instance_group_size(key, size):
    from dag_utils import get_connection
    try:
        project_id = google_api.get_project_id()
        cluster_info = json.loads(get_connection("InstanceGroups").extra)
    except:
        slack_message(":exclamation:Failed to load the cluster information from connection {}".format("InstanceGroups"))
        slack_message(":exclamation:Cannot reduce the size of the cluster to {} instances".format(size))
        return

    if key not in cluster_info:
        slack_message(":exclamation:Cannot find the cluster information for key {}".format(key))
        slack_message(":exclamation:Cannot reduce the size of the cluster to {} instances".format(size))
        return

    total_size = get_cluster_target_size(project_id, cluster_info[key])
    if total_size < size:
        slack_message(":arrow_down: No need to scale down the cluster ({} instances requested, {} instances running)".format(size, total_size))
        return
    else:
        real_size = resize_cluster(cluster_info[key], size)
        slack_message(":arrow_down: Scale down cluster {} to {} instances, sleep for one minute to let it stabilize".format(key, real_size))
        sleep(60)

def cluster_status(name, cluster):
    project_id = google_api.get_project_id()
    current_size = get_cluster_size(project_id, cluster)
    requested_size = get_cluster_target_size(project_id, cluster)
    errors = get_cluster_errors(project_id, cluster)
    stable = True
    if requested_size > 0:
        slack_message(":information_source: status of cluster {}: {} out of {} instances up and running".format(name, current_size, requested_size), notification=True)

    if (requested_size - current_size) > 0.1 * requested_size:
        slack_message(":exclamation: cluster {} is still stabilizing, {} of {} instances created".format(name, current_size, requested_size))
        stable = False

    if errors:
        error_messages = "\n".join(errors)
        slack_message(f":exclamation: Cluster error: {error_messages}")

    return stable, requested_size

def collect_resource_metrics(start_time, end_time):
    import pendulum
    from google.cloud import monitoring_v3
    from dag_utils import get_connection

    project_id = google_api.get_project_id()
    cluster_info = json.loads(get_connection("InstanceGroups").extra)

    resources = {}

    for k in cluster_info:
        resources |= {ig['name'] : {} for ig in cluster_info[k]}

    alignment_period = 60

    client = monitoring_v3.MetricServiceClient()
    project_name = f"projects/{project_id}"

    interval = monitoring_v3.TimeInterval(
        {
            "end_time": {"seconds": int(end_time.timestamp()), "nanos": 0},
            "start_time": {"seconds": int(start_time.timestamp()), "nanos": 0},
        }
    )
    aggregation_sum = monitoring_v3.Aggregation(
        {
            # Use SUM for DELTA metrics
            "alignment_period": {"seconds": alignment_period},
            "per_series_aligner": monitoring_v3.Aggregation.Aligner.ALIGN_SUM,
            "cross_series_reducer": monitoring_v3.Aggregation.Reducer.REDUCE_SUM,
            "group_by_fields": ["metadata.user_labels.vmrole", "metadata.user_labels.location", "metadata.system_labels.instance_group"],
        }
    )

    aggregation_sum_gcs = monitoring_v3.Aggregation(
        {
            # Use SUM for DELTA metrics
            "alignment_period": {"seconds": alignment_period},
            "per_series_aligner": monitoring_v3.Aggregation.Aligner.ALIGN_SUM,
            "cross_series_reducer": monitoring_v3.Aggregation.Reducer.REDUCE_SUM,
            "group_by_fields": ["metric.label.method", "resource.label.bucket_name"],
        }
    )

    aggregation_mean = monitoring_v3.Aggregation(
        {
            # SUM over series so we can average by uptime
            "alignment_period": {"seconds": alignment_period},
            "per_series_aligner": monitoring_v3.Aggregation.Aligner.ALIGN_MEAN,
            "cross_series_reducer": monitoring_v3.Aggregation.Reducer.REDUCE_SUM,
            "group_by_fields": ["metadata.user_labels.vmrole", "metadata.user_labels.location", "metadata.system_labels.instance_group"],
        }
    )

    def query_metric(metric, aggregation):
        try:
            return client.list_time_series(
               request={
                   "name": project_name,
                   "filter": f'metric.type = "{metric}"'
,
                   "interval": interval,
                   "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
                   "aggregation": aggregation,
               }
            )
        except:
            print(f"Cannot fetch metric {metric}")
            return []

    for result in query_metric("compute.googleapis.com/instance/uptime", aggregation_sum):
        group_name = result.metadata.system_labels.fields['instance_group'].string_value
        if group_name in resources:
            resources[group_name]["uptime"] = pendulum.duration(seconds=sum(p.value.double_value for p in result.points))

    for result in query_metric("compute.googleapis.com/instance/cpu/usage_time", aggregation_sum):
        group_name = result.metadata.system_labels.fields['instance_group'].string_value
        if group_name in resources and "uptime" in resources[group_name]:
            resources[group_name]["cputime"] = pendulum.duration(seconds=sum(p.value.double_value for p in result.points))
            resources[group_name]["cpu_utilization"] = resources[group_name]["cputime"].total_seconds()/resources[group_name]["uptime"].total_seconds()*100

    for result in query_metric("compute.googleapis.com/instance/network/received_bytes_count", aggregation_sum):
        group_name = result.metadata.system_labels.fields['instance_group'].string_value
        if group_name in resources and "uptime" in resources[group_name]:
            resources[group_name]["received_bytes"] = sum(p.value.int64_value for p in result.points)

    for result in query_metric("compute.googleapis.com/instance/network/sent_bytes_count", aggregation_sum):
        group_name = result.metadata.system_labels.fields['instance_group'].string_value
        if group_name in resources and "uptime" in resources[group_name]:
            resources[group_name]["sent_bytes"] = sum(p.value.int64_value for p in result.points)

    for result in query_metric("agent.googleapis.com/gpu/utilization", aggregation_mean):
        group_name = result.metadata.system_labels.fields['instance_group'].string_value
        if group_name in resources and "uptime" in resources[group_name]:
            resources[group_name]["gputime"] = pendulum.duration(seconds=sum(p.value.double_value*alignment_period/100 for p in result.points))
            resources[group_name]["gpu_utilization"] = resources[group_name]["gputime"].total_seconds()/resources[group_name]["uptime"].total_seconds()*100

    buckets = Variable.get("gcs_buckets", deserialize_json=True, default=[])
    resources["GCS"] = {}

    for result in query_metric("storage.googleapis.com/api/request_count", aggregation_sum_gcs):
        bucket = result.resource.labels['bucket_name']
        if bucket in buckets:
            if bucket not in resources["GCS"]:
                resources["GCS"][bucket] = {}

            resources["GCS"][bucket][result.metric.labels['method']] = resources["GCS"][bucket].get(result.metric.labels['method'], 0) + sum(p.value.int64_value for p in result.points)


    return resources

def wait_for_instance(instance, zone, target, retries=5):
    for _ in range(retries):
        status = get_instance_property(zone, instance, "status")
        if status == target:
            return
        sleep(60)

    slack_message(f'*Timeout while waiting {instance}*')
    raise RuntimeError(f"Timeout waiting {instance}")

def toggle_easyseg_worker(on=False):
    from dag_utils import get_connection
    ig_conn = get_connection("EasysegWorker")
    if not ig_conn:
        return
    deployment = ig_conn.host
    zone = ig_conn.login
    easyseg_worker = f"{deployment}-easyseg-worker"
    if on:
        google_api.start_instance(easyseg_worker, zone)
    else:
        google_api.stop_instance(easyseg_worker, zone)

def toggle_nfs_server(on=False):
    from dag_utils import get_connection
    nfs_conn = get_connection("NFSServer")
    if not nfs_conn:
        return
    deployment = nfs_conn.host
    zone = nfs_conn.login
    nfs_server = f"{deployment}-nfs-server"
    if on:
        google_api.start_instance(nfs_server, zone)
        wait_for_instance(nfs_server, zone, "RUNNING")
    else:
        google_api.stop_instance(nfs_server, zone)
        wait_for_instance(nfs_server, zone, "TERMINATED")

    slack_message(f'*Turning {"on" if on else "off"} the nfs server*')

