import random
import base64

COMPUTE_URL_BASE = 'https://www.googleapis.com/compute/v1/'

INSTALL_DOCKER_CMD = '''
echo ##### Set up Docker #############################################################
curl -fsSL https://download.docker.com/linux/ubuntu/gpg | apt-key add -
apt-key fingerprint 0EBFCD88
add-apt-repository "deb [arch=amd64] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable"
apt-get update -y
apt-get install docker-ce -y
usermod -aG docker ubuntu
mkdir -p /etc/docker
cat << EOF > /etc/docker/daemon.json
{
    "mtu": 8896,
    "registry-mirrors": ["https://mirror.gcr.io"],
    "default-ulimits": {
        "nofile": {
            "Name": "nofile",
            "Soft": 65536,
            "Hard": 65536
        }
    }
}
EOF
systemctl restart docker
gcloud auth --quiet configure-docker
gcloud auth --quiet configure-docker us-docker.pkg.dev,us-east1-docker.pkg.dev,us-central1-docker.pkg.dev,us-west1-docker.pkg.dev
'''

INSTALL_NVIDIA_DOCKER_CMD = '''
echo ##### Set up NVidia #############################################################
# Add the package repositories
distribution=$(. /etc/os-release;echo $ID$VERSION_ID)
curl -fsSL https://nvidia.github.io/libnvidia-container/gpgkey | sudo gpg --dearmor -o /usr/share/keyrings/nvidia-container-toolkit-keyring.gpg
curl -s -L https://nvidia.github.io/libnvidia-container/stable/deb/nvidia-container-toolkit.list | \
sed 's#deb https://#deb [signed-by=/usr/share/keyrings/nvidia-container-toolkit-keyring.gpg] https://#g' | \
sudo tee /etc/apt/sources.list.d/nvidia-container-toolkit.list
add-apt-repository -y ppa:graphics-drivers/ppa
apt-get update -y
DEBIAN_FRONTEND=noninteractive apt-get -y -o Dpkg::Options::="--force-confdef" -o Dpkg::Options::="--force-confold" install nvidia-container-toolkit
systemctl restart docker
'''

# https://cloud.google.com/compute/docs/gpus/monitor-gpus
INSTALL_OPS_AGENT = '''
curl -sSO https://dl.google.com/cloudagents/add-google-cloud-ops-agent-repo.sh
sudo bash add-google-cloud-ops-agent-repo.sh --also-install
'''

DOCKER_CMD = 'docker run --pull always -v /var/run/docker.sock:/var/run/docker.sock -v /share:/share -v /tmp:/tmp -v /var/log/airflow/logs:${AIRFLOW__LOGGING__BASE_LOG_FOLDER} %(args)s %(image)s'

CELERY_CMD = 'airflow celery worker --without-gossip --without-mingle -c %(concurrency)s -q %(queue)s'

PARALLEL_CMD = 'parallel --retries 100 -j%(jobs)d -N0 %(cmd)s ::: {0..%(jobs)d} &'

rng = random.SystemRandom()

fernet_key = base64.urlsafe_b64encode(rng.randbytes(32)).decode()
secret_key = base64.urlsafe_b64encode(rng.randbytes(16)).decode()
jwt_secret_key = base64.urlsafe_b64encode(rng.randbytes(32)).decode()

def GlobalComputeUrl(project, collection, name):
    return ''.join([COMPUTE_URL_BASE, 'projects/', project,
                  '/global/', collection, '/', name])


def ZonalComputeUrl(project, zone, collection, name):
  return ''.join([COMPUTE_URL_BASE, 'projects/', project,
                  '/zones/', zone, '/', collection, '/', name])


def GenerateAirflowVar(context, hostname_manager):
    if "postgres" in context.properties:
        postgres_user = context.properties['postgres'].get('user', "airflow")
        postgres_password = context.properties['postgres'].get('password', "airflow")
        postgres_db = context.properties['postgres'].get('database', "airflow")
    else:
        postgres_user = "airflow"
        postgres_password = "airflow"
        postgres_db = "airflow"

    sqlalchemy_conn = f'''postgresql+psycopg2://{postgres_user}:{postgres_password}@{hostname_manager}/{postgres_db}'''

    airflow_props = context.properties.get('airflow', {})
    if 'remoteWorkspaceFolder' in airflow_props:
        remote_workspace_folder = airflow_props['remoteWorkspaceFolder']
    elif 'remoteLogFolder' in airflow_props:
        remote_workspace_folder = airflow_props['remoteLogFolder']
        print("Warning: 'remoteLogFolder' is deprecated. Please use 'remoteWorkspaceFolder' instead.")
    else:
        # Let it fail with KeyError as it would have before
        remote_workspace_folder = context.properties["airflow"]["remoteWorkspaceFolder"]

    airflow_variable = {
        'AIRFLOW__CORE__HOSTNAME_CALLABLE': 'common.google_api.gce_hostname',
        'AIRFLOW__DATABASE__SQL_ALCHEMY_CONN': sqlalchemy_conn,
        'AIRFLOW__CORE__FERNET_KEY': context.properties['airflow'].get('fernetKey', fernet_key),
        'AIRFLOW__CELERY__BROKER_URL': f'amqp://{hostname_manager}',
        'AIRFLOW__CELERY__CELERY_RESULT_BACKEND': f'db+{sqlalchemy_conn}',
        'AIRFLOW__API__SECRET_KEY': context.properties['airflow'].get('secretKey', secret_key),
        'AIRFLOW__API_AUTH__JWT_SECRET': context.properties['airflow'].get('jwtSecretKey', jwt_secret_key),
        'AIRFLOW__CORE__EXECUTION_API_SERVER_URL': f'http://{hostname_manager}:8080/airflow/execution/',
        'AIRFLOW_API_BASE_URL': f'http://{hostname_manager}:8080/airflow/',
        '_AIRFLOW_WWW_USER_USERNAME': context.properties['airflow'].get('user', "airflow"),
        '_AIRFLOW_WWW_USER_PASSWORD': context.properties['airflow'].get('password', "airflow"),
        'AIRFLOW__LOGGING__REMOTE_LOGGING': 'True',
        'AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID': 'GCSConn',
        'AIRFLOW__LOGGING__BASE_LOG_FOLDER': '/usr/local/airflow/logs',
        'AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER': f'{remote_workspace_folder}/logs/{context.env["deployment"]}',
        'AIRFLOW__METRICS__STATSD_ON': 'True',
        'AIRFLOW__METRICS__STATSD_HOST': hostname_manager,
        'AIRFLOW__METRICS__STATSD_PORT': 9125,
        'REDIS_SERVER': hostname_manager,
        'REMOTE_WORKSPACE_FOLDER': remote_workspace_folder,
    }

    return airflow_variable


def GenerateBootDisk(diskSizeGb, diskType=None):
    boot_disk = GenerateDisk(diskSizeGb=diskSizeGb, diskType=diskType)
    boot_disk["boot"] = True
    boot_disk["initializeParams"]["sourceImage"] = GlobalComputeUrl("ubuntu-os-accelerator-images", "images", "family/ubuntu-accelerator-2404-amd64-with-nvidia-580")
    return boot_disk


def GenerateDisk(diskSizeGb, diskType=None):
    disk = {
            'type': "PERSISTENT",
            'autoDelete': True,
            'initializeParams': {
                'diskSizeGb': diskSizeGb,
            },
        }

    if diskType:
        disk["initializeParams"]["diskType"] = diskType

    return disk


def GenerateScratchDisk(numDisks, diskType):
    disks = []
    for i in range(numDisks):
        disks.append({
                        "autoDelete": True,
                        "deviceName": f"local-ssd-{i}",
                        "initializeParams": {
                          "diskSizeGb": "375",
                          "diskType": diskType,
                        },
                        "interface": "NVME",
                        "mode": "READ_WRITE",
                        "type": "SCRATCH"
                    })

    return disks

def GenerateNetworkInterface(context, subnetwork, ipAddr=None):
    network_interface = {
        'network': f'$(ref.{context.env["deployment"]}-network.selfLink)',
        'subnetwork': f'$(ref.{context.env["deployment"]}-{subnetwork}-subnetwork.selfLink)',
        'nicType': 'GVNIC',
        'accessConfigs': [{
            'name': 'External NAT',
            'type': 'ONE_TO_ONE_NAT',
        }],
    }
    if ipAddr:
        network_interface['networkIP'] = ipAddr

    return network_interface
