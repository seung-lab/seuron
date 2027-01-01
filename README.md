SEUnglab neuRON pipeline
========================

A system for managing (distributed) reconstruction of neurons from electron microscopic image stacks.

Highlights
----------
1. ### 3D Reconstruction from EM images (Neuroglancer screenshot)
   ![neuroglancer](pics/3d.jpg)
2. ### Slack and JupyterLab frontends
   ![frontends](pics/frontends.png)
3. ### Summarize segmentation and resources used (Google Cloud only)
   ![summary](pics/summary.png)

Local deployment with docker compose
------------------------------------
The easiest way to try out SEURON is to deploy it locally using docker compose. It sets up a full-fledged system with workers for all type of tasks SEURON can perform, and a ready-to-use JupyterLab interface. **Keep in mind all computation and IO happens on a single computer, so make sure you have the necessary resources for the tasks.**

### Requirement
1. Docker 19.03 or higher
    * [Install docker compose plugin](https://docs.docker.com/compose/install/) if you do not have it
    * *Optional* NVidia GPU support
        1. NVidia kernel driver 450.80.02 or higher
        2. [Install nvidia-container-toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/install-guide.html)
2. *Optional* Setup a Slack bot (see [Slack Bot Setup](#slack-bot-setup) below)
    * Create a notification channel for SEURON runtime messages
    * Invite the bot to channels you want to interact with it
    * Recommended if you plan to use SEURON on GCP
   
### How to start a local deployment
```bash
# Clone SEURON repo
git clone https://github.com/seung-lab/seuron.git seuron
# Change to the top directory of the local repo
cd seuron
# Run local deployment script
./start_seuronbot.local
```
Follow the instruction of the local deployment script, in the end it produces a link of the JupyterLab instance hosted by SEURON. You can open the link and try the `local_pipeline_tutorial.ipynb` in it.

### How to remove a local deployment
Run the following command from you local seuron folder
```
docker compose --env-file .env.local -f deploy/docker-compose-CeleryExecutor.yml -f deploy/docker-compose-local.yml down
```
The command above will keep all the docker volume created by the deployment, so you can recover all the data when you deploy again. If you want to have a fresh deployment next time, use the following command instead
```
docker compose --env-file .env.local -f deploy/docker-compose-CeleryExecutor.yml -f deploy/docker-compose-local.yml down -v
```
  
Google Cloud Deployment
-----------------------
Terraform provisions a manager VM and worker groups on Compute Engine. Groups start at zero instances. SEURON scales them with the workload, up to each group's `sizeLimit`.

Choose **local Terraform** or **Infrastructure Manager** for each deployment. They keep separate state, so don't use both to manage the same resources. Neither automatically adopts existing Deployment Manager resources.

### Prepare the project and configuration

1. Enable the Compute Engine API and create a Cloud Storage bucket for the shared workspace. The deploying account needs permission to manage the Compute Engine resources and attach the VM service account.
2. Give the default Compute Engine service account read and write access to the workspace. The manager also needs permission to resize worker groups, start and stop optional VMs, and update its metadata.
3. Install the [Google Cloud CLI](https://cloud.google.com/sdk/docs/install). From the repository root, sign in and copy the [example configuration](cloud/google/cloud-deployment.yaml) outside the repository. Replace the example project ID and deployment name below.

```bash
gcloud auth login
PROJECT=my-gcp-project
DEPLOYMENT=seuron-demo
CONFIG="$HOME/seuron.yaml"
cp -i cloud/google/cloud-deployment.yaml "$CONFIG"
chmod 600 "$CONFIG"
```

Edit the copy before deploying:

* **Required:** Set `airflow.remoteWorkspaceFolder` to a path in your bucket, such as `gs://my-bucket/seuron`. The `PROJECT` argument selects the project, not the YAML `project` field.
* Review the zones, machine types and `workerInstanceGroups` against your quotas. Remove `easysegWorker` if you don't need the optional GPU VM.
* For external SSH and HTTPS access, add a top-level `firewallAllowedIPRanges` list of trusted CIDRs. Without it, Terraform does not open these ports to external traffic.
* For Slack notifications and commands, follow [Slack Bot Setup](#slack-bot-setup) and fill in `slack` in your private copy.

### Deploy with local Terraform

Install [Terraform](https://developer.hashicorp.com/terraform/install) 1.5.7 or later. The script uses the active `gcloud` account unless you set explicit Google provider credentials. It initializes Terraform and shows the plan. Review the proposed changes and type `yes` to apply them. Google Cloud charges may apply.

```bash
./cloud/google/deploy.sh "$PROJECT" "$DEPLOYMENT" "$CONFIG"
```

Terraform prints the manager VM name (`manager`) and public IP (`manager_ip`). To update the deployment, edit the YAML and rerun the same command. After a successful apply, you can omit the config path to reuse it.

**Back up the local state securely.** The script stores it under `${XDG_STATE_HOME:-$HOME/.local/state}/seuron/PROJECT/DEPLOYMENT/`. State can contain credentials. Use the same state for updates and removal; the script refuses to destroy resources without it.

To remove the deployment, including its managed disks, review and confirm the destroy plan:

```bash
./cloud/google/delete_deployment.sh "$PROJECT" "$DEPLOYMENT"
```

### Alternative: run Terraform with Infrastructure Manager

Use this **instead of** local Terraform if you want Google Cloud to manage the state. Enable the Infrastructure Manager and Cloud Build APIs. The script defaults to `us-central1` and the project's default Compute Engine service account. Override these with `INFRA_MANAGER_LOCATION` and `INFRA_MANAGER_SERVICE_ACCOUNT` (an email address). The caller must be able to act as the execution account.

```bash
./cloud/google/deploy_gcloud.sh "$PROJECT" "$DEPLOYMENT" "$CONFIG"
```

The script uploads the selected YAML and Terraform files. Restrict access to the uploaded configuration and remote state. Use the same location and pass the YAML on every update. To remove the remote deployment, run:

```bash
./cloud/google/deploy_gcloud.sh --destroy "$PROJECT" "$DEPLOYMENT"
```

### Add credentials
If you need to write to cloud storages outside of your Google Cloud project, most likely you will need to provide a token/credential. SEURON stores them using [airflow variables](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/variables.html). Then you can mount these secrets using `MOUNT_SECRETS` key in the parameters for inference and segmentation.

Slack Bot Setup
---------------
SEURON supports two connection modes for its Slack bot: **Socket Mode** (recommended) and **RTM** (legacy).

> **Important:** A Socket Mode Slack bot must be set up individually for every SEURON instance, whereas an RTM bot can be shared between multiple SEURON deployments.

### Socket Mode (Recommended)
Socket Mode uses a WebSocket connection managed through an app-level token. It works with modern Slack apps and does not require a public URL or classic bot tokens. A pre-built [app manifest](slack_manifest.json) is provided to configure all required permissions and events automatically.

#### 1. Create the Slack App from the manifest
1. Go to [https://api.slack.com/apps?new_app=1](https://api.slack.com/apps?new_app=1) and choose **From an app manifest**
2. Select your workspace and click **Next**
3. Choose the **JSON** tab and paste the contents of [`slack_manifest.json`](slack_manifest.json)
4. Click **Next**, review the summary, then click **Create**

This configures Socket Mode, all required bot token scopes, and event subscriptions in one step.

#### 2. Generate the App-Level Token
1. After creating the app, go to **Settings** > **Basic Information**
2. Scroll down to **App-Level Tokens** and click **Generate Token and Scopes**
3. Name the token (e.g. `seuron-socket`), add the `connections:write` scope, and click **Generate**
4. Copy the token (starts with `xapp-`) -- this is your `SLACK_APP_TOKEN`

#### 3. Install and get the Bot Token
1. Go to **Settings** > **Install App** and click **Install to Workspace**
2. Authorize the requested permissions
3. Copy the **Bot User OAuth Token** (starts with `xoxb-`) -- this is your `SLACK_TOKEN`

#### 4. Configure SEURON
For **local deployment**, the `start_seuronbot.local` script will prompt you for both tokens. Alternatively, set them directly in `.env.local`:
```
SLACK_TOKEN=xoxb-your-bot-token
SLACK_APP_TOKEN=xapp-your-app-level-token
SLACK_NOTIFICATION_CHANNEL=seuron-alerts
```

For **Google Cloud deployment**, set the tokens in your private copy of `cloud/google/cloud-deployment.yaml`:
```yaml
slack:
  botToken: xoxb-your-bot-token
  appToken: xapp-your-app-level-token
  notificationChannel: seuron-alerts
```

#### 5. Invite the Bot
Invite the bot user to any Slack channels where you want to interact with it, including the notification channel.

### RTM Mode (Legacy)
If you have an existing [classic Slack app](https://api.slack.com/apps?new_classic_app=1) with an RTM bot token, SEURON continues to support it. Simply provide the `SLACK_TOKEN` (the `xoxb-` bot token) and leave `SLACK_APP_TOKEN` empty. The bot will automatically use RTM mode when no app-level token is configured.
