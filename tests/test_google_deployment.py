import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import yaml


MODULE = Path(__file__).resolve().parents[1] / 'cloud' / 'google'
MIG = 'google_compute_instance_group_manager'
GPU = dict(type='gpu', zone='us-central1-a', subnetwork='us-central1',
           machineType='n1-standard-8', gpuWorkerAcceleratorType='nvidia-tesla-t4',
           preemptible=True, sizeLimit=8, concurrency=2)


@unittest.skipUnless(shutil.which('terraform'), 'Requires Terraform and initialized providers')
class TestGoogleDeployment(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = dict(PATH=os.environ['PATH'], HOME=tmp.name, CHECKPOINT_DISABLE='1',
                        GOOGLE_OAUTH_ACCESS_TOKEN='offline', HTTPS_PROXY='http://127.0.0.1:1',
                        GCE_METADATA_HOST='127.0.0.1:1')
        self.config = dict(zone='us-central1-a', subnetwork='us-central1', managerMachineType='e2-medium',
                           composeLocation='https://example.invalid/compose.yml', seuronImage='seuron:test',
                           airflow=dict(remoteWorkspaceFolder='gs://example/workspace', fernetKey='test',
                                        secretKey='test', jwtSecretKey='test'))

    def plan(self, workers, legacy=False, error=None):
        config = dict(self.config, workerInstanceGroups=workers)
        if legacy:
            config = dict(resources=[dict(type='deployment.py', properties=config)])
        path = self.root / 'config.yaml'
        path.write_text(yaml.safe_dump(config))
        plan = self.root / 'plan'
        result = subprocess.run([
            'terraform', 'plan', '-refresh=false', '-lock=false', '-input=false', '-no-color',
            f'-state={self.root}/terraform.tfstate', f'-out={plan}', '-var=project=seuron-offline',
            '-var=deployment=demo', f'-var=config_file={path}',
        ], env=self.env, cwd=MODULE, capture_output=True, text=True)
        if error:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
            return
        self.assertEqual(result.returncode, 0, result.stderr)
        data = json.loads(subprocess.check_output(['terraform', 'show', '-json', plan], env=self.env, cwd=MODULE))
        return data['planned_values']['root_module']['resources']

    def parse_metadata(self, resources):
        metadata = next(r['values']['metadata'] for r in resources if r['name'] == 'manager')
        modules = {name: MagicMock() for name in ('airflow', 'airflow.utils', 'airflow.models',
                                                 'common.google_api', 'param_default', 'docker')}
        modules['common.google_api'].get_instance_metadata.return_value = {
            'items': [{'key': k, 'value': v} for k, v in metadata.items()]}
        with patch.dict(sys.modules, modules), patch.dict(os.environ, VENDOR='Local'):
            init = runpy.run_path(str(MODULE.parents[1] / 'pipeline' / 'init_pipeline.py'))
            return init['parse_metadata']()

    def test_airflow_sizes_survive_pool_changes(self):
        second = dict(GPU, groupId='p100', gpuWorkerAcceleratorType='nvidia-tesla-p100',
                      sizeLimit=5, concurrency=1)
        west = dict(GPU, zone='us-west1-b', subnetwork='us-west1')
        east = dict(GPU, zone='us-east1-b', subnetwork='us-east1')
        before = self.plan([GPU, second, west, east])
        groups = [r for r in before if r['type'] == MIG]
        self.assertEqual(len(groups), 4)
        sizes = {}
        instances = []
        for size, group in enumerate(groups, start=1):
            values = group['values']
            self.assertEqual(values['target_size'], 0)
            self.assertNotIn('update_policy', values)
            sizes[values['name']] = size
            values['target_size'] = size
            values['id'] = f"projects/seuron-offline/zones/{values['zone']}/instanceGroupManagers/{values['name']}"
            values['version'][0]['instance_template'] = 'projects/seuron-offline/global/instanceTemplates/old'
            instances.append(dict(index_key=group['index'], schema_version=group['schema_version'], attributes=values))
        state = dict(version=4, resources=[dict(mode='managed', type=MIG, name='worker',
                                               provider='provider["registry.terraform.io/hashicorp/google"]',
                                               instances=instances)])
        (self.root / 'terraform.tfstate').write_text(json.dumps(state))

        after = self.plan([second, dict(GPU, groupId='extra'), GPU, east])
        prefix = 'demo-gpu-spot-us-central1-a'
        east_name = 'demo-gpu-spot-us-east1-b'
        names = [prefix + '-p100', prefix + '-extra', prefix, east_name]
        actual = {r['values']['name']: r['values']['target_size'] for r in after if r['type'] == MIG}
        self.assertEqual(actual, {prefix: sizes[prefix], prefix + '-p100': sizes[prefix + '-p100'],
                                  east_name: sizes[east_name], prefix + '-extra': 0})
        groups = self.parse_metadata(after)['cluster-info']['gpu']
        self.assertEqual([g['name'] for g in groups], names)
        self.assertEqual([(g['max_size'], g['concurrency']) for g in groups],
                         [(5, 1), (8, 2), (8, 2), (8, 2)])
        templates = {r['index']: r['values'] for r in after if r['type'] == 'google_compute_instance_template'}
        self.assertEqual(templates[names[0]]['guest_accelerator'][0]['type'], 'nvidia-tesla-p100')
        self.assertIn('-c 1 -q gpu', templates[names[0]]['metadata']['startup-script'])
        self.assertIn('-c 2 -q gpu', templates[prefix]['metadata']['startup-script'])
        east_before, east_after = [next(r['values']['ip_cidr_range'] for r in resources
                                       if r['type'] == 'google_compute_subnetwork' and r['index'] == 'us-east1')
                                   for resources in (before, after)]
        self.assertEqual(east_before, east_after)

    def test_legacy_config_initializes_services_and_layer_queues(self):
        self.config['nfsServer'] = dict(zone='us-east1-b', subnetwork='us-east1',
                                        machineType='n2d-highmem-16', pdSSDSizeGB=500)
        self.config['easysegWorker'] = dict(zone='us-central1-c', subnetwork='us-central1',
                                            machineType='n1-standard-8')
        layers = [dict(layer=5, concurrency=4), dict(layer=6, concurrency=2)]
        workers = [dict(GPU, type='deepem-gpu', gpuWorkerAcceleratorCount=2),
                   dict(type='composite', zone='us-central1-b', subnetwork='us-central1',
                        machineType='c3-standard-60-lssd', sizeLimit=3, workerConcurrencies=layers),
                   dict(type='atomic', zone='us-central1-a', subnetwork='us-central1',
                        machineType='n4d-standard-32', sizeLimit=2)]
        resources = self.plan(workers, legacy=True)
        metadata = self.parse_metadata(resources)
        self.assertEqual(metadata['easyseg-worker']['zone'], 'us-central1-c')
        self.assertEqual(metadata['nfs-server']['hostname'],
                         'demo-nfs-server.us-east1-b.c.seuron-offline.internal')
        groups = metadata['cluster-info']
        self.assertEqual(groups['deepem-gpu'][0]['gpuWorkerAcceleratorCount'], 2)
        self.assertEqual(groups['composite'][0]['workerConcurrencies'], layers)
        for resource in resources:
            script = resource['values'].get('metadata', {}).get('startup-script')
            if script:
                subprocess.run(['bash', '-n'], input=script, text=True, check=True)
        templates = {r['values']['labels']['vmrole']: r['values']
                     for r in resources if r['type'] == 'google_compute_instance_template'}
        self.assertEqual(templates['composite']['disk'][0]['disk_type'], 'pd-balanced')
        self.assertEqual(templates['atomic']['disk'][0]['disk_type'], 'hyperdisk-balanced')
        self.assertIsNone(templates['composite']['scheduling'][0]['instance_termination_action'])
        self.assertEqual(templates['deepem-gpu']['scheduling'][0]['instance_termination_action'], 'STOP')
        self.assertIn('-c 4 -q composite_5', templates['composite']['metadata']['startup-script'])
        self.assertIn('-c 2 -q composite_6', templates['composite']['metadata']['startup-script'])

    def test_manager_only(self):
        resources = self.plan([])
        manager = next(r['values'] for r in resources if r['name'] == 'manager')
        self.assertEqual(manager['metadata']['redeploy'], 'false')
        self.assertEqual(self.parse_metadata(resources), {'cluster-info': {}})
        self.assertFalse(any(r['type'] == MIG or r['name'] in ('nfs_server', 'easyseg_worker')
                             for r in resources))

    def test_duplicate_and_overlong_pool_ids_fail(self):
        self.plan([GPU, dict(GPU, machineType='n1-standard-16')], error='Duplicate worker group')
        self.plan([dict(GPU, groupId='x' * 50)], error='63 characters')
