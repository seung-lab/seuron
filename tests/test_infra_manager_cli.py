from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


MODULE = Path(__file__).resolve().parents[1] / 'cloud' / 'google'


class TestInfraManagerCLI(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = dict(PATH=tmp.name, TMPDIR=tmp.name)
        for cmd in ('cp', 'dirname', 'mkdir', 'mktemp', 'rm'):
            (self.root / cmd).symlink_to(shutil.which(cmd))
        stub = self.root / 'gcloud'
        stub.write_text('''#!/bin/bash
set -eu
printf '%s\\t' "$@" >> calls
echo >> calls
if [[ $1 == projects ]]; then
    echo 123456789012
    exit "${LOOKUP_STATUS:-0}"
fi
for arg in "$@"; do
    case "$arg" in
        --local-source=*) cp -r "${arg#*=}" staged ;;
    esac
done
exit "${STATUS:-0}"
''')
        stub.chmod(0o700)

    def invoke(self, *args, status=0):
        calls = self.root / 'calls'
        calls.write_text('')
        result = subprocess.run([MODULE / 'deploy_gcloud.sh', *args], cwd=self.root, env=self.env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, status, result.stderr)
        return [line.rstrip().split('\t') for line in calls.read_text().splitlines()]

    def test_default_compute_account_and_config(self):
        lookup, apply = self.invoke('demo-project', 'example')
        self.assertEqual(lookup, ['projects', 'describe', 'demo-project', '--format=value(projectNumber)'])
        self.assertEqual(apply[:4], ['infra-manager', 'deployments', 'apply',
                                     'projects/demo-project/locations/us-central1/deployments/example'])
        self.assertIn('--project=demo-project', apply)
        self.assertIn('--service-account=projects/demo-project/serviceAccounts/'
                      '123456789012-compute@developer.gserviceaccount.com', apply)
        self.assertEqual((self.root / 'staged/config.yaml').read_bytes(),
                         (MODULE / 'cloud-deployment.yaml').read_bytes())

    def test_override_and_upload_cleanup_on_failure(self):
        config = self.root / 'my deployment.yaml'
        config.write_text('slack: {botToken: private-test-value}\n')
        self.env.update(INFRA_MANAGER_LOCATION='us-east1', INFRA_MANAGER_SERVICE_ACCOUNT='runner@example.invalid',
                        STATUS='17')
        apply, = self.invoke('demo-project', 'example', config.name, status=17)
        self.assertEqual(apply[3], 'projects/demo-project/locations/us-east1/deployments/example')
        self.assertIn('--service-account=projects/demo-project/serviceAccounts/runner@example.invalid', apply)
        self.assertIn('--input-values=project=demo-project,deployment=example,config_file=config.yaml', apply)
        self.assertNotIn('private-test-value', ' '.join(apply))
        source = next(a.split('=', 1)[1] for a in apply if a.startswith('--local-source='))
        self.assertFalse(Path(source).exists())
        stage = self.root / 'staged'
        self.assertEqual(list(stage.rglob('*.yaml')), [stage / 'config.yaml'])
        self.assertEqual((stage / 'config.yaml').read_bytes(), config.read_bytes())
        for path in ('workers.tf', 'scripts/install_docker.sh', 'templates/manager_startup.sh.tftpl'):
            self.assertTrue((stage / path).is_file())

    def test_delete_uses_remote_state_only(self):
        self.env['INFRA_MANAGER_LOCATION'] = 'us-east1'
        delete, = self.invoke('--destroy', 'demo-project', 'example')
        self.assertEqual(delete, ['infra-manager', 'deployments', 'delete',
                                  'projects/demo-project/locations/us-east1/deployments/example',
                                  '--project=demo-project'])
        self.assertFalse((self.root / 'staged').exists())

    def test_missing_config_or_failed_lookup_stops_before_apply(self):
        self.assertEqual(self.invoke('demo-project', 'example', 'missing.yaml', status=1), [])
        self.env['LOOKUP_STATUS'] = '17'
        lookup, = self.invoke('demo-project', 'example', status=17)
        self.assertEqual(lookup[:2], ['projects', 'describe'])
