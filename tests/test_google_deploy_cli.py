from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


MODULE = Path(__file__).resolve().parents[1] / 'cloud' / 'google'


class TestGoogleDeployCLI(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.env = dict(HOME=tmp.name, PATH=tmp.name)
        for cmd in ('dirname', 'mkdir'):
            (self.root / cmd).symlink_to(shutil.which(cmd))
        stub = self.root / 'terraform'
        stub.write_text('''#!/bin/bash
set -eu
printf '%s\\t' "${GOOGLE_OAUTH_ACCESS_TOKEN:-}" "$@" >> calls
echo >> calls
if [[ $2 == "${FAIL:-none}" ]]; then exit 17; fi
if [[ $2 == apply ]]; then echo '{}' > "${3#-state=}"; fi
''')
        stub.chmod(0o700)

    def invoke(self, *args, script='deploy.sh', status=0):
        calls = self.root / 'calls'
        calls.write_text('')
        result = subprocess.run([MODULE / script, *args], cwd=self.root, env=self.env,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, status, result.stderr)
        return [line.rstrip().split('\t') for line in calls.read_text().splitlines()]

    def test_apply_update_and_destroy_share_local_state(self):
        config = self.root / 'my deployment.yaml'
        config.write_text('slack: {botToken: private-test-value}\n')
        state = self.root / '.local/state/seuron/demo-project/example/terraform.tfstate'
        init = ['', f'-chdir={MODULE}', 'init', '-input=false']
        args = [f'-state={state}', '-var=project=demo-project', '-var=deployment=example',
                f'-var=config_file={config}']
        apply = ['', f'-chdir={MODULE}', 'apply', *args]
        self.assertEqual(self.invoke('demo-project', 'example', config.name), [init, apply])
        self.assertEqual(state.stat().st_mode & 0o077, 0)
        self.assertEqual(self.invoke('demo-project', 'example'), [init, apply])
        self.assertEqual(self.invoke('demo-project', 'example', script='delete_deployment.sh'),
                         [init, ['', f'-chdir={MODULE}', 'destroy', *args]])

    def test_isolate_projects_and_deployments(self):
        self.env['XDG_STATE_HOME'] = str(self.root / 'state directory')
        for project, name in [('demo-project', 'a'), ('demo-project', 'b'), ('other-project', 'a')]:
            _, apply = self.invoke(project, name)
            self.assertIn(f'-state={self.root}/state directory/seuron/{project}/{name}/terraform.tfstate', apply)
            self.assertIn(f'-var=config_file={MODULE}/cloud-deployment.yaml', apply)

    def test_missing_inputs_and_state_stop_before_terraform(self):
        self.assertEqual(self.invoke(status=2), [])
        self.assertEqual(self.invoke('demo-project', '../other', status=2), [])
        self.assertEqual(self.invoke('demo-project', 'example', 'missing.yaml', status=1), [])
        self.assertEqual(self.invoke('demo-project', 'example', script='delete_deployment.sh', status=1), [])

    def test_init_failure_stops_before_apply(self):
        self.env['FAIL'] = 'init'
        self.assertEqual(self.invoke('demo-project', 'example', status=17),
                         [['', f'-chdir={MODULE}', 'init', '-input=false']])

    def test_gcloud_token_passed_unless_explicit_credentials_set(self):
        gcloud = self.root / 'gcloud'
        gcloud.write_text('#!/bin/bash\nset -eu\n[[ "$*" == "auth print-access-token" ]]\necho gcloud-token\n')
        gcloud.chmod(0o700)
        init, apply = self.invoke('demo-project', 'example')
        self.assertEqual((init[0], apply[0]), ('gcloud-token', 'gcloud-token'))

        self.env['GOOGLE_APPLICATION_CREDENTIALS'] = '/tmp/key.json'
        init, apply = self.invoke('demo-project', 'example')
        self.assertEqual((init[0], apply[0]), ('', ''))
