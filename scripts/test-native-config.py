#!/usr/bin/env python3
"""Regression gates for native artifact validation and publication authority."""
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
import json
import os
import shutil
import subprocess
ROOT=Path(__file__).resolve().parents[1]

def load(name):
    spec=importlib.util.spec_from_file_location(name,ROOT/'scripts'/f'{name}.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module

class NativePolicyTest(unittest.TestCase):
    def test_preinstalled_linux_homebrew_off_path_is_reused(self):
        for linked in (True,False):
            with self.subTest(linked=linked), tempfile.TemporaryDirectory() as directory:
                root=Path(directory);prefix=root/'linuxbrew';tools=root/'tools';tools.mkdir()
                brew=prefix/'Homebrew/bin/brew';brew.parent.mkdir(parents=True)
                brew.write_text("#!/bin/sh\nprintf 'Homebrew fixture\\n'\n");brew.chmod(0o755)
                if linked:
                    (prefix/'bin').mkdir();(prefix/'bin/brew').symlink_to(brew)
                uname=tools/'uname';uname.write_text("#!/bin/sh\nprintf 'Linux\\n'\n");uname.chmod(0o755)
                for command in ('mkdir','ln'):
                    (tools/command).symlink_to(shutil.which(command))
                script=root/'setup.sh'
                script.write_text((ROOT/'scripts/setup-homebrew.sh').read_text().replace(
                    'prefix=/home/linuxbrew/.linuxbrew','prefix='+str(prefix)))
                path_file=root/'github-path'
                env={**os.environ,'PATH':str(tools),'GITHUB_PATH':str(path_file)}
                for attempt in range(2):
                    result=subprocess.run([shutil.which('sh'),str(script)],env=env,text=True,capture_output=True)
                    self.assertEqual(0,result.returncode,result.stderr)
                    self.assertEqual('Homebrew fixture\n',result.stdout)
                self.assertEqual([str(prefix/'bin')]*2,path_file.read_text().splitlines())
                self.assertTrue((prefix/'bin/brew').is_file())

    def test_toolchain_is_pinned_for_exactly_supported_architectures(self):
        setup=load('setup-mandrel')
        self.assertEqual('25.0.4.1-Final',setup.VERSION)
        self.assertEqual({('Darwin','arm64'),('Linux','x86_64'),('Linux','aarch64')},set(setup.CHECKSUMS))
        self.assertTrue(all(len(value[1])==64 for value in setup.CHECKSUMS.values()))

    def test_unverified_binaries_cannot_be_packaged(self):
        package=load('package-native')
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory);report=path/'report.json';report.write_text(json.dumps(dict(passed=False,version='tpf 1.2.3')))
            with self.assertRaisesRegex(ValueError,'conformance'):
                package.package(path/'missing',path,'1.2.3','a'*40,'osx-aarch_64',report)

    def test_release_tags_must_match_non_snapshot_source(self):
        identity=load('check-native-release')
        with patch.object(identity.ET,'parse',return_value=ET.ElementTree(ET.fromstring('<project xmlns="http://maven.apache.org/POM/4.0.0"><version>1.2.3-SNAPSHOT</version></project>'))), patch.object(identity.subprocess,'check_output',return_value='a'*40):
            with self.assertRaisesRegex(ValueError,'non-SNAPSHOT'): identity.identity('v1.2.3')

    def test_latest_requires_current_main_snapshot(self):
        gate=load('check-native-release')
        for version,main,tag,allowed in (
            ('1.2.3-SNAPSHOT','a'*40,'',True),
            ('1.2.3-SNAPSHOT','b'*40,'',False),
            ('1.2.3','a'*40,'',False),
            ('1.2.3-SNAPSHOT','a'*40,'v1.2.3-SNAPSHOT',False)):
            with self.subTest(version=version,main=main,tag=tag):
                pom=ET.ElementTree(ET.fromstring('<project xmlns="http://maven.apache.org/POM/4.0.0"><version>'+version+'</version></project>'))
                with patch.object(gate.ET,'parse',return_value=pom), patch.object(gate.subprocess,'check_output',side_effect=['a'*40,main+' refs/heads/main']):
                    if allowed:
                        self.assertEqual((version,'a'*40),gate.identity(latest=True))
                    else:
                        with self.assertRaises(ValueError): gate.identity(tag,latest=True)

    def test_latest_archives_have_no_tap_credentials_and_keep_all_gates(self):
        workflow=(ROOT/'.github/workflows/native-distribution.yml').read_text()
        latest=workflow.split('\n  publish-latest:\n')[1].split('\n  publish-latest-homebrew:')[0]
        self.assertIn("github.ref == 'refs/heads/main'",latest)
        self.assertIn("github.repository == 'The-Pipeline-Framework/pipelineframework-cli'",latest)
        self.assertIn("(github.event_name == 'schedule' || github.event_name == 'workflow_dispatch')",latest)
        self.assertIn("- cron: '47 20 * * *'",workflow)
        self.assertIn("endsWith(needs.identity.outputs.version, '-SNAPSHOT')",latest)
        self.assertIn('needs: [identity, build, prepare, install-candidate]',latest)
        self.assertIn('wait-native-compatibility.py',latest)
        self.assertIn('--latest --artifacts target/distributions',latest)
        self.assertIn('JRELEASER_TAG_NAME: latest',latest)
        self.assertNotIn('secrets.',latest)
        self.assertNotIn('tap-token',latest)
        self.assertIn("--tag latest --revision '${{ needs.identity.outputs.revision }}' --published",workflow)

    def test_nightly_homebrew_publication_is_separate_scoped_and_gated(self):
        workflow=(ROOT/'.github/workflows/native-distribution.yml').read_text()
        nightly=workflow.split('\n  publish-latest-homebrew:\n')[1].split('\n  install-latest:')[0]
        self.assertIn('needs: [identity, publish-latest]',nightly)
        self.assertIn("github.ref == 'refs/heads/main'",nightly)
        self.assertIn("github.repository == 'The-Pipeline-Framework/pipelineframework-cli'",nightly)
        self.assertIn("(github.event_name == 'schedule' || github.event_name == 'workflow_dispatch')",nightly)
        self.assertIn("endsWith(needs.identity.outputs.version, '-SNAPSHOT')",nightly)
        self.assertIn('wait-native-compatibility.py',nightly)
        self.assertIn('--latest --artifacts target/distributions',nightly)
        self.assertIn("--build-number '${{ github.run_number }}'",nightly)
        self.assertIn('repositories: homebrew-tap',nightly)
        self.assertIn('permission-contents: write',nightly)
        self.assertIn('publish-homebrew-nightly.py',nightly)
        self.assertIn('      contents: read\n',nightly)
        self.assertNotIn('      contents: write',nightly)
        install_latest=workflow.split('\n  install-latest:\n')[1].split('\n  install-candidate:')[0]
        self.assertIn('needs: [identity, publish-latest, publish-latest-homebrew]',install_latest)
        self.assertIn("if: always() && needs.publish-latest.result == 'success'",install_latest)
        self.assertIn("if: needs.publish-latest-homebrew.result == 'success'",install_latest)
        self.assertIn('--published --homebrew --formula-name tpf-nightly',install_latest)
        self.assertNotIn('macos-15',workflow)
        self.assertIn('runner: macos-26',workflow)
        build_job=workflow.split('\n  build:\n')[1].split('\n  prepare:')[0]
        self.assertIn("if: runner.os == 'macOS'",build_job)
        self.assertIn('--homebrew --single-platform --formula-name tpf\n',build_job)
        self.assertIn('--homebrew --single-platform --formula-name tpf-nightly\n',build_job)
        install_candidate=workflow.split('\n  install-candidate:\n')[1].split('\n  install-published:')[0]
        self.assertNotIn('macos-26',install_candidate)
        self.assertIn('runner: ubuntu-24.04\n',install_candidate)
        self.assertIn('runner: ubuntu-24.04-arm\n',install_candidate)
        install_published=workflow.split('\n  install-published:\n')[1]
        self.assertIn('runner: macos-26',install_published)

    def test_single_platform_formula_renders_valid_ruby_for_stable_and_nightly(self):
        installer=load('test-native-installation')
        for formula_name,version,expected_class in (
            ('tpf','27.1.1-SNAPSHOT','class Tpf < Formula'),
            ('tpf-nightly','27.1.1-SNAPSHOT','class TpfNightly < Formula'),
            ('tpf','27.1.1','class Tpf < Formula'),
        ):
            with self.subTest(formula_name=formula_name,version=version), tempfile.TemporaryDirectory() as directory:
                source=installer.render_single_platform_formula(
                    formula_name,version,'file:///tmp/tpf.zip','0'*64)
                self.assertIn(expected_class,source)
                self.assertIn(f'assert_match "{version}", output',source)
                self.assertNotIn('openjdk',source)
                if formula_name == 'tpf-nightly':
                    self.assertIn('conflicts_with "tpf"',source)
                else:
                    self.assertNotIn('conflicts_with',source)
                formula=Path(directory)/f'{formula_name}.rb'
                formula.write_text(source)
                result=subprocess.run(['ruby','-c',str(formula)],text=True,capture_output=True)
                self.assertEqual(0,result.returncode,result.stderr)

    def test_render_homebrew_nightly_validates_and_generates_ruby_formula(self):
        render=load('render-homebrew-nightly')
        revision='a'*40
        with tempfile.TemporaryDirectory() as directory:
            artifacts=Path(directory)
            for index,platform in enumerate(('osx-aarch_64','linux-x86_64','linux-aarch_64')):
                sha=f'{index:064x}'
                meta=dict(
                    version='27.1.1-SNAPSHOT',
                    revision=revision,
                    platform=platform,
                    sha256=sha,
                    conformance=dict(passed=True,version='tpf 27.1.1-SNAPSHOT'),
                )
                (artifacts/f'tpf-27.1.1-SNAPSHOT-{platform}.json').write_text(json.dumps(meta))
            formula,formula_version,resolved_rev=render.render_formula(
                artifacts,build_number=142,version='27.1.1-SNAPSHOT')
            self.assertEqual('27.1.1-nightly.142.aaaaaaa',formula_version)
            self.assertEqual(revision,resolved_rev)
            self.assertIn('class TpfNightly < Formula',formula)
            self.assertIn('conflicts_with "tpf"',formula)
            self.assertIn('/releases/download/latest/tpf-27.1.1-SNAPSHOT-osx-aarch_64.zip',formula)
            self.assertIn('assert_match "27.1.1-SNAPSHOT", output',formula)
            # Rebuilt nightly of the same commit gets a higher build number so brew upgrade triggers.
            _,next_version,_=render.render_formula(artifacts,build_number=143,version='27.1.1-SNAPSHOT')
            self.assertEqual('27.1.1-nightly.143.aaaaaaa',next_version)
            out=artifacts/'out/tpf-nightly.rb';out.parent.mkdir();out.write_text(formula)
            result=subprocess.run(
                [shutil.which('python3'),str(ROOT/'scripts/check-homebrew.py'),str(out.parent),'--formula-name','tpf-nightly'],
                text=True,capture_output=True)
            self.assertEqual(0,result.returncode,result.stderr)

    def test_render_homebrew_nightly_rejects_non_snapshot_or_mismatched_revisions(self):
        render=load('render-homebrew-nightly')
        with tempfile.TemporaryDirectory() as directory:
            artifacts=Path(directory)
            with self.assertRaisesRegex(ValueError,'-SNAPSHOT'):
                render.render_formula(artifacts,build_number=142,version='27.1.1')
            with self.assertRaisesRegex(ValueError,'positive integer'):
                render.render_formula(artifacts,build_number=0,version='27.1.1-SNAPSHOT')
            for idx,platform in enumerate(('osx-aarch_64','linux-x86_64','linux-aarch_64')):
                rev=('a'*40) if idx < 2 else ('b'*40)
                meta=dict(
                    version='27.1.1-SNAPSHOT',revision=rev,platform=platform,sha256='0'*64,
                    conformance=dict(passed=True,version='tpf 27.1.1-SNAPSHOT'))
                (artifacts/f'tpf-27.1.1-SNAPSHOT-{platform}.json').write_text(json.dumps(meta))
            with self.assertRaisesRegex(ValueError,'one source revision'):
                render.render_formula(artifacts,build_number=142,version='27.1.1-SNAPSHOT')

    def test_publish_homebrew_nightly_is_path_locked_monotonic_and_idempotent(self):
        import base64
        import urllib.error
        publisher=load('publish-homebrew-nightly')
        self.assertEqual('Formula/tpf-nightly.rb',publisher.TARGET_PATH)
        valid_formula=(
            'class TpfNightly < Formula\n'
            '  version "27.1.1-nightly.142.aaaaaaa"\n'
            '  conflicts_with "tpf", because: "both install a tpf binary"\n'
            '  url "https://github.com/The-Pipeline-Framework/pipelineframework-cli/releases/download/latest/tpf-27.1.1-SNAPSHOT-osx-aarch_64.zip"\n'
            'end\n'
        )
        higher_formula=valid_formula.replace('27.1.1-nightly.142.aaaaaaa','27.1.1-nightly.143.aaaaaaa')
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'tpf-nightly.rb'
            path.write_text('class Tpf < Formula\n  version "27.1.1"\nend\n')
            with self.assertRaisesRegex(ValueError,'TpfNightly'):
                publisher.publish_formula(path,'tok')

            path.write_text(valid_formula)
            encoded=base64.b64encode(valid_formula.encode()).decode()
            with patch.object(publisher,'_api_request',return_value={'sha':'oldsha','content':encoded}) as api:
                action,sha=publisher.publish_formula(path,'tok')
                self.assertEqual(('unchanged','oldsha'), (action,sha))
                self.assertEqual(1,api.call_count)

            with patch.object(publisher,'_api_request',return_value={
                'sha':'highsha',
                'content':base64.b64encode(higher_formula.encode()).decode(),
            }):
                with self.assertRaisesRegex(ValueError,'downgrade'):
                    publisher.publish_formula(path,'tok')

            with patch.object(publisher,'_api_request',side_effect=[
                urllib.error.HTTPError('url',404,'Not Found',{},None),
                {'commit':{'sha':'newcommit'}},
            ]) as api:
                action,sha=publisher.publish_formula(path,'tok')
                self.assertEqual(('created','newcommit'), (action,sha))
                self.assertEqual('PUT',api.call_args_list[1].kwargs['method'])
                self.assertTrue(api.call_args_list[1].args[0].endswith('/contents/Formula/tpf-nightly.rb'))
                self.assertNotIn('sha',api.call_args_list[1].kwargs['body'])

            path.write_text(higher_formula)
            with patch.object(publisher,'_api_request',side_effect=[
                {'sha':'prevsha','content':encoded},
                {'commit':{'sha':'updcommit'}},
            ]) as api:
                action,sha=publisher.publish_formula(path,'tok')
                self.assertEqual(('updated','updcommit'), (action,sha))
                self.assertEqual('prevsha',api.call_args_list[1].kwargs['body']['sha'])

    def test_publication_credentials_are_separate_from_builds(self):
        workflow=(ROOT/'.github/workflows/native-distribution.yml').read_text()
        build,publish=workflow.split('\n  publish:\n')
        self.assertNotIn('secrets.',build);self.assertNotIn('contents: write',build)
        self.assertIn('needs: [identity, build, prepare, install-candidate]',publish)
        self.assertIn('repositories: homebrew-tap',publish)
        self.assertIn('permission-contents: write',publish)
        self.assertIn('wait-native-compatibility.py',publish)
        self.assertNotIn('TPF_CLI_PUBLISH',workflow)
        self.assertIn("startsWith(github.ref, 'refs/tags/v')",publish)
        self.assertIn('scripts/test-polyglot-native-sigkill.py --executable tpf-cli/target/tpf',build)

    def test_compatibility_success_cannot_override_failed_owner_verification(self):
        gate=load('wait-native-compatibility')
        coordinator=json.dumps({'statuses':[{'context':'tpf/system-tests','state':'success'}]}).encode()
        runs=json.dumps([{'workflow_runs':[dict(id=42,run_number=1,run_attempt=2,
            path='.github/workflows/ci.yml',head_sha='a'*40)]}]).encode()
        owner=json.dumps([{'jobs':[{'name':'verify','status':'completed','conclusion':'failure'}]}]).encode()
        with patch('subprocess.check_output',side_effect=[coordinator,runs,owner]) as api:
            with self.assertRaisesRegex(SystemExit,'Owner verification rejected'):
                gate.wait('a'*40)
            self.assertIn('/attempts/2/jobs?per_page=100',api.call_args.args[0][-1])

    def test_only_expected_workflow_and_revision_can_satisfy_owner_gate(self):
        gate=load('wait-native-compatibility')
        runs=[{'workflow_runs':[
            dict(id=1,run_number=1,run_attempt=1,path='.github/workflows/other.yml',head_sha='a'*40),
            dict(id=2,run_number=2,run_attempt=1,path='.github/workflows/ci.yml',head_sha='b'*40)]}]
        with patch('subprocess.check_output',return_value=json.dumps(runs).encode()) as api:
            self.assertFalse(gate.owner_verification('a'*40))
            self.assertEqual(1,api.call_count)

    def test_latest_workflow_attempt_and_paginated_verify_job_are_used(self):
        gate=load('wait-native-compatibility')
        runs=[{'workflow_runs':[dict(id=20,run_number=2,run_attempt=3,
            path='.github/workflows/ci.yml',head_sha='a'*40)]},
            {'workflow_runs':[dict(id=10,run_number=1,run_attempt=1,
            path='.github/workflows/ci.yml',head_sha='a'*40)]}]
        jobs=[{'jobs':[dict(name='other',status='completed',conclusion='success')]},
              {'jobs':[dict(name='verify',status='completed',conclusion='success')]}]
        with patch('subprocess.check_output',side_effect=[json.dumps(runs).encode(),json.dumps(jobs).encode()]) as api:
            self.assertTrue(gate.owner_verification('a'*40))
            self.assertIn('/runs/20/attempts/3/jobs?per_page=100',api.call_args.args[0][-1])
            for call in api.call_args_list:
                self.assertIn('--paginate',call.args[0])

if __name__=='__main__': unittest.main()
