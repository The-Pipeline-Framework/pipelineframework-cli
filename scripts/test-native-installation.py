#!/usr/bin/env python3
"""Verify extracted or Homebrew-installed binaries against native conformance."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.request
import zipfile

parser=argparse.ArgumentParser();parser.add_argument('--platform',required=True);parser.add_argument('--version',required=True)
parser.add_argument('--published',action='store_true');parser.add_argument('--homebrew',action='store_true')
parser.add_argument('--revision');parser.add_argument('--tag');parser.add_argument('--formula',type=Path)
parser.add_argument('--formula-name',default='tpf');args=parser.parse_args()
root=Path(__file__).resolve().parents[1]
formula_name=args.formula_name
with tempfile.TemporaryDirectory(prefix='tpf install ') as directory:
    work=Path(directory).resolve();name=f'tpf-{args.version}-{args.platform}'
    archive=work/(name+'.zip')
    if args.published:
        base=f"https://github.com/The-Pipeline-Framework/pipelineframework-cli/releases/download/{args.tag or 'v'+args.version}/"
        urllib.request.urlretrieve(base+archive.name,archive)
        metadata=json.loads(urllib.request.urlopen(base+name+'.json').read())
    else:
        source=root/'target/distributions'/archive.name
        archive.write_bytes(source.read_bytes());metadata=json.loads(source.with_suffix('.json').read_text())
    if metadata['version'] != args.version or metadata['platform'] != args.platform: raise SystemExit('Downloaded archive identity mismatch')
    if args.revision and metadata['revision'] != args.revision: raise SystemExit('Downloaded archive revision mismatch')
    if hashlib.sha256(archive.read_bytes()).hexdigest()!=metadata['sha256']: raise SystemExit('Downloaded archive digest mismatch')
    with zipfile.ZipFile(archive) as source:
        for item in source.infolist():
            destination=work/item.filename
            if not destination.resolve().is_relative_to(work): raise SystemExit('Unsafe archive entry')
            source.extract(item,work);destination.chmod(item.external_attr>>16 & 0o777)
    executable=work/name/'bin/tpf'
    candidate_tap = False
    try:
        if args.homebrew:
            if args.published:
                subprocess.run(['brew','tap','The-Pipeline-Framework/tap'],check=True)
                subprocess.run(['brew','install',f'The-Pipeline-Framework/tap/{formula_name}'],check=True)
            else:
                # Formula generation checks all platforms; this runner downloads its candidate
                # using local file URLs, before public release URLs exist.
                tag=args.tag or ('v'+args.version)
                text=args.formula.read_text()
                for platform in ('osx-aarch_64','linux-x86_64','linux-aarch_64'):
                    remote=f'https://github.com/The-Pipeline-Framework/pipelineframework-cli/releases/download/{tag}/tpf-{args.version}-{platform}.zip'
                    if remote not in text:
                        raise SystemExit('Expected formula URL missing: '+remote)
                    local=(root/'target/distributions'/f'tpf-{args.version}-{platform}.zip').as_uri()
                    text=text.replace(remote,local)
                for installed in {formula_name,'tpf'}:
                    if subprocess.run(['brew','list','--versions',installed],capture_output=True).returncode == 0:
                        raise SystemExit(f'Candidate test requires a runner without an existing {installed} installation')
                # This disposable local formula needs no Git history or commit identity.
                subprocess.run(['brew','tap-new','--no-git','tpf-conformance/native'],check=True)
                candidate_tap = True
                tap=Path(subprocess.check_output(['brew','--repo','tpf-conformance/native'],text=True).strip())
                formula=tap/'Formula'/f'{formula_name}.rb';formula.write_text(text)
                subprocess.run(['brew','install',f'tpf-conformance/native/{formula_name}'],check=True)
            executable=Path(subprocess.check_output(['brew','--prefix',formula_name],text=True).strip())/'bin/tpf'
        if subprocess.check_output([str(executable),'--version'],text=True).strip()!=metadata['conformance']['version']:
            raise SystemExit('Installed CLI version mismatch')
        subprocess.run([sys.executable,str(root/'scripts/test-container-workflow.py'),'--executable',str(executable)],check=True)
        subprocess.run([sys.executable,str(root/'scripts/test-polyglot-native-sigkill.py'),'--executable',str(executable)],check=True)
        if args.homebrew: subprocess.run(['brew','test',formula_name],check=True)
    finally:
        if candidate_tap:
            subprocess.run(['brew','uninstall',formula_name],check=False)
            subprocess.run(['brew','untap','tpf-conformance/native'],check=True)
