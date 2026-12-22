#!/usr/bin/env python3
"""Check the prepared formula and all three supported platform URLs."""
import argparse
from pathlib import Path
import subprocess
parser=argparse.ArgumentParser()
parser.add_argument('directory',type=Path)
parser.add_argument('--formula-name',default='tpf')
args=parser.parse_args()
formulae=list(args.directory.rglob(f'{args.formula_name}.rb'))
if len(formulae)!=1: raise SystemExit(f'Expected exactly one prepared Homebrew formula for {args.formula_name}')
formula=formulae[0];source=formula.read_text()
subprocess.run(['ruby','-c',str(formula)],check=True)
for platform in ('osx-aarch_64','linux-x86_64','linux-aarch_64'):
    if platform not in source: raise SystemExit('Missing Homebrew platform: '+platform)
if 'sha256' not in source or 'bin.install' not in source: raise SystemExit('Formula must verify and install native binaries')
if 'openjdk' in source: raise SystemExit('Native Homebrew installation must not require Java')
if args.formula_name == 'tpf-nightly':
    if 'class TpfNightly < Formula' not in source: raise SystemExit('Nightly formula must define class TpfNightly < Formula')
    if 'conflicts_with "tpf"' not in source: raise SystemExit('Nightly formula must declare conflicts_with "tpf"')
    if '/releases/download/latest/' not in source: raise SystemExit('Nightly formula must reference the latest prerelease tag')
print(formula)
