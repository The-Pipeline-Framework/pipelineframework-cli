#!/usr/bin/env python3
"""Publish Formula/tpf-nightly.rb to The-Pipeline-Framework/homebrew-tap via GitHub Contents API."""
import argparse
import base64
import json
import os
from pathlib import Path
import re
import urllib.error
import urllib.request

TAP_REPOSITORY = "The-Pipeline-Framework/homebrew-tap"
TAP_BRANCH = "main"
TARGET_PATH = "Formula/tpf-nightly.rb"
API_BASE = "https://api.github.com"
NIGHTLY_VERSION = re.compile(r'^\s*version "((\d+)\.(\d+)\.(\d+)-nightly\.([1-9]\d*)\.[0-9a-f]{7})"\s*$', re.MULTILINE)


def parse_nightly_version(source):
    match = NIGHTLY_VERSION.search(source)
    if not match:
        return None
    full = match.group(1)
    sort_key = (int(match.group(2)), int(match.group(3)), int(match.group(4)), int(match.group(5)))
    return full, sort_key


def validate_nightly_formula(source):
    if "class TpfNightly < Formula" not in source:
        raise ValueError("Refusing to publish: formula must define class TpfNightly < Formula")
    if 'conflicts_with "tpf"' not in source:
        raise ValueError('Refusing to publish: nightly formula must declare conflicts_with "tpf"')
    if "/releases/download/latest/" not in source:
        raise ValueError("Refusing to publish: nightly formula must reference the latest prerelease tag")
    parsed = parse_nightly_version(source)
    if not parsed:
        raise ValueError("Refusing to publish: nightly formula must declare a monotonic nightly version")
    return parsed


def _api_request(url, token, method="GET", body=None):
    if not url.startswith("https://"):
        raise ValueError("GitHub API requests must use https://")
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "pipelineframework-cli-nightly-homebrew",
    }
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def _http_error_detail(error):
    try:
        raw = error.read().decode("utf-8", errors="replace")
        parsed = json.loads(raw)
        message = parsed.get("message")
        if isinstance(message, str) and message.strip():
            return f" ({message.strip()[:200]})"
    except Exception:
        pass
    return ""


def publish_formula(formula_path, token, api_base=API_BASE):
    if not token or not token.strip():
        raise ValueError("HOMEBREW_TAP_TOKEN must be set")
    source = Path(formula_path).read_text(encoding="utf-8")
    formula_version, new_key = validate_nightly_formula(source)
    encoded = base64.b64encode(source.encode("utf-8")).decode("ascii")

    endpoint = f"{api_base}/repos/{TAP_REPOSITORY}/contents/{TARGET_PATH}"
    existing_sha = None
    try:
        current = _api_request(f"{endpoint}?ref={TAP_BRANCH}", token, method="GET")
        current_content = base64.b64decode(current.get("content", "")).decode("utf-8")
        if current_content == source:
            print(f"{TARGET_PATH} already up to date at {formula_version}")
            return "unchanged", current.get("sha")
        existing_parsed = parse_nightly_version(current_content)
        if existing_parsed and new_key < existing_parsed[1]:
            raise ValueError(
                f"Refusing to downgrade {TARGET_PATH} from {existing_parsed[0]} to {formula_version}"
            )
        existing_sha = current["sha"]
    except urllib.error.HTTPError as error:
        code = error.code
        detail = _http_error_detail(error)
        error.close()
        if code != 404:
            raise SystemExit(f"Failed to read {TARGET_PATH} from {TAP_REPOSITORY}: HTTP {code}{detail}") from error

    payload = {
        "message": f"Update tpf-nightly to {formula_version}",
        "content": encoded,
        "branch": TAP_BRANCH,
    }
    if existing_sha is not None:
        payload["sha"] = existing_sha

    try:
        result = _api_request(endpoint, token, method="PUT", body=payload)
    except urllib.error.HTTPError as error:
        code = error.code
        detail = _http_error_detail(error)
        error.close()
        raise SystemExit(f"Failed to update {TARGET_PATH} in {TAP_REPOSITORY}: HTTP {code}{detail}") from error

    commit_sha = (result.get("commit") or {}).get("sha", "")
    action = "updated" if existing_sha is not None else "created"
    print(f"{action} {TARGET_PATH} at {formula_version} ({commit_sha})")
    return action, commit_sha


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--formula", type=Path, required=True)
    args = parser.parse_args()
    token = os.environ.get("HOMEBREW_TAP_TOKEN", "")
    publish_formula(args.formula, token)


if __name__ == "__main__":
    main()
