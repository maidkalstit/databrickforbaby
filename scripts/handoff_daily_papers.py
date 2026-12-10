import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
from datetime import date
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit


ROOT = "/Volumes/workspace/daily_papers_dev/daily_papers_landing"
SOURCE_REPOS = {
    "metadata": "hysts-bot-data/daily-papers",
    "stats": "hysts-bot-data/daily-papers-stats",
}


def download(bucket, key, target):
    subprocess.run([
        'aws', 's3api', 'get-object', '--no-cli-pager',
        '--bucket', bucket, '--key', key, str(target),
    ], check=True, stdout=subprocess.DEVNULL)
    return target.read_bytes()


def verify(payload, size, digest, label):
    if len(payload) != size or hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError(f'Bytes or SHA-256 mismatch: {label}')


def files_api(method, endpoint, payload=None):
    host = urlsplit(os.environ["DATABRICKS_HOST"].strip().rstrip("/"))
    token = os.environ["DATABRICKS_TOKEN"].strip()
    if host.scheme != "https" or not host.hostname or host.path or not token:
        raise ValueError("Check Databricks host and token in GitHub Actions")

    connection = http.client.HTTPSConnection(host.hostname, host.port, timeout=120)
    try:
        headers = {'Authorization': f'Bearer {token}'}
        if payload is not None:
            headers['Content-Type'] = 'application/octet-stream'
        connection.request(method, f'/api/2.0/fs/{endpoint}', payload, headers)
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()

def transfer(key, payload, digest):
    path = f'{ROOT}/{key}'
    endpoint = f'files{path}'
    status, saved = files_api('GET', endpoint)
    if status == 200:
        action = 'reused'
    elif status == 404:
        directory = path.rsplit('/', 1)[0]
        mkdir_status, _ = files_api('PUT', f'directories{directory}/')
        if mkdir_status != 204:
            raise RuntimeError(f'Create directory returned {mkdir_status}: {directory}')
        put_status, _ = files_api('PUT', f'{endpoint}?overwrite=false', payload)
        if put_status not in (204, 409):
            raise RuntimeError(f'PUT returned {put_status}: {path}')
        action = 'uploaded' if put_status == 204 else 'reused after conflict'
        status, saved = files_api('GET', endpoint)
    else:
        raise RuntimeError(f'GET returned {status}: {path}')
    if status != 200:
        raise RuntimeError(f'Verification GET returned {status}: {path}')
    verify(saved, len(payload), digest, path)
    print(f'{action}: {len(saved)} bytes, SHA-256 {digest}, {path}')


def landing_manifest(key):
    status, payload = files_api("GET", f"files{ROOT}/{key}")
    if status == 404:
        return None
    if status != 200:
        raise RuntimeError(f"Databricks manifest GET returned {status}: {key}")
    return payload


def manifest_sources(bucket, manifest_key, original):
    key_parts = re.fullmatch(r"ready/(\d{4}-\d{2}-\d{2})/(06-00|12-00|21-00)/manifest\.json", manifest_key)
    if key_parts is None:
        raise ValueError("Check manifest key")
    observation_day, path_slot = key_parts.groups()
    date.fromisoformat(observation_day)
    observation_slot = path_slot.replace("-", ":")
    manifest = json.loads(original)
    if manifest["bucket"] != bucket or manifest["schema_version"] != 1:
        raise ValueError("Unexpected manifest bucket or schema version")
    if (manifest["observation_date"], manifest["observation_slot"]) != (observation_day, observation_slot):
        raise ValueError("Manifest day or slot differs from its S3 key")
    for name, repo in SOURCE_REPOS.items():
        source = manifest["sources"][name]
        digest = source["sha256"]
        if (source["repo"] != repo or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or source["object_key"] != f"raw/snapshots/sha256/{digest}/data.json"):
            raise ValueError(f"Unexpected raw source or key: {name}")
        yield name, source


def copy_manifest(bucket, manifest_key, original, manifest_sha):
    if hashlib.sha256(original).hexdigest() != manifest_sha:
        raise ValueError("Unexpected S3 manifest SHA-256")

    with TemporaryDirectory() as directory:
        work = Path(directory)
        verified = []
        for name, source in manifest_sources(bucket, manifest_key, original):
            key = source["object_key"]
            digest = source["sha256"]
            raw = download(bucket, key, work / f"{name}.json")
            verify(raw, source["bytes"], digest, key)
            verified.append((key, raw, digest))

        for key, raw, digest in verified:
            transfer(key, raw, digest)
        transfer(manifest_key, original, manifest_sha)

    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as summary:
        summary.write(f"Ready: `{ROOT}/{manifest_key}`\n\n")
        summary.write(f"Manifest SHA-256: `{manifest_sha}`\n\n")
        summary.write(f"Raw copies verified: {len(verified)}\n")


def main():
    bucket = os.environ["RAW_BUCKET"].strip()
    key = os.environ["MANIFEST_KEY"].strip()
    digest = os.environ["MANIFEST_SHA256"].strip().lower()
    if not re.fullmatch(r"ready/\d{4}-\d{2}-\d{2}/(06-00|12-00|21-00)/manifest\.json", key):
        raise ValueError("Check manifest key")
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("Check manifest SHA-256")
    with TemporaryDirectory() as directory:
        original = download(bucket, key, Path(directory) / "manifest.json")
    copy_manifest(bucket, key, original, digest)


if __name__ == "__main__":
    main()
