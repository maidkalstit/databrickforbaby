import base64
from datetime import date, datetime, time, timedelta, timezone
import hashlib
from itertools import count
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from urllib.request import urlopen

from handoff_daily_papers import SOURCE_REPOS, copy_manifest, landing_manifest


HUB = "https://huggingface.co"
VIETNAM = timezone(timedelta(hours=7))
SLOTS = ("06:00", "12:00", "21:00")
RECOVERY_WINDOW = timedelta(hours=24)


def read_json(url):
    with urlopen(url, timeout=45) as response:
        return json.load(response)


def cutoff_at(day, slot):
    if slot not in SLOTS:
        raise ValueError(f"Unsupported observation slot: {slot}")
    return datetime.combine(day, time.fromisoformat(slot), VIETNAM).astimezone(timezone.utc)


def due_observations(current):
    today = current.astimezone(VIETNAM).date()
    for day in (today - timedelta(days=1), today):
        for slot in SLOTS:
            cutoff = cutoff_at(day, slot)
            if current - RECOVERY_WINDOW < cutoff <= current:
                yield day, slot


def manifest_key(day, slot):
    return f"ready/{day}/{slot.replace(':', '-')}/manifest.json"


def read_saved_manifest(bucket, key, target, allow_missing=False):
    result = aws(bucket, "get-object", key, target)
    if result.returncode:
        try:
            code = json.loads(result.stderr).get("Code")
        except json.JSONDecodeError:
            code = None
        if allow_missing and code in ("NoSuchKey", "NotFound", "AccessDenied"):
            # This role has no ListBucket. AccessDenied does not establish absence.
            print(f"S3 manifest GET {code}: {key}; trying conditional ingest", flush=True)
            return None
        raise RuntimeError(f"GET {key}: {result.stderr.strip()}")
    return target.read_bytes()


def select_revision(repo, cutoff):
    commits = f"{HUB}/api/datasets/{repo}/commits"
    anchor = read_json(f"{commits}/main?limit=1")[0]["id"]
    seen = set()
    for page in count():
        rows = read_json(f"{commits}/{anchor}?p={page}&limit=100")
        page_ids = {row["id"] for row in rows}
        if not page_ids - seen:
            raise ValueError(f"No revision before {cutoff.isoformat()}: {repo}")
        seen.update(page_ids)
        for row in rows:
            if datetime.fromisoformat(row["date"]) <= cutoff:
                return row["id"], utc_time(row["date"])


def fetch_source(repo, cutoff, target):
    revision, revision_at = select_revision(repo, cutoff)
    entries = read_json(f"{HUB}/api/datasets/{repo}/tree/{revision}")
    entry = next(row for row in entries if row["type"] == "file" and row["path"] == "data.json")
    lfs = entry.get("lfs")
    size = (lfs or entry)["size"]
    origin_digest = hashlib.sha256() if lfs else hashlib.sha1(f"blob {size}\0".encode())
    digest = hashlib.sha256()
    url = f"{HUB}/datasets/{repo}/resolve/{revision}/data.json"
    with urlopen(url, timeout=120) as response, target.open("wb") as output:
        while chunk := response.read(1024 * 1024):
            output.write(chunk)
            origin_digest.update(chunk)
            digest.update(chunk)
    if target.stat().st_size != size or origin_digest.hexdigest() != (lfs or entry)["oid"]:
        raise ValueError(f"Hugging Face size or content ID mismatch: {repo}@{revision}")
    digest_hex = digest.hexdigest()
    return {
        "repo": repo,
        "source_sha": revision,
        "source_revision_at": revision_at,
        "object_key": f"raw/snapshots/sha256/{digest_hex}/data.json",
        "bytes": size,
        "sha256": digest_hex,
    }


def aws(bucket, action, key, *args):
    return subprocess.run(
        ["aws", "s3api", action, "--bucket", bucket, "--key", key,
         "--output", "json", "--cli-error-format", "json", *map(str, args)],
        capture_output=True, text=True, timeout=120,
    )


def download(bucket, key, target):
    result = aws(bucket, "get-object", key, target)
    if result.returncode:
        raise RuntimeError(f"GET {key}: {result.stderr.strip()}")
    return json.loads(result.stdout)


def utc_time(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() != timedelta(0):
        raise ValueError(f"Expected a UTC timestamp: {value}")
    return parsed.isoformat(timespec="seconds").replace("+00:00", "Z")


def now():
    return utc_time(datetime.now(timezone.utc).isoformat())


def validate_publication(audit, source_names):
    utc_time(audit["manifest_built_at"])
    if not re.fullmatch(r"[0-9a-f]{40}", audit["code_sha"]):
        raise ValueError("Invalid code SHA")
    for field in ("run_id", "attempt"):
        if not re.fullmatch(r"[1-9][0-9]*", audit[field]):
            raise ValueError(f"Invalid publication {field}")
    if set(audit["source_checks"]) != set(source_names):
        raise ValueError("Missing or unexpected source checks")
    for check in audit["source_checks"].values():
        utc_time(check["checked_at"])
        utc_time(check["raw_last_modified_at"])


def verify_file(source, path):
    with path.open("rb") as raw:
        digest = hashlib.file_digest(raw, "sha256").hexdigest()
    if path.stat().st_size != source["bytes"] or digest != source["sha256"]:
        raise ValueError(f"Raw bytes/checksum mismatch: {source['object_key']}")


def verify_raw(bucket, source, target):
    meta = download(bucket, source["object_key"], target)
    verify_file(source, target)
    return {
        "checked_at": now(),
        "raw_last_modified_at": utc_time(meta["LastModified"]),
    }


def encode(value):
    return json.dumps(value, sort_keys=True, indent=2).encode("utf-8") + b"\n"


def conditional_put(bucket, key, path, *args):
    result = aws(bucket, "put-object", key, "--body", path,
                 "--content-type", "application/json", "--if-none-match", "*", *args)
    if result.returncode == 0:
        return "created", 200
    try:
        error = json.loads(result.stderr)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"PUT {key}: {result.stderr.strip()}") from exc
    if error.get("Code") == "PreconditionFailed":
        return "reused", 412
    raise RuntimeError(f"PUT {key}: {result.stderr.strip()}")


def store_source(bucket, name, source, local, work):
    checksum = base64.b64encode(bytes.fromhex(source["sha256"])).decode("ascii")
    action, _ = conditional_put(
        bucket, source["object_key"], local, "--checksum-sha256", checksum,
    )
    audit = verify_raw(bucket, source, work / f"{name}.stored.json")
    print(f"RAW {action} {name} {source['source_sha']} checked_at={audit['checked_at']}", flush=True)
    return audit


def publish_manifest(bucket, core, checks, work):
    sources = core["sources"]
    audit = {
        "manifest_built_at": now(),
        "code_sha": os.environ["GITHUB_SHA"],
        "run_id": os.environ["GITHUB_RUN_ID"],
        "attempt": os.environ["GITHUB_RUN_ATTEMPT"],
        "source_checks": checks,
        "writer": "schedule" if os.environ.get("GITHUB_EVENT_NAME") == "schedule" else "backfill",
    }
    validate_publication(audit, sources)
    key = manifest_key(core["observation_date"], core["observation_slot"])

    candidate = work / "candidate.json"
    payload = encode({**core, "publication": audit})
    candidate.write_bytes(payload)
    action, _ = conditional_put(bucket, key, candidate)

    saved = work / "saved.json"
    metadata = download(bucket, key, saved)
    saved_bytes = saved.read_bytes()
    document = json.loads(saved_bytes)
    validate_publication(document.pop("publication"), sources)
    if document != core or (action == "created" and saved_bytes != payload):
        raise ValueError(f"Manifest conflict at {key}")
    digest = hashlib.sha256(saved_bytes).hexdigest()
    return action, key, digest, utc_time(metadata["LastModified"]), saved_bytes


def ingest_observation(bucket, day, slot):
    cutoff = cutoff_at(day, slot)
    if cutoff > datetime.now(timezone.utc):
        raise ValueError("Observation cutoff is in the future")

    with TemporaryDirectory(prefix="daily-papers-ingest-") as directory:
        work = Path(directory)
        sources, checks = {}, {}
        for name, repo in SOURCE_REPOS.items():
            raw = work / f"{name}.source.json"
            sources[name] = fetch_source(repo, cutoff, raw)
            checks[name] = store_source(bucket, name, sources[name], raw, work)
        core = {
            "schema_version": 1,
            "observation_date": day.isoformat(),
            "observation_slot": slot,
            "cutoff_at": utc_time(cutoff.isoformat()),
            "bucket": bucket,
            "manifest_id": "/".join((day.isoformat(), slot, *(source["source_sha"] for source in sources.values()))),
            "sources": sources,
        }
        action, key, digest, ready_at, original = publish_manifest(bucket, core, checks, work)
    summary = f"READY {action} {key} SHA-256 {digest} cutoff_at={core['cutoff_at']} ready_at={ready_at}"
    print(summary, flush=True)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as output:
        output.write(f"{summary}\n")

    return key, digest, original


def reconcile(bucket, current):
    with TemporaryDirectory(prefix="daily-papers-reconcile-") as directory:
        target = Path(directory) / "manifest.json"
        for day, slot in due_observations(current):
            key = manifest_key(day, slot)
            landed = landing_manifest(key)
            saved = read_saved_manifest(bucket, key, target, allow_missing=landed is None)
            if landed is not None:
                if landed != saved:
                    raise ValueError(f"S3 and Databricks manifest differ: {key}")
                print(f"HANDOFF_PRESENT {key} sha256={hashlib.sha256(saved).hexdigest()}", flush=True)
                continue

            if saved is None:
                _, digest, saved = ingest_observation(bucket, day, slot)
            else:
                document = json.loads(saved)
                validate_publication(document["publication"], SOURCE_REPOS)
                if document["cutoff_at"] != utc_time(cutoff_at(day, slot).isoformat()):
                    raise ValueError(f"Unexpected cutoff: {key}")
                digest = hashlib.sha256(saved).hexdigest()
                print(f"READY reused {key} SHA-256 {digest}", flush=True)
            copy_manifest(bucket, key, saved, digest)


def main():
    bucket = os.environ["RAW_BUCKET"].strip()
    if not bucket:
        raise ValueError("Set the raw bucket before ingest")
    if os.environ.get("GITHUB_EVENT_NAME") == "schedule":
        reconcile(bucket, datetime.now(timezone.utc))
        return

    day = date.fromisoformat(os.environ["OBSERVATION_DATE"])
    key, digest, _ = ingest_observation(bucket, day, os.environ["OBSERVATION_SLOT"])
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        output.write(f"manifest_key={key}\nmanifest_sha256={digest}\n")


if __name__ == "__main__":
    main()
