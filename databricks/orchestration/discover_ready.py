# Databricks notebook source
import hashlib
import json
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F


SCHEMA = "workspace.daily_papers_dev"


def list_ready_manifests(landing_root):
    ready_dir = landing_root / "ready"
    if not ready_dir.is_dir():
        raise FileNotFoundError(f"Ready directory not found: {ready_dir}")

    slots = {"06-00": "06:00", "12-00": "12:00", "21-00": "21:00"}
    candidates = []
    for path in sorted(ready_dir.glob("*/*/manifest.json")):
        key = path.relative_to(landing_root).as_posix()
        _, day, slot_dir, _ = path.relative_to(landing_root).parts
        if day != date.fromisoformat(day).isoformat() or slot_dir not in slots:
            raise ValueError(f"Invalid ready manifest path: {key}")

        payload = path.read_bytes()
        manifest = json.loads(payload)
        if (
            manifest.get("schema_version") != 1
            or manifest.get("observation_date") != day
            or manifest.get("observation_slot") != slots[slot_dir]
        ):
            raise ValueError(f"Manifest metadata does not match ready path: {key}")

        candidates.append({
            "manifest_key": key,
            "manifest_sha256": hashlib.sha256(payload).hexdigest(),
            "observation_date": day,
            "observation_slot": slots[slot_dir],
        })
    return candidates


def read_active_cutoff():
    rows = spark.sql(f"""
        SELECT g.observation_date, g.observation_slot, g.end_manifest_sha256, g.status
        FROM {SCHEMA}.gold_active_build AS p
        LEFT JOIN {SCHEMA}.gold_builds AS g ON p.build_id = g.build_id
        WHERE p.feed = 'daily_papers'
        LIMIT 2
    """).collect()
    if len(rows) > 1:
        raise ValueError("Expected at most one active Gold build")
    if not rows:
        return None

    active = rows[0]
    if (
        active.status != "validated"
        or not active.observation_date
        or not active.observation_slot
        or not active.end_manifest_sha256
    ):
        raise ValueError("Active Gold build has missing or invalid registry data")
    return active


def read_published_shas(candidates):
    shas = [candidate["manifest_sha256"] for candidate in candidates]
    if not shas:
        return set()

    rows = (
        spark.table(f"{SCHEMA}.gold_publications")
        .select("end_manifest_sha256")
        .where(F.col("end_manifest_sha256").isin(shas))
        .distinct()
        .collect()
    )
    return {row.end_manifest_sha256 for row in rows}


def classify_ready(candidates, published_shas, active):
    active_cutoff = (
        (str(active.observation_date), active.observation_slot)
        if active is not None else None
    )
    classified = []
    for candidate in candidates:
        digest = candidate["manifest_sha256"]
        cutoff = (candidate["observation_date"], candidate["observation_slot"])
        if digest in published_shas:
            state = "published"
        elif active_cutoff is not None and cutoff < active_cutoff:
            state = "older_than_active"
        elif (
            active_cutoff is not None
            and cutoff == active_cutoff
            and digest != active.end_manifest_sha256
        ):
            state = "conflict_at_active_cutoff"
        else:
            state = "pending"
        classified.append({**candidate, "state": state})
    return classified


dbutils.widgets.text(
    "landing_root",
    "/Volumes/workspace/daily_papers_dev/daily_papers_landing",
)
landing_root = Path(dbutils.widgets.get("landing_root").strip())
candidates = list_ready_manifests(landing_root)
classified = classify_ready(candidates, read_published_shas(candidates), read_active_cutoff())
pending_manifests = [
    {
        "manifest_key": item["manifest_key"],
        "manifest_sha256": item["manifest_sha256"],
    }
    for item in classified
    if item["state"] == "pending"
]

dbutils.jobs.taskValues.set(key="pending_manifests", value=pending_manifests)

dbutils.jobs.taskValues.set(key="pending_count", value=len(pending_manifests))

print(f"ready_count={len(classified)}")
print(f"pending_count={len(pending_manifests)}")
for item in classified:
    print(json.dumps(item))