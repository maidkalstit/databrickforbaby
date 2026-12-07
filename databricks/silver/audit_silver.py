# Databricks notebook source
from collections import defaultdict
from datetime import date
import json
import re

from pyspark.sql import functions as F

SCHEMA = "workspace.daily_papers_dev"
FIRST_MANIFEST = "19d6afd4a91b35345cd75ba3e2576312db2af80aaa5d8527dff13f3f40f33f48"
SOURCES = {"metadata": ("papers", "metadata_source_sha"), "stats": ("paper_stats_snapshot", "stats_source_sha")}
ARXIV_ID = re.compile(r"[0-9]{2}(?:0[1-9]|1[0-2])\.[0-9]{4,5}")
ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
MAX_BIGINT = 2**63 - 1
LINEAGE = ("manifest_id", "manifest_key", "raw_bucket", "raw_key", "raw_sha256", "record_index")
AUDIT_SCHEMA = """
    manifest_sha256 STRING, source_name STRING, source_sha STRING, bronze_rows BIGINT,
    kept BIGINT, duplicates BIGINT, quarantined BIGINT, conflicts BIGINT,
    optional_missing BIGINT, optional_invalid BIGINT, silver_rows BIGINT,
    silver_missing BIGINT, silver_unexpected BIGINT, silver_duplicate_keys BIGINT,
    status STRING
"""
ISSUE_SCHEMA = """
    manifest_sha256 STRING, source_name STRING, source_sha STRING, record_index BIGINT,
    arxiv_id STRING, disposition STRING, reason STRING, payload_json STRING,
    manifest_id STRING, manifest_key STRING, raw_bucket STRING, raw_key STRING, raw_sha256 STRING
"""


def valid_count(value):
    return type(value) is int and 0 <= value <= MAX_BIGINT


def read_payload(source, text):
    try:
        payload = json.loads(text)
    except (TypeError, json.JSONDecodeError):
        return None, None, "invalid_payload"
    if not isinstance(payload, dict):
        return None, None, "invalid_payload"
    arxiv_id = payload.get("arxiv_id")
    if not isinstance(arxiv_id, str) or not ARXIV_ID.fullmatch(arxiv_id):
        return None, None, "invalid_arxiv_id"
    if source == "metadata":
        listed = payload.get("date")
        if not isinstance(listed, str) or not ISO_DATE.fullmatch(listed):
            return arxiv_id, None, "invalid_listed_date"
        try:
            date.fromisoformat(listed)
        except ValueError:
            return arxiv_id, None, "invalid_listed_date"
    elif not valid_count(payload.get("upvotes")):
        return arxiv_id, None, "invalid_upvotes"
    return arxiv_id, payload, None


def inspect_source(manifest_sha, source, source_sha, rows, silver):
    identity = dict(manifest_sha256=manifest_sha, source_name=source, source_sha=source_sha)
    issues = []
    groups = defaultdict(list)
    kept = set()
    saved = {row["arxiv_id"]: row for row in silver}
    counts = dict(
        bronze_rows=len(rows), kept=0, duplicates=0, quarantined=0, conflicts=0,
        optional_missing=0, optional_invalid=0,
    )

    def record(row, arxiv_id, disposition, reason):
        issues.append(dict(
            **identity,
            **{column: row[column] for column in LINEAGE},
            arxiv_id=arxiv_id, disposition=disposition, reason=reason, payload_json=row["payload_json"],
        ))

    for row in rows:
        arxiv_id, payload, reason = read_payload(source, row["payload_json"])
        if reason:
            record(row, arxiv_id, "quarantine", reason)
            counts["quarantined"] += 1
        else:
            groups[arxiv_id].append((row, payload))

    for arxiv_id, group in groups.items():
        ordered = sorted(group, key=lambda item: item[0]["record_index"])
        if len({row["payload_json"] for row, _ in ordered}) > 1:
            for row, _ in ordered:
                record(row, arxiv_id, "quarantine", "conflicting_duplicate")
            counts["conflicts"] += 1
            counts["quarantined"] += len(ordered)
            continue

        winner, payload = ordered[0]
        kept.add(arxiv_id)
        counts["kept"] += 1
        for row, _ in ordered[1:]:
            record(row, arxiv_id, "duplicate", "duplicate_identical")
            counts["duplicates"] += 1

        if source == "stats":
            value = payload.get("num_comments")
            missing = value is None
            invalid = not missing and not valid_count(value)
            reason = "invalid_num_comments"
        else:
            value = payload.get("github")
            missing = value is None or (isinstance(value, str) and not value.strip())
            invalid = not missing and arxiv_id in saved and not saved[arxiv_id]["has_github"]
            reason = "invalid_github"
        if missing:
            counts["optional_missing"] += 1
        elif invalid:
            counts["optional_invalid"] += 1
            record(winner, arxiv_id, "warning", reason)

    if counts["bronze_rows"] != counts["kept"] + counts["duplicates"] + counts["quarantined"]:
        raise ValueError(f"Input count reconciliation failed for {source}")
    missing_keys = len(kept - saved.keys())
    unexpected_keys = len(saved.keys() - kept)
    duplicate_keys = len(silver) - len(saved)
    blocked = not kept or any((counts["conflicts"], missing_keys, unexpected_keys, duplicate_keys))
    summary = dict(
        **identity, **counts, silver_rows=len(silver), silver_missing=missing_keys,
        silver_unexpected=unexpected_keys, silver_duplicate_keys=duplicate_keys,
        status="blocked" if blocked else "pass",
    )
    return summary, issues


def fixture_inputs(mode):
    a = mode == "fixture-a"
    ids = ("2305.03048", "2305.03043", "2305.05432", "2611.03850")
    good_url = "https://github.com/ZrrSkywalker/Personalize-SAM"
    github = (None if a else good_url, "", "https://github.com/google-research-datasets/wit/blob/main/wikiweb2m.md")
    metadata = [
        dict(arxiv_id=arxiv_id, date=day, github=url)
        for arxiv_id, day, url in zip(ids, ("2023-05-05", "2023-05-05", "2023-05-06"), github)
    ]
    stats = [dict(arxiv_id=arxiv_id, upvotes=upvotes) for arxiv_id, upvotes in zip(ids, (10, 5, 7, 0))]
    if not a:
        stats = [
            dict(arxiv_id=arxiv_id, upvotes=upvotes, num_comments=comments)
            for arxiv_id, upvotes, comments in zip(ids, (13, 5, 8, 0), (0, 0, 1, 2))
        ]
        stats += [stats[0].copy(), dict(arxiv_id="2311.00001", upvotes=-1, num_comments=0)]
    return (
        {"metadata": metadata, "stats": stats},
        {
            "metadata": [dict(arxiv_id=p["arxiv_id"], has_github=bool(p["github"])) for p in metadata],
            "stats": [dict(arxiv_id=arxiv_id) for arxiv_id in ids],
        },
    )


# COMMAND ----------
dbutils.widgets.dropdown("mode", "dev", ["dev", "fixture-a", "fixture-b"])
dbutils.widgets.text("manifest_sha256", FIRST_MANIFEST)
mode = dbutils.widgets.get("mode")
if mode not in {"dev", "fixture-a", "fixture-b"}:
    raise ValueError("Invalid audit mode")

fixture = mode != "dev"
suffix = "_fixture" if fixture else ""
audit_table = f"{SCHEMA}.silver_quality_audit{suffix}"
issues_table = f"{SCHEMA}.silver_quality_issues{suffix}"
if fixture:
    raw_fixtures, silver_fixtures = fixture_inputs(mode)
    manifest_sha = ("a" if mode == "fixture-a" else "b") * 64
else:
    manifest_sha = dbutils.widgets.get("manifest_sha256").strip()
    if not re.fullmatch(r"[0-9a-f]{64}", manifest_sha):
        raise ValueError("Expected a lowercase SHA-256 manifest hash")
    batch = spark.table(f"{SCHEMA}.daily_papers_bronze").where(F.col("manifest_sha256") == manifest_sha)

summaries = []
issues = []
for source, (table, sha_column) in SOURCES.items():
    if fixture:
        sha_digit = {("fixture-a", "metadata"): "1", ("fixture-b", "metadata"): "2",
                     ("fixture-a", "stats"): "3", ("fixture-b", "stats"): "4"}
        source_sha = sha_digit[(mode, source)] * 40
        rows = [
            dict(record_index=index, payload_json=json.dumps(payload), manifest_id=mode,
                 manifest_key=f"fixtures/{mode}", raw_bucket="fixture",
                 raw_key=f"fixtures/{source}/{mode}.json", raw_sha256=None)
            for index, payload in enumerate(raw_fixtures[source])
        ]
        silver = silver_fixtures[source]
    else:
        rows = batch.where(F.col("source_name") == source).select("source_sha", "payload_json", *LINEAGE).collect()
        revisions = {row.source_sha for row in rows}
        hashes = {row.raw_sha256 for row in rows}
        if len(revisions) != 1 or None in revisions or len(hashes) != 1 or None in hashes:
            raise ValueError(f"Expected one source SHA and raw hash for {source}")
        source_sha = next(iter(revisions))
        indices = {row.record_index for row in rows}
        if None in indices or len(indices) != len(rows):
            raise ValueError(f"Duplicate or missing record_index in {source}")
        cols = ["arxiv_id", "has_github"] if source == "metadata" else ["arxiv_id"]
        silver = spark.table(f"{SCHEMA}.{table}").where(F.col(sha_column) == source_sha).select(*cols).collect()

    summary, source_issues = inspect_source(manifest_sha, source, source_sha, rows, silver)
    summaries.append(summary)
    issues.extend(source_issues)
    print("DQ summary:", summary)

# COMMAND ----------
spark.sql(f"CREATE TABLE IF NOT EXISTS {issues_table} ({ISSUE_SCHEMA}) USING DELTA").collect()
spark.createDataFrame(issues, ISSUE_SCHEMA).createOrReplaceTempView("daily_papers_dq_issues")
print("DQ issues MERGE:", spark.sql(f"""
    MERGE INTO {issues_table} AS target
    USING daily_papers_dq_issues AS incoming
    ON target.manifest_sha256 = incoming.manifest_sha256
      AND target.source_name = incoming.source_name AND target.record_index = incoming.record_index
    WHEN NOT MATCHED THEN INSERT *
""").collect())

spark.sql(f"CREATE TABLE IF NOT EXISTS {audit_table} ({AUDIT_SCHEMA}) USING DELTA").collect()
spark.createDataFrame(summaries, AUDIT_SCHEMA).createOrReplaceTempView("daily_papers_dq_summary")
spark.sql(f"""
    MERGE INTO {audit_table} AS target
    USING daily_papers_dq_summary AS incoming
    ON target.manifest_sha256 = incoming.manifest_sha256 AND target.source_name = incoming.source_name
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""").collect()

if any(summary["status"] == "blocked" for summary in summaries):
    raise RuntimeError(f"Silver quality gate blocked manifest {manifest_sha}")