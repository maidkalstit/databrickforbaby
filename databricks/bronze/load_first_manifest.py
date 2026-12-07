# Databricks notebook source
from datetime import date, datetime, timezone
import hashlib
import json
from pathlib import Path
import re

from pyspark.sql import functions as F

ROOT = Path("/Volumes/workspace/daily_papers_dev/daily_papers_landing")

TABLE = "workspace.daily_papers_dev.daily_papers_bronze"

dbutils.widgets.text("manifest_key", "")
dbutils.widgets.text("manifest_sha256", "")

MANIFEST_KEY = dbutils.widgets.get("manifest_key").strip()
MANIFEST_SHA = dbutils.widgets.get("manifest_sha256").strip().lower()

if not re.fullmatch(
    r"ready/\d{4}-\d{2}-\d{2}/(?:06-00|12-00|21-00)/manifest\.json",
    MANIFEST_KEY,
):
    raise ValueError("manifest_key is required and must identify a ready manifest")

if not re.fullmatch(r"[0-9a-f]{64}", MANIFEST_SHA):
    raise ValueError("manifest_sha256 is required and must contain 64 hexadecimal digits")

def array_payloads(text):
    decoder = json.JSONDecoder()
    whitespace = re.compile(r"[ \t\r\n]*")
    index = whitespace.match(text).end()
    if text[index:index + 1] != "[":
        raise ValueError("Raw file must contain a JSON array")

    index = whitespace.match(text, index + 1).end()
    if text[index:index + 1] != "]":
        while True:
            _, end = decoder.raw_decode(text, index)
            yield text[index:end]
            index = whitespace.match(text, end).end()
            if text[index:index + 1] != ",":
                break
            index = whitespace.match(text, index + 1).end()

    if text[index:index + 1] != "]" or whitespace.match(text, index + 1).end() != len(text):
        raise ValueError("Invalid end of the JSON array")

def utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

manifest_path = ROOT / MANIFEST_KEY
original = manifest_path.read_bytes()
if hashlib.sha256(original).hexdigest() != MANIFEST_SHA:
    raise ValueError("Ready manifest SHA-256 mismatch")

manifest = json.loads(original)
manifest_id = manifest["manifest_id"]
ingested_at = datetime.now(timezone.utc)
expected = {}
frames = []

for name in ("metadata", "stats"):
    source = manifest["sources"][name]
    raw_path = ROOT / source["object_key"]
    raw = raw_path.read_bytes()
    if len(raw) != source["bytes"] or hashlib.sha256(raw).hexdigest() != source["sha256"]:
        raise ValueError(f"Raw bytes/checksum mismatch: {raw_path}")

    records = list(enumerate(array_payloads(raw.decode("utf-8-sig"))))
    if not records:
        raise ValueError(f"Empty source in the pinned Bronze case: {name}")
    expected[(name, source["object_key"], source["sha256"], MANIFEST_SHA)] = len(records)
    if name == "metadata":
        first_metadata_payload = records[0][1]
    print(f"Raw verified and parsed: {name}, {len(records)} rows, {source['sha256']}")

    frame = spark.createDataFrame(records, "record_index LONG, payload_json STRING")
    frames.append(frame.withColumns({
        "manifest_id": F.lit(manifest_id),
        "manifest_key": F.lit(MANIFEST_KEY),
        "manifest_sha256": F.lit(MANIFEST_SHA),
        "manifest_volume_path": F.lit(str(manifest_path)),
        "observation_date": F.lit(date.fromisoformat(manifest["observation_date"])),
        "observation_slot": F.lit(manifest["observation_slot"]),
        "cutoff_at": F.lit(utc(manifest["cutoff_at"])),
        "source_name": F.lit(name),
        "source_repo": F.lit(source["repo"]),
        "source_sha": F.lit(source["source_sha"]),
        "source_revision_at": F.lit(utc(source["source_revision_at"])),
        "raw_bucket": F.lit(manifest["bucket"]),
        "raw_key": F.lit(source["object_key"]),
        "raw_sha256": F.lit(source["sha256"]),
        "raw_bytes": F.lit(source["bytes"]).cast("long"),
        "raw_volume_path": F.lit(str(raw_path)),
        "ingested_at": F.lit(ingested_at),
    }))

# COMMAND ----------
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE} (
      record_index BIGINT,
      payload_json STRING,
      manifest_id STRING,
      manifest_key STRING,
      manifest_sha256 STRING,
      manifest_volume_path STRING,
      observation_date DATE,
      observation_slot STRING,
      cutoff_at TIMESTAMP,
      source_name STRING,
      source_repo STRING,
      source_sha STRING,
      source_revision_at TIMESTAMP,
      raw_bucket STRING,
      raw_key STRING,
      raw_sha256 STRING,
      raw_bytes BIGINT,
      raw_volume_path STRING,
      ingested_at TIMESTAMP
    ) USING DELTA
""").collect()

frames[0].unionByName(frames[1]).createOrReplaceTempView("daily_papers_m05_input")
metrics = spark.sql(f"""
    MERGE INTO {TABLE} AS target
    USING daily_papers_m05_input AS incoming
    ON target.manifest_id = incoming.manifest_id
      AND target.source_name = incoming.source_name
      AND target.record_index = incoming.record_index
    WHEN NOT MATCHED THEN INSERT *
""").collect()
print("Delta MERGE completed:", metrics)

# COMMAND ----------
batch = spark.table(TABLE).where(F.col("manifest_id") == manifest_id)
checks = batch.groupBy("source_name", "raw_key", "raw_sha256", "manifest_sha256").agg(
    F.count("*").alias("rows"),
    F.countDistinct("record_index").alias("distinct_indices"),
    F.min("record_index").alias("first_index"),
    F.max("record_index").alias("last_index"),
).collect()

observed = {}
for row in checks:
    key = (row.source_name, row.raw_key, row.raw_sha256, row.manifest_sha256)
    observed[key] = row.rows
    if (row.distinct_indices, row.first_index, row.last_index) != (row.rows, 0, row.rows - 1):
        raise ValueError(f"Missing or repeated Bronze index: {row.source_name}")
    print("Bronze reconciled:", row.asDict())

if observed != expected:
    raise ValueError(f"Bronze counts or lineage differ: {observed}")

sample = batch.where("source_name = 'metadata' AND record_index = 0").first()
metadata = manifest["sources"]["metadata"]
if (
    sample is None
    or sample.payload_json != first_metadata_payload
    or sample.source_repo != metadata["repo"]
    or sample.source_sha != metadata["source_sha"]
    or sample.raw_bucket != manifest["bucket"]
    or sample.raw_key != metadata["object_key"]
    or sample.raw_sha256 != metadata["sha256"]
    or sample.manifest_key != MANIFEST_KEY
    or sample.manifest_sha256 != MANIFEST_SHA
):
    raise ValueError("Bronze sample does not match the verified manifest/raw payload")

print(json.dumps({
    "manifest_id": sample.manifest_id,
    "manifest_s3": f"s3://{sample.raw_bucket}/{sample.manifest_key}",
    "manifest_sha256": sample.manifest_sha256,
    "source_repo": sample.source_repo,
    "source_sha": sample.source_sha,
    "raw_s3": f"s3://{sample.raw_bucket}/{sample.raw_key}",
    "raw_sha256": sample.raw_sha256,
    "record_index": sample.record_index,
    "arxiv_id": json.loads(sample.payload_json).get("arxiv_id"),
    "payload_matches_raw": True,
}))

dbutils.jobs.taskValues.set(key="observation_date", value=manifest["observation_date"])
dbutils.jobs.taskValues.set(key="observation_slot", value=manifest["observation_slot"])