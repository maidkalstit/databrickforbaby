# Databricks notebook source
from collections import Counter
import json
import re

from pyspark.sql import functions as F

BRONZE = "workspace.daily_papers_dev.daily_papers_bronze"
PAPERS = "workspace.daily_papers_dev.papers"
TARGET = "workspace.daily_papers_dev.paper_stats_snapshot"
FIRST_MANIFEST = "19d6afd4a91b35345cd75ba3e2576312db2af80aaa5d8527dff13f3f40f33f48"
ARXIV_ID = re.compile(r"[0-9]{2}(?:0[1-9]|1[0-2])\.[0-9]{4,5}")
MAX_BIGINT = 2**63 - 1
LINEAGE = (
    "manifest_id", "manifest_key", "manifest_sha256", "raw_bucket",
    "raw_key", "raw_sha256", "record_index",
)
STATS_SCHEMA = """
    stats_source_sha STRING, arxiv_id STRING, upvotes BIGINT, num_comments BIGINT,
    source_revision_at TIMESTAMP, bronze_ingested_at TIMESTAMP,
    manifest_id STRING, manifest_key STRING, manifest_sha256 STRING,
    raw_bucket STRING, raw_key STRING, raw_sha256 STRING, record_index BIGINT
"""


def valid_count(value):
    return type(value) is int and 0 <= value <= MAX_BIGINT


def prepare_stats(rows):
    by_id = {}
    counts = Counter({
        "bronze_rows": 0, "valid_unique": 0, "duplicate_identical": 0,
        "invalid_payload": 0, "invalid_arxiv_id": 0, "invalid_upvotes": 0,
        "comments_missing_or_null": 0, "comments_invalid": 0, "comments_zero": 0,
    })
    for row in rows:
        counts["bronze_rows"] += 1
        payload_text = row["payload_json"]
        try:
            payload = json.loads(payload_text)
        except (TypeError, json.JSONDecodeError):
            counts["invalid_payload"] += 1
            continue
        if not isinstance(payload, dict):
            counts["invalid_payload"] += 1
            continue

        arxiv_id = payload.get("arxiv_id")
        if not isinstance(arxiv_id, str) or not ARXIV_ID.fullmatch(arxiv_id):
            counts["invalid_arxiv_id"] += 1
            continue
        upvotes = payload.get("upvotes")
        if not valid_count(upvotes):
            counts["invalid_upvotes"] += 1
            continue

        if arxiv_id in by_id:
            prior_text, _ = by_id[arxiv_id]
            if payload_text != prior_text:
                raise ValueError(f"Conflicting stats for arxiv_id {arxiv_id}")
            counts["duplicate_identical"] += 1
            continue

        comments = payload.get("num_comments")
        if comments is None:
            counts["comments_missing_or_null"] += 1
        elif not valid_count(comments):
            counts["comments_invalid"] += 1
            comments = None
        elif comments == 0:
            counts["comments_zero"] += 1

        by_id[arxiv_id] = (payload_text, (row["record_index"], arxiv_id, upvotes, comments))
        counts["valid_unique"] += 1
    return [values for _, values in by_id.values()], dict(counts)


# COMMAND ----------
dbutils.widgets.text("manifest_sha256", FIRST_MANIFEST)
manifest_sha = dbutils.widgets.get("manifest_sha256").strip()
if not re.fullmatch(r"[0-9a-f]{64}", manifest_sha):
    raise ValueError("manifest_sha256 must be a lowercase SHA-256")

batch = spark.table(BRONZE).where(F.col("manifest_sha256") == manifest_sha)
stats_input = batch.where(F.col("source_name") == "stats")
stats_revisions = stats_input.select("source_sha", "raw_sha256", "source_revision_at").distinct().collect()
metadata_revisions = (
    batch.where(F.col("source_name") == "metadata").select("source_sha").distinct().collect()
)
if (
    len(stats_revisions) != 1 or len(metadata_revisions) != 1
    or any(value is None for value in stats_revisions[0])
    or metadata_revisions[0].source_sha is None
):
    raise ValueError("Expected one stats revision with lineage and one metadata revision")
stats_sha = stats_revisions[0].source_sha
raw_sha = stats_revisions[0].raw_sha256
metadata_sha = metadata_revisions[0].source_sha

rows = stats_input.select("record_index", "payload_json").orderBy("record_index").collect()
indices = {row.record_index for row in rows}
if None in indices or len(indices) != len(rows):
    raise ValueError("Expected one Bronze stats row per record_index")

values, counts = prepare_stats(rows)
print("Stats input counts:", counts)
if not values:
    raise ValueError("Manifest has no valid stats rows")

parsed = spark.createDataFrame(
    values, "record_index BIGINT, arxiv_id STRING, upvotes BIGINT, num_comments BIGINT"
)
metadata_ids = (
    spark.table(PAPERS).where(F.col("metadata_source_sha") == metadata_sha).select("arxiv_id")
)
if metadata_ids.limit(1).count() == 0:
    raise ValueError(f"Run the papers task for metadata SHA {metadata_sha} first")

unmatched = parsed.select("arxiv_id").join(metadata_ids, "arxiv_id", "left_anti").count()
print(f"Stats metadata coverage: {metadata_sha} / {unmatched} unmatched IDs")

lineage = stats_input.select(
    F.col("source_sha").alias("stats_source_sha"),
    "source_revision_at",
    F.col("ingested_at").alias("bronze_ingested_at"),
    *LINEAGE,
)
parsed.join(lineage, "record_index").createOrReplaceTempView("daily_papers_stats_candidates")

# COMMAND ----------
spark.sql(f"CREATE TABLE IF NOT EXISTS {TARGET} ({STATS_SCHEMA}) USING DELTA").collect()
existing = spark.table(TARGET).where(F.col("stats_source_sha") == stats_sha)
saved_hashes = {row.raw_sha256 for row in existing.select("raw_sha256").distinct().collect()}
if saved_hashes and saved_hashes != {raw_sha}:
    raise ValueError("Existing stats revision uses a different raw hash")

print("Stats MERGE:", spark.sql(f"""
    MERGE INTO {TARGET} AS target
    USING daily_papers_stats_candidates AS incoming
    ON target.stats_source_sha = incoming.stats_source_sha
      AND target.arxiv_id = incoming.arxiv_id
    WHEN NOT MATCHED THEN INSERT *
""").collect())

verified = spark.table(TARGET).where(F.col("stats_source_sha") == stats_sha).agg(
    F.count("*").alias("rows"),
    F.countDistinct("arxiv_id").alias("distinct_keys"),
    F.count(F.when(F.col("num_comments").isNull(), 1)).alias("comments_null"),
    F.count(F.when(F.col("num_comments") == 0, 1)).alias("comments_zero"),
).first()
if (
    verified.rows != counts["valid_unique"] or verified.distinct_keys != verified.rows
    or verified.comments_null != counts["comments_missing_or_null"] + counts["comments_invalid"]
    or verified.comments_zero != counts["comments_zero"]
):
    raise ValueError(f"Stats reconciliation failed for revision {stats_sha}: {verified}")
print(f"Stats verified: {stats_sha} / {verified.asDict()}")