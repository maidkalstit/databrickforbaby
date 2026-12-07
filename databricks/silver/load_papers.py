# Databricks notebook source
from collections import Counter
from datetime import date
import json
import re
from urllib.parse import urlsplit, urlunsplit

from pyspark.sql import functions as F

BRONZE = "workspace.daily_papers_dev.daily_papers_bronze"
PAPERS = "workspace.daily_papers_dev.papers"
FIRST_MANIFEST = "19d6afd4a91b35345cd75ba3e2576312db2af80aaa5d8527dff13f3f40f33f48"
ARXIV_ID = re.compile(r"[0-9]{2}(?:0[1-9]|1[0-2])\.[0-9]{4,5}")
ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
OWNER_NAME = re.compile(r"[A-Za-z0-9-]+")
REPO_NAME = re.compile(r"[A-Za-z0-9_.-]+")
RESERVED_OWNERS = {
    "orgs", "users", "topics", "collections", "marketplace",
    "sponsors", "features", "settings", "search",
}
LINEAGE = (
    "manifest_id", "manifest_key", "manifest_sha256", "raw_bucket",
    "raw_key", "raw_sha256", "record_index",
)
PAPERS_SCHEMA = """
    metadata_source_sha STRING, arxiv_id STRING, listed_date DATE,
    title STRING, github_url STRING, has_github BOOLEAN,
    source_revision_at TIMESTAMP, bronze_ingested_at TIMESTAMP,
    manifest_id STRING, manifest_key STRING, manifest_sha256 STRING,
    raw_bucket STRING, raw_key STRING, raw_sha256 STRING, record_index BIGINT
"""


def normalize_github(value):
    if value is None or (isinstance(value, str) and not value.strip()):
        return None, "missing"
    if not isinstance(value, str):
        return None, "invalid"
    url = value.strip()
    if any(char.isspace() or char == "\\" or ord(char) < 32 or 127 <= ord(char) <= 159 for char in url):
        return None, "invalid"
    try:
        parts = urlsplit(url)
    except ValueError:
        return None, "invalid"
    if parts.scheme not in {"http", "https"} or parts.netloc.lower() != "github.com":
        return None, "invalid"
    segments = parts.path.removeprefix("/").removesuffix("/").split("/")
    if any(segment in {"", ".", ".."} for segment in segments) or len(segments) < 2:
        return None, "invalid"
    owner, repo = segments[:2]
    if not OWNER_NAME.fullmatch(owner) or not REPO_NAME.fullmatch(repo) or owner.lower() in RESERVED_OWNERS:
        return None, "invalid"
    if len(segments) != 2 and (len(segments) < 4 or segments[2] not in {"tree", "blob"}):
        return None, "invalid"
    return urlunsplit(("https", "github.com", parts.path, parts.query, parts.fragment)), "valid"


def prepare_papers(rows):
    by_key = {}
    counts = Counter({
        "bronze_rows": 0, "valid_unique": 0, "duplicate_identical": 0,
        "invalid_payload": 0, "invalid_arxiv_id": 0, "invalid_listed_date": 0,
        "github_missing": 0, "github_invalid": 0, "github_valid": 0,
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
        listed = payload.get("date")
        try:
            if not isinstance(listed, str) or not ISO_DATE.fullmatch(listed):
                raise ValueError("Expected YYYY-MM-DD")
            listed_date = date.fromisoformat(listed)
        except ValueError:
            counts["invalid_listed_date"] += 1
            continue

        key = (row["source_sha"], arxiv_id)
        if key in by_key:
            if by_key[key][0] != payload_text:
                raise ValueError(f"Conflicting metadata for key {key}")
            counts["duplicate_identical"] += 1
            continue

        github_url, url_status = normalize_github(payload.get("github"))
        title = payload.get("title")
        paper = {
            "metadata_source_sha": row["source_sha"],
            "arxiv_id": arxiv_id,
            "listed_date": listed_date,
            "title": title if isinstance(title, str) else None,
            "github_url": github_url,
            "has_github": github_url is not None,
            "source_revision_at": row["source_revision_at"],
            "bronze_ingested_at": row["ingested_at"],
            **{column: row[column] for column in LINEAGE},
        }
        by_key[key] = (payload_text, paper)
        counts["valid_unique"] += 1
        counts[f"github_{url_status}"] += 1
    return [paper for _, paper in by_key.values()], dict(counts)


# COMMAND ----------
dbutils.widgets.text("manifest_sha256", FIRST_MANIFEST)
manifest_sha = dbutils.widgets.get("manifest_sha256").strip()
if not re.fullmatch(r"[0-9a-f]{64}", manifest_sha):
    raise ValueError("manifest_sha256 must be a lowercase SHA-256")

rows = (
    spark.table(BRONZE)
    .where((F.col("source_name") == "metadata") & (F.col("manifest_sha256") == manifest_sha))
    .select("source_sha", "source_revision_at", "ingested_at", "payload_json", *LINEAGE)
    .orderBy("ingested_at", "manifest_id", "record_index")
    .collect()
)
revisions = {row["source_sha"] for row in rows}
raw_hashes = {row["raw_sha256"] for row in rows}
if len(revisions) != 1 or len(raw_hashes) != 1 or None in revisions or None in raw_hashes:
    raise ValueError("Expected one metadata revision and raw hash for the selected manifest")

papers, counts = prepare_papers(rows)
print("Silver input counts:", counts)
if not papers:
    raise ValueError("Manifest has no valid metadata to publish")

# COMMAND ----------
source_sha = next(iter(revisions))
spark.sql(f"CREATE TABLE IF NOT EXISTS {PAPERS} ({PAPERS_SCHEMA}) USING DELTA").collect()
saved_revision = spark.table(PAPERS).where(F.col("metadata_source_sha") == source_sha)
saved_hashes = {row.raw_sha256 for row in saved_revision.select("raw_sha256").distinct().collect()}
if saved_hashes and saved_hashes != raw_hashes:
    raise ValueError("Existing metadata revision uses a different raw hash")

spark.createDataFrame(papers, PAPERS_SCHEMA).createOrReplaceTempView("daily_papers_candidates")
print("Silver MERGE:", spark.sql(f"""
    MERGE INTO {PAPERS} AS target
    USING daily_papers_candidates AS incoming
    ON target.metadata_source_sha = incoming.metadata_source_sha
      AND target.arxiv_id = incoming.arxiv_id
    WHEN NOT MATCHED THEN INSERT *
""").collect())

metrics = spark.table(PAPERS).where(F.col("metadata_source_sha") == source_sha).agg(
    F.count("*").alias("rows"),
    F.countDistinct("arxiv_id").alias("distinct_keys"),
).first()
if metrics.rows != counts["valid_unique"] or metrics.distinct_keys != metrics.rows:
    raise ValueError(f"Silver count or key mismatch for revision {source_sha}: {metrics}")
print(f"Silver verified: {source_sha} / {metrics.rows} rows / {metrics.distinct_keys} keys")