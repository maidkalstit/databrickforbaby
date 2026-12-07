# Databricks notebook source
import re


SCHEMA = "workspace.daily_papers_dev"
POINTER = f"{SCHEMA}.gold_active_build"

dbutils.widgets.text("build_id", "")
build_id = dbutils.widgets.get("build_id").strip()
if not re.fullmatch(r"[0-9a-f]{64}", build_id):
    raise ValueError("build_id must be the 64-character SHA-256 from Gold stage")


def read_active_build():
    rows = spark.sql(f"""
        SELECT build_id, published_at, UNIX_MICROS(published_at) AS published_at_us
        FROM {POINTER}
        WHERE feed = 'daily_papers'
        LIMIT 2
    """).collect()
    if len(rows) > 1:
        raise ValueError("Gold must have at most one active pointer for daily_papers")
    return rows[0] if rows else None


previous = read_active_build()
params = {
    "build_id": build_id,
    "expected_previous": previous.build_id if previous is not None else None,
}

# Reuse the same candidate checks before and during the pointer update.
candidate_sql = f"""
    WITH registry AS (
        SELECT build_id, status, weekly_rows, ranking_rows,
               COUNT(*) OVER (PARTITION BY build_id) AS registry_rows
        FROM {SCHEMA}.gold_builds
        WHERE build_id = :build_id
    ),
    weekly AS (
        SELECT build_id, COUNT(*) AS row_count,
               COUNT(DISTINCT week_start) AS key_count
        FROM {SCHEMA}.gold_weekly_github
        WHERE build_id = :build_id
        GROUP BY build_id
    ),
    ranking AS (
        SELECT build_id, COUNT(*) AS row_count,
               COUNT(DISTINCT arxiv_id) AS key_count
        FROM {SCHEMA}.gold_upvote_ranking
        WHERE build_id = :build_id
        GROUP BY build_id
    ),
    pointer_count AS (
        SELECT COUNT(*) AS row_count
        FROM {POINTER}
        WHERE feed = 'daily_papers'
    )
    SELECT 'daily_papers' AS feed, b.build_id,
           CAST(:expected_previous AS STRING) AS expected_previous
    FROM registry AS b
    JOIN weekly AS w ON w.build_id = b.build_id
    JOIN ranking AS r ON r.build_id = b.build_id
    CROSS JOIN pointer_count AS p
    WHERE b.registry_rows = 1 AND b.status = 'validated'
      AND w.row_count = b.weekly_rows AND w.key_count = w.row_count
      AND r.row_count = b.ranking_rows AND r.key_count = r.row_count
      AND p.row_count <= 1
"""

if len(spark.sql(candidate_sql, args=params).take(2)) != 1:
    raise ValueError(f"Gold build {build_id} is not ready to publish")

metrics = spark.sql(f"""
    MERGE INTO {POINTER} AS t
    USING ({candidate_sql}) AS s
    ON t.feed = s.feed
    WHEN MATCHED
     AND (t.build_id <=> s.expected_previous)
     AND t.build_id <> s.build_id THEN
      UPDATE SET t.build_id = s.build_id, t.published_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED AND s.expected_previous IS NULL THEN
      INSERT (feed, build_id, published_at)
      VALUES (s.feed, s.build_id, CURRENT_TIMESTAMP())
""", args=params).collect()

active = read_active_build()
if active is None or active.build_id != build_id:
    raise RuntimeError(f"Gold pointer did not move to build {build_id}")


history_metrics = spark.sql(f"""
    MERGE INTO {SCHEMA}.gold_publications AS history
    USING (
        SELECT b.build_id, b.observation_date, b.observation_slot,
               b.end_manifest_sha256,
               TIMESTAMP_MICROS(:published_at_us) AS published_at
        FROM {SCHEMA}.gold_builds AS b
        WHERE b.build_id = :build_id AND b.status = 'validated'
    ) AS published
    ON history.build_id = published.build_id
    WHEN NOT MATCHED THEN
      INSERT (build_id, observation_date, observation_slot, end_manifest_sha256, published_at)
      VALUES (published.build_id, published.observation_date, published.observation_slot,
              published.end_manifest_sha256, published.published_at)
""", args={
    "build_id": active.build_id,
    "published_at_us": active.published_at_us,
}).collect()

print("Gold publication history MERGE:", history_metrics)



print("Gold publication MERGE:", metrics)
print(f"Gold active: build_id={active.build_id}, published_at={active.published_at}")