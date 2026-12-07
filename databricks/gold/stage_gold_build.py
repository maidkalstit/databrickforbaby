# Databricks notebook source
from datetime import date, timedelta
import hashlib
import re

from pyspark.sql import functions as F

SCHEMA = "workspace.daily_papers_dev"

dbutils.widgets.text("observation_date", "2026-12-02")
dbutils.widgets.text("observation_slot", "06:00")
dbutils.widgets.text("gold_code_sha", "")
dbutils.widgets.text("job_run_id", "")

end_day = date.fromisoformat(dbutils.widgets.get("observation_date").strip())
start_day = end_day - timedelta(days=1)
slot = dbutils.widgets.get("observation_slot").strip()
code_sha = dbutils.widgets.get("gold_code_sha").strip()
run_id = int(dbutils.widgets.get("job_run_id").strip())
if slot not in {"06:00", "12:00", "21:00"}:
    raise ValueError("Unexpected observation slot")
if not re.fullmatch(r"[a-f0-9]{40}", code_sha) or run_id <= 0:
    raise ValueError("Supply the pinned 40-character Git commit and positive job run ID")

# COMMAND ----------
mapping = spark.sql(f"""
    SELECT DISTINCT observation_date, manifest_sha256, source_name, source_sha,
           UNIX_MICROS(source_revision_at) AS revision_us
    FROM {SCHEMA}.daily_papers_bronze
    WHERE observation_slot = :slot
      AND observation_date IN (:start_day, :end_day)
      AND source_name IN ('metadata', 'stats')
""", args={"slot": slot, "start_day": start_day, "end_day": end_day}).collect()

endpoints = {(row.observation_date, row.source_name): row for row in mapping}
expected_keys = {(day, source) for day in (start_day, end_day)
                 for source in ("metadata", "stats")}
if len(mapping) != 4 or set(endpoints) != expected_keys:
    raise ValueError("Expected unique metadata and stats in each Bronze slot")

for day in (start_day, end_day):
    left = endpoints[day, "metadata"]
    right = endpoints[day, "stats"]
    if not left.manifest_sha256 or left.manifest_sha256 != right.manifest_sha256:
        raise ValueError(f"Sources disagree on manifest for {day}")

start_meta = endpoints[start_day, "metadata"]
end_meta = endpoints[end_day, "metadata"]
start_stats = endpoints[start_day, "stats"]
end_stats = endpoints[end_day, "stats"]
audits = spark.sql(f"""
    SELECT manifest_sha256, source_name, source_sha, kept, status
    FROM {SCHEMA}.silver_quality_audit
    WHERE manifest_sha256 IN (:start_manifest, :end_manifest)
      AND source_name IN ('metadata', 'stats')
""", args={"start_manifest": start_stats.manifest_sha256,
           "end_manifest": end_stats.manifest_sha256}).collect()
audit_by_source = {(row.manifest_sha256, row.source_name): row for row in audits}
if len(audits) != 4 or len(audit_by_source) != 4:
    raise ValueError("Expected one audit row per manifest and source")

for row in mapping:
    audit = audit_by_source.get((row.manifest_sha256, row.source_name))
    if (audit is None or audit.status != "pass" or audit.source_sha != row.source_sha
            or not audit.kept or row.revision_us is None):
        raise ValueError(f"Audit or lineage check failed for {row.observation_date} {row.source_name}")

def checked_silver(table, sha_field, source):
    frame = spark.table(f"{SCHEMA}.{table}").where(F.col(sha_field) == source.source_sha)
    counts = frame.agg(F.count("*").alias("rows"),
                       F.countDistinct("arxiv_id").alias("keys")).first()
    kept = audit_by_source[source.manifest_sha256, source.source_name].kept
    if counts.rows != kept or counts["keys"] != kept:
        raise ValueError(f"Silver {table} row/key counts differ from audit for {source.source_sha}")
    return frame, kept

papers, expected_papers = checked_silver("papers", "metadata_source_sha", end_meta)
stats_start, _ = checked_silver("paper_stats_snapshot", "stats_source_sha", start_stats)
stats_end, _ = checked_silver("paper_stats_snapshot", "stats_source_sha", end_stats)

elapsed_us = end_stats.revision_us - start_stats.revision_us
build_material = "|".join((end_day.isoformat(), slot, start_stats.manifest_sha256,
                           end_stats.manifest_sha256, code_sha))
build_id = hashlib.sha256(build_material.encode("utf-8")).hexdigest()

# COMMAND ----------
papers.select("arxiv_id", "listed_date", "has_github").createOrReplaceTempView("m0604_papers")
stats_start.select("arxiv_id", F.col("upvotes").alias("start_upvotes")).createOrReplaceTempView("m0604_start")
stats_end.select("arxiv_id", F.col("upvotes").alias("end_upvotes")).createOrReplaceTempView("m0604_end")

weekly_sql = """
    WITH weekly_counts AS (
      SELECT CAST(DATE_TRUNC('WEEK', listed_date) AS DATE) AS week_start,
             COUNT(DISTINCT CASE WHEN has_github THEN arxiv_id END) AS with_github,
             COUNT(DISTINCT arxiv_id) AS total_papers
      FROM m0604_papers
      GROUP BY CAST(DATE_TRUNC('WEEK', listed_date) AS DATE)
    ), bounds AS (
      SELECT MIN(week_start) AS first_week, MAX(week_start) AS last_week
      FROM weekly_counts
    )
    SELECT :build_id AS build_id, w.week_start,
           COALESCE(c.with_github, 0) AS with_github,
           COALESCE(c.total_papers, 0) AS total_papers,
           CAST(ROUND(100.0 * c.with_github / NULLIF(c.total_papers, 0), 1)
                AS DECIMAL(6,1)) AS github_pct
    FROM bounds AS b,
         LATERAL EXPLODE(SEQUENCE(b.first_week, b.last_week, INTERVAL 7 DAYS)) AS w(week_start)
    LEFT JOIN weekly_counts AS c ON c.week_start = w.week_start
"""
weekly = spark.sql(weekly_sql, args={"build_id": build_id})

ranking_sql = """
    WITH observations AS (
      SELECT COALESCE(a.arxiv_id, b.arxiv_id) AS arxiv_id,
             a.start_upvotes, b.end_upvotes
      FROM m0604_start AS a
      FULL OUTER JOIN m0604_end AS b ON a.arxiv_id = b.arxiv_id
    ), classified AS (
      SELECT arxiv_id, start_upvotes, end_upvotes,
             end_upvotes - start_upvotes AS delta_upvotes,
             CAST(:elapsed_us AS BIGINT) AS elapsed_us,
             CASE
               WHEN start_upvotes IS NULL OR end_upvotes IS NULL THEN 'missing'
               WHEN :same_sha THEN 'same_sha'
               WHEN :elapsed_us BETWEEN 82800000000 AND 90000000000 THEN 'in_window'
               ELSE 'outside_window'
             END AS status
      FROM observations
    )
    SELECT :build_id AS build_id, *,
           CASE WHEN status = 'in_window' AND delta_upvotes > 0 THEN
             DENSE_RANK() OVER (
               ORDER BY CASE WHEN status = 'in_window' AND delta_upvotes > 0
                             THEN delta_upvotes END DESC NULLS LAST
             )
           END AS upvote_rank
    FROM classified
"""
ranking = spark.sql(ranking_sql, args={"build_id": build_id, "elapsed_us": elapsed_us,
                                       "same_sha": start_stats.source_sha == end_stats.source_sha})

weekly_counts = weekly.agg(F.count("*").alias("rows"),
                          F.countDistinct("week_start").alias("keys"),
                          F.sum("total_papers").alias("total")).first()
ranking_counts = ranking.agg(F.count("*").alias("rows"),
                            F.countDistinct("arxiv_id").alias("keys")).first()
if not weekly_counts.rows or weekly_counts.rows != weekly_counts["keys"] or weekly_counts.total != expected_papers:
    raise ValueError("Candidate weekly counts do not match the audited metadata")
if not ranking_counts.rows or ranking_counts.rows != ranking_counts["keys"]:
    raise ValueError("Candidate upvote IDs are empty or duplicated")

# COMMAND ----------
registry = f"{SCHEMA}.gold_builds"
params = {
    "build_id": build_id, "end_day": end_day, "slot": slot,
    "start_manifest": start_stats.manifest_sha256, "end_manifest": end_stats.manifest_sha256,
    "metadata_sha": end_meta.source_sha, "start_sha": start_stats.source_sha,
    "end_sha": end_stats.source_sha, "start_us": start_stats.revision_us,
    "end_us": end_stats.revision_us, "code_sha": code_sha, "run_id": run_id,
}
spark.sql(f"""
    MERGE INTO {registry} AS t
    USING (
      SELECT :build_id AS build_id, :end_day AS observation_date, :slot AS observation_slot,
             :start_manifest AS start_manifest_sha256, :end_manifest AS end_manifest_sha256,
             :metadata_sha AS metadata_source_sha, :start_sha AS start_stats_sha,
             :end_sha AS end_stats_sha, TIMESTAMP_MICROS(:start_us) AS start_revision_at,
             TIMESTAMP_MICROS(:end_us) AS end_revision_at, :code_sha AS gold_code_sha,
             CAST(:run_id AS BIGINT) AS job_run_id, 'building' AS status,
             CAST(NULL AS BIGINT) AS weekly_rows, CAST(NULL AS BIGINT) AS ranking_rows,
             CURRENT_TIMESTAMP() AS created_at, CAST(NULL AS TIMESTAMP) AS validated_at
    ) AS s
    ON t.build_id = s.build_id
    WHEN NOT MATCHED THEN INSERT *
""", args=params).collect()

registered = spark.table(registry).where(F.col("build_id") == build_id).collect()
if len(registered) != 1 or registered[0].status not in {"building", "validated"}:
    raise ValueError("Build registry must have one building or validated record")
building = registered[0].status == "building"

for table, key, candidate in (("gold_weekly_github", "week_start", weekly),
                              ("gold_upvote_ranking", "arxiv_id", ranking)):
    target = f"{SCHEMA}.{table}"
    if building:
        candidate.createOrReplaceTempView("m0604_candidate")
        spark.sql(f"""
            MERGE INTO {target} AS t
            USING m0604_candidate AS s
            ON t.build_id = s.build_id AND t.{key} = s.{key}
            WHEN NOT MATCHED THEN INSERT *
        """).collect()

    saved = spark.table(target).where(F.col("build_id") == build_id).select(*candidate.columns)
    if candidate.exceptAll(saved).limit(1).count() or saved.exceptAll(candidate).limit(1).count():
        raise ValueError(f"Saved candidate differs in {table}")

if building:
    spark.sql(f"""
        UPDATE {registry}
        SET status = 'validated', weekly_rows = :weekly_rows, ranking_rows = :ranking_rows,
            validated_at = CURRENT_TIMESTAMP()
        WHERE build_id = :build_id AND status = 'building'
    """, args={"build_id": build_id, "weekly_rows": weekly_counts.rows,
               "ranking_rows": ranking_counts.rows}).collect()

result = spark.table(registry).where(F.col("build_id") == build_id).first()
if (result.status, result.weekly_rows, result.ranking_rows) != ("validated", weekly_counts.rows, ranking_counts.rows):
    raise ValueError("Registry counts do not match validated outputs")

print(f"Gold staged: build_id={build_id}, status=validated")
print(f"Weekly: rows={weekly_counts.rows}, snapshot_total={weekly_counts.total}")
print(f"Upvote: rows={ranking_counts.rows}, elapsed_us={elapsed_us}")
ranking.where(F.col("upvote_rank").isNotNull()).orderBy("upvote_rank", "arxiv_id").select(
    "arxiv_id", "delta_upvotes", "upvote_rank", "status"
).show(10, truncate=False)

dbutils.jobs.taskValues.set(key="build_id", value=build_id)