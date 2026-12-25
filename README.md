# Daily Papers · AWS & Databricks Lakehouse

Which papers gained the most upvotes in the past 24 hours? What share of papers listed each week link to a GitHub repository?

Daily Papers tracks both metrics using snapshots of Hugging Face metadata and voting statistics. It stores the original files in Amazon S3 and publishes both metrics from a single Gold build to a Databricks AI/BI dashboard.

## Dashboard preview

> **Sample data.** These charts illustrate the two metrics. This README does not yet refresh from Gold. The performance section below uses measured development runs.

![Sample weekly GitHub coverage and the ten largest 24-hour upvote gains](assets/charts/kpi-demo.svg)

- **GitHub coverage** is the share of distinct papers with a GitHub link. Papers are grouped by listing date and counted once per `arxiv_id`. Weeks start on Monday in Vietnam time (UTC+7). Empty weeks return `NULL`.
- **Upvote gain** compares two snapshots at the same scheduled time on consecutive days. A paper without a baseline is excluded because its lifetime votes cannot be attributed to the last 24 hours.

## How fresh was the data?

![Five measured S3-to-Gold processing times with a median of 216.608 seconds](assets/charts/latency.svg)

Across five snapshots on December 10–11, 2026, the median time from a ready S3 manifest to Gold publication was **3 minutes 37 seconds**. Yet the December 11 snapshot scheduled for 06:00 reached Gold at 14:11. Its manifest only became available at 14:08. Tracking processing time alone would have hidden more than eight hours of delay.

<details>
<summary>Measured timestamps and GitHub Actions runs</summary>

All times are UTC+7. The last two snapshots share one ingestion run. Gold publication times come from SQL checks in the development workspace.

| Snapshot cutoff | S3 ready | Gold published | S3 to Gold | Run |
|---|---|---|---:|---|
| Dec 10 06:00 | Dec 10 08:47:55 | Dec 10 08:53:24.714 | 329.714 s | [#13](https://github.com/maidkalstit/databrickforbaby/actions/runs/48451262274) |
| Dec 10 12:00 | Dec 10 12:03:23 | Dec 10 12:06:59.608 | 216.608 s | [#14](https://github.com/maidkalstit/databrickforbaby/actions/runs/48476501259) |
| Dec 10 21:00 | Dec 11 03:52:48 | Dec 11 03:56:04.124 | 196.124 s | [#16](https://github.com/maidkalstit/databrickforbaby/actions/runs/48644832939) |
| Dec 11 06:00 | Dec 11 14:08:03 | Dec 11 14:11:34.371 | 211.371 s | [#18](https://github.com/maidkalstit/databrickforbaby/actions/runs/48733747283) |
| Dec 11 12:00 | Dec 11 14:08:38 | Dec 11 14:13:36.063 | 298.063 s | [#18](https://github.com/maidkalstit/databrickforbaby/actions/runs/48733747283) |

</details>

## From source to dashboard

```mermaid
flowchart TD
    A["Hugging Face · metadata and stats"] --> B["GitHub Actions · select revisions by cutoff"]
    B --> C["Amazon S3 · raw files and manifest"]
    C -->|"Runner uploads via Files API"| D["Unity Catalog volume"]
    D -->|"File arrival"| E["Lakeflow Jobs · dispatcher and worker"]
    E --> F["Bronze · verify SHA-256 and record lineage"]
    F --> G["Silver · normalize, reconcile and quarantine"]
    G --> H["Gold · publish both metrics together"]
    H --> I["Databricks AI/BI dashboard"]
```

The target snapshot times are **06:00, 12:00 and 21:00 UTC+7**. When a run starts late, ingestion selects a source revision at or before the intended cutoff to preserve the historical view.

## Code guide

| Stage | Entry points | Design decision |
|---|---|---|
| Ingestion | [Snapshot collector](scripts/ingest_daily_papers.py) | Address raw files by SHA-256 so replays can verify their inputs. |
| Orchestration | [Dispatcher](resources/manifest_dispatch.job.yml) and [worker](resources/daily_papers.job.yml) | Separate manifest discovery from snapshot processing. |
| Publication | [Stage](databricks/gold/stage_gold_build.py) and [publish](databricks/gold/publish_gold_build.py) | Prepare both metrics before switching the active build. |
| Testing | [Fixture checks](scripts/check_fixtures.py) and [PR workflow](.github/workflows/pr-ci.yml) | Validate sample records on pull requests. Notebook tests run separately. |

## Local fixture check

From the repository root, run the following command with Python 3.

```bash
python scripts/check_fixtures.py
```

The script checks unique IDs, duplicates and quarantined records against expected fixture results. Running the full pipeline requires AWS resources, GitHub Actions configuration and a Databricks workspace.

## Limitations and next steps

- Five development snapshots provide a small sample. Longer observation is needed to assess reliability.
- Measure driver memory as snapshots grow and expand test coverage for late arrivals.
- **Planned README refresh** — After Gold publication, export both metrics with the same `build_id` and snapshot cutoff. A GitHub Actions workflow would validate the export and publish updated SVGs. If validation fails, the last valid charts would retain their original timestamps.
