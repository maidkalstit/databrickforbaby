import json
from datetime import date
from pathlib import Path


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "m03-04"


def read_json(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def require(condition, message):
    if not condition:
        raise SystemExit(message)


scenario = read_json("scenario.json")
expected = read_json("expected.json")
require(scenario["fixture"] == expected["fixture"], "Fixture names differ")

for snapshot in ("a", "b"):
    metadata_key = f"metadata-{snapshot}"
    metadata = read_json(scenario["revisions"][metadata_key]["file"])
    metadata_ids = set()
    for row in metadata:
        paper_id = row["arxiv_id"]
        require(isinstance(paper_id, str) and paper_id.strip(), f"{metadata_key}: missing arxiv_id")
        require(paper_id not in metadata_ids, f"{metadata_key}: duplicate arxiv_id {paper_id}")
        require(isinstance(row["title"], str) and row["title"].strip(), f"{metadata_key}: missing title")
        date.fromisoformat(row["date"])
        metadata_ids.add(paper_id)
    require(metadata_ids == expected["metadata_rows"][metadata_key].keys(), f"{metadata_key}: unexpected paper IDs")

    stats_key = f"stats-{snapshot}"
    rows = read_json(scenario["revisions"][stats_key]["file"])
    kept, duplicates, quarantine = {}, [], []
    for record_number, row in enumerate(rows, start=1):
        paper_id = row["arxiv_id"]
        upvotes = row["upvotes"]
        comments = row.get("num_comments")
        require(isinstance(paper_id, str) and paper_id.strip(), f"{stats_key}: missing arxiv_id")
        require(type(upvotes) is int, f"{stats_key}: upvotes must be an integer for {paper_id}")
        require(comments is None or (type(comments) is int and comments >= 0), f"{stats_key}: invalid comments for {paper_id}")
        record = {"record_number": record_number, "arxiv_id": paper_id}
        if upvotes < 0:
            quarantine.append({**record, "reason": "invalid_upvotes"})
            continue
        values = {
            "upvotes": upvotes,
            "num_comments": comments,
            "metadata_matched": paper_id in metadata_ids,
        }
        if paper_id in kept:
            require(snapshot == "b" and kept[paper_id] == values, f"{stats_key}: duplicate arxiv_id {paper_id} at record {record_number}")
            duplicates.append(record)
            continue
        kept[paper_id] = values

    reconciliation = {
        "raw": len(rows),
        "kept": len(kept),
        "duplicates": duplicates,
        "quarantine": quarantine,
    }
    require(reconciliation == expected["stats_reconciliation"][stats_key], f"{stats_key}: reconciliation differs from expected.json")
    require(kept == expected["stats_rows"][stats_key], f"{stats_key}: stats differ from expected.json")
    print(f"{stats_key}: {len(kept)} unique IDs, {len(duplicates)} duplicates, {len(quarantine)} quarantined")
