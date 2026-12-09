import argparse
import json
import sqlite3
from pathlib import Path
from urllib.parse import unquote, urlparse

import fastavro

from common import dump
from storage import catalog, snapshot_id


def relocate(lake):
    marker = lake / "bundle.json"
    info = json.loads(marker.read_text(encoding="utf-8"))
    old_uri, new_uri = info["lake_uri"], lake.as_uri()
    if old_uri == new_uri:
        print("Paths already match; no relocation required")
        return

    def replace(obj):
        if isinstance(obj, str):
            return obj.replace(old_uri, new_uri)
        if isinstance(obj, dict):
            return {k: replace(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [replace(v) for v in obj]
        return obj

    def local_path(uri):
        parsed = urlparse(uri)
        value = unquote(parsed.path)
        if len(value) > 2 and value[0] == "/" and value[2] == ":":
            value = value[1:]
        return Path(value)

    manifests, lists = [], []
    for path in lake.rglob("*.avro"):
        with path.open("rb") as f:
            reader = fastavro.reader(f)
            records = list(reader)
            metadata = {
                k: v for k, v in reader.metadata.items() if not k.startswith("avro.")
            }
            item = (path, reader.writer_schema, reader.codec, metadata, records)
        is_list = (
            records and isinstance(records[0], dict) and "manifest_path" in records[0]
        )
        (lists if is_list else manifests).append(item)
    for path, schema, codec, metadata, records in manifests + lists:
        records = replace(records)
        for record in records:
            if "manifest_path" in record:
                record["manifest_length"] = (
                    local_path(record["manifest_path"]).stat().st_size
                )
        temporary = path.with_suffix(".relocating")
        with temporary.open("wb") as f:
            fastavro.writer(f, schema, records, codec=codec, metadata=metadata)
        temporary.replace(path)
    for path in lake.rglob("*.json"):
        if path != marker:
            dump(path, replace(json.loads(path.read_text(encoding="utf-8"))))
    with sqlite3.connect(lake / "catalog.db") as conn:
        conn.execute(
            "UPDATE iceberg_tables SET "
            "metadata_location=replace(metadata_location, ?, ?), "
            "previous_metadata_location=replace(previous_metadata_location, ?, ?)",
            (old_uri, new_uri, old_uri, new_uri),
        )
    info["lake_uri"] = new_uri
    dump(marker, info)


def verify(lake):
    cat = catalog(lake)
    bronze_rows = (
        cat.load_table("bronze.vacancies")
        .scan(selected_fields=("source", "vacancy_id"))
        .to_arrow()
        .num_rows
    )
    silver = cat.load_table("silver.frontend")
    gold = cat.load_table("gold.skill_salaries")
    old = gold.scan(snapshot_id=gold.refs()["hw3"].snapshot_id).to_arrow()
    new = gold.scan().to_arrow()
    old_rows = {(r["k"], r["skills"]): r for r in old.to_pylist()}
    new_rows = {(r["k"], r["skills"]): r for r in new.to_pylist()}
    assert old_rows.keys() == new_rows.keys()
    for key, a in old_rows.items():
        b = new_rows[key]
        assert a["salary_count"] == b["salary_count"]
        assert a["vacancies"] == b["vacancies"]
        if a["salary_count"] >= 30:
            assert a["median_salary"] == b["median_salary"]
        if a["salary_count"] < 10:
            assert b["median_salary"] is None
    assert bronze_rows == 229388
    result = {
        "bronze_rows": bronze_rows,
        "silver_rows": silver.scan().to_arrow().num_rows,
        "gold_rows": new.num_rows,
        "tag_hw3_rows": old.num_rows,
        "snapshots": len(gold.metadata.snapshots),
        "tag_hw3_snapshot": gold.refs()["hw3"].snapshot_id,
        "current_snapshot": snapshot_id(gold),
        "verified": True,
    }
    dump(lake / "restore_verification.json", result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Frontend vacancies")
    parser.add_argument("lake", type=Path)
    parser.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    lake = args.lake.resolve()
    if not args.verify_only:
        relocate(lake)
    verify(lake)
