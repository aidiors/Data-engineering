import json
import sqlite3
from urllib.parse import unquote, urlparse

import fastavro

from common import LAKE, TABLE, catalog, dump


def main():
    marker = LAKE / "bundle.json"
    info = json.loads(marker.read_text(encoding="utf-8"))
    old_uri, new_uri = info["lake_uri"], LAKE.as_uri()

    def replace(value):
        if isinstance(value, str):
            return value.replace(old_uri, new_uri)
        if isinstance(value, list):
            return [replace(item) for item in value]
        if isinstance(value, dict):
            return {key: replace(item) for key, item in value.items()}
        return value

    if old_uri != new_uri:
        manifests, lists = [], []
        for path in LAKE.rglob("*.avro"):
            with path.open("rb") as handle:
                reader = fastavro.reader(handle)
                records = list(reader)
                metadata = {k: v for k, v in reader.metadata.items() if not k.startswith("avro.")}
                item = path, reader.writer_schema, reader.codec, metadata, records
            target = lists if records and "manifest_path" in records[0] else manifests
            target.append(item)
        for path, schema, codec, metadata, records in manifests + lists:
            records = replace(records)
            for record in records:
                if "manifest_path" in record:
                    uri = urlparse(record["manifest_path"])
                    suffix = unquote(uri.path).split("/warehouse/", 1)[1]
                    record["manifest_length"] = (LAKE / "warehouse" / suffix).stat().st_size
            temporary = path.with_suffix(".relocating")
            with temporary.open("wb") as handle:
                fastavro.writer(handle, schema, records, codec=codec, metadata=metadata)
            temporary.replace(path)
        for path in LAKE.rglob("*.json"):
            if path != marker:
                dump(path, replace(json.loads(path.read_text(encoding="utf-8"))))
        with sqlite3.connect(LAKE / "catalog.db") as connection:
            connection.execute(
                "UPDATE iceberg_tables SET metadata_location=replace(metadata_location, ?, ?), "
                "previous_metadata_location=replace(previous_metadata_location, ?, ?)",
                (old_uri, new_uri, old_uri, new_uri),
            )
        dump(marker, {**info, "lake_uri": new_uri})
    cat = catalog()
    print("silver.frontend", cat.load_table("silver.frontend").scan().to_arrow().num_rows)
    if cat.table_exists(TABLE):
        print(TABLE, cat.load_table(TABLE).scan().to_arrow().num_rows)


if __name__ == "__main__":
    main()
