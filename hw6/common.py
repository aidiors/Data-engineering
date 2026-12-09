import csv
import json
from pathlib import Path

from pyspark.sql import DataFrame

ROOT = Path(__file__).resolve().parent
CONFIG = json.loads((ROOT.parent / "hw3/config.json").read_text(encoding="utf-8"))
csv.field_size_limit(2**31 - 1)
STRIP = r"^[\s\p{Z}\x{0085}\x{001C}-\x{001F}]+|[\s\p{Z}\x{0085}\x{001C}-\x{001F}]+$"


def dump(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )


def export(df: DataFrame, path: Path):
    rows = [r.asDict(recursive=True) for r in df.collect()]
    dump(path.with_suffix(".json"), rows)
    if rows:
        with path.with_suffix(".csv").open(
            "w", encoding="utf-8-sig", newline=""
        ) as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(
                {
                    k: json.dumps(v, ensure_ascii=False)
                    if isinstance(v, (list, dict))
                    else v
                    for k, v in row.items()
                }
                for row in rows
            )
    return rows
