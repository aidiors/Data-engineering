import csv
import hashlib
import json
from datetime import datetime, timedelta
from pathlib import Path
from xml.etree import ElementTree as ET

import pyarrow as pa
import requests
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.table import Table
from pyiceberg.transforms import MonthTransform
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import ROOT, dump


def catalog(lake: Path) -> Catalog:
    lake.mkdir(parents=True, exist_ok=True)
    return load_catalog(
        "local",
        type="sql",
        uri=f"sqlite:///{(lake / 'catalog.db').as_posix()}",
        warehouse=(lake / "warehouse").as_uri(),
    )


def bronze_ingest(cat: Catalog, source: Path, out: Path) -> Table:
    digest = hashlib.file_digest(source.open("rb"), "sha256").hexdigest()
    expected = json.loads(
        (ROOT.parent / "hw3/output/manifest.json").read_text(encoding="utf-8")
    )["csv"]
    if digest != expected["sha256"]:
        raise ValueError(
            "CSV differs from the original HW3 input; use it_vacancies_2024.csv"
        )
    cat.create_namespace_if_not_exists("bronze")
    if cat.table_exists("bronze.vacancies"):
        tbl = cat.load_table("bronze.vacancies")
        if tbl.properties.get("source.sha256") != digest:
            raise ValueError("Existing bronze has a different input")
        if sum(tbl.inspect.data_files()["record_count"].to_pylist()) != 229388:
            raise ValueError(
                "Existing bronze is incomplete; rerun with a fresh --lake directory"
            )
        return tbl
    count = 0
    with source.open(encoding="utf-8-sig", newline="") as inp:
        reader = csv.DictReader(inp)
        if not reader.fieldnames:
            raise ValueError("CSV header is missing")
        schema = pa.schema([(name, pa.string()) for name in reader.fieldnames])
        tbl = cat.create_table(
            "bronze.vacancies",
            schema=schema,
            properties={"source.sha256": digest, "write.format.default": "parquet"},
        )
        batch = []
        for row in reader:
            if None in row or any(v is None for v in row.values()):
                raise ValueError(f"Malformed CSV record {count + len(batch) + 1}")
            batch.append(row)
            if len(batch) == 20000:
                tbl.append(pa.Table.from_pylist(batch, schema=schema))
                count += len(batch)
                batch.clear()
                print(f"bronze: {count}", flush=True)
        if batch:
            tbl.append(pa.Table.from_pylist(batch, schema=schema))
            count += len(batch)
    assert count == 229388
    dump(
        out / "source.json",
        {
            "file": source.name,
            "sha256": digest,
            "bytes": source.stat().st_size,
            "rows": count,
            "hw3_input_identical": True,
            "schema": str(schema),
        },
    )
    return tbl


def snapshot_id(table: Table, ref: str | None = None) -> int:
    if ref:
        return table.refs()[ref].snapshot_id
    snapshot = table.current_snapshot()
    if snapshot is None:
        raise ValueError("Table has no snapshot")
    return snapshot.snapshot_id


def read_spark(spark: SparkSession, table: Table, ref: str | None = None) -> DataFrame:
    tasks = list(table.scan(snapshot_id=snapshot_id(table, ref)).plan_files())
    if any(task.delete_files for task in tasks):
        raise NotImplementedError(
            "Row-delete files require a native Iceberg Spark reader"
        )
    return spark.read.parquet(*[task.file.file_path for task in tasks])


def write_iceberg(
    cat: Catalog,
    name: str,
    df: DataFrame,
    partition: bool = False,
    properties: dict[str, str] | None = None,
) -> Table:
    arrow = pa.Table.from_pandas(df.toPandas(), preserve_index=False)
    arrow = arrow.cast(
        pa.schema(
            [
                pa.field(f.name, pa.timestamp("us"))
                if pa.types.is_timestamp(f.type)
                else f
                for f in arrow.schema
            ]
        )
    )
    cat.create_namespace_if_not_exists(name.split(".")[0])
    if not cat.table_exists(name):
        table = cat.create_table(
            name, schema=arrow.schema, properties={"write.format.default": "parquet"}
        )
        if partition:
            with table.update_spec() as spec:
                spec.add_field("published_date", MonthTransform(), "published_month")
    else:
        table = cat.load_table(name)
    table.overwrite(arrow, snapshot_properties=properties or {})
    return table


def fetch_rates(bronze: DataFrame, out: Path) -> Path:
    path = out / "exchange_rates.csv"
    if path.exists():
        return path
    rows = (
        bronze.select(F.to_date("published_at").alias("d"))
        .agg(F.min("d"), F.max("d"))
        .first()
    )
    if rows is None or rows[0] is None or rows[1] is None:
        raise ValueError("Publication dates are missing")
    start, end = rows[0], rows[1]
    ids = {"USD": "R01235", "EUR": "R01239", "KZT": "R01335", "UZS": "R01717"}
    records = []
    for currency, cbr_id in ids.items():
        params = {
            "date_req1": (start - timedelta(days=14)).strftime("%d/%m/%Y"),
            "date_req2": end.strftime("%d/%m/%Y"),
            "VAL_NM_RQ": cbr_id,
        }
        response = requests.get(
            "https://www.cbr.ru/scripts/XML_dynamic.asp", params=params, timeout=90
        )
        response.raise_for_status()
        (out / f"cbr_{currency}.xml").write_bytes(response.content)
        rates = sorted(
            (
                datetime.strptime(r.attrib["Date"], "%d.%m.%Y").date(),
                float(r.findtext("Value", "").replace(",", "."))
                / int(r.findtext("Nominal", "")),
            )
            for r in ET.fromstring(response.content).findall("Record")
        )
        if not rates:
            raise ValueError(f"CBR returned no {currency} rates")
        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            effective = [r for r in rates if r[0] <= day]
            if not effective:
                raise ValueError(f"Missing historical rate for {currency} at {day}")
            rate_date, rate = effective[-1]
            records.append(
                {
                    "currency": currency,
                    "published_date": day.isoformat(),
                    "fx_rub": rate,
                    "fx_date": rate_date.isoformat(),
                }
            )
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    return path
