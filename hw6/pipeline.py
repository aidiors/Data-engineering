import argparse
import os
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import ROOT, dump, export
from model import train_model
from storage import (
    bronze_ingest,
    catalog,
    fetch_rates,
    read_spark,
    snapshot_id,
    write_iceberg,
)
from transforms import aggregate, clean, gold_version, top10
from validation import compare_hw3, snapshots


def main():
    parser = argparse.ArgumentParser(description="Frontend vacancies")
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--lake", type=Path, default=ROOT / "lake")
    parser.add_argument("--out", type=Path, default=ROOT / "artifacts")
    parser.add_argument("--as-of", default=date.today().isoformat())
    parser.add_argument(
        "--skip-ml", action="store_true", help="Debug only; full submission includes ML"
    )
    args = parser.parse_args()
    args.csv, args.lake, args.out = (
        args.csv.resolve(),
        args.lake.resolve(),
        args.out.resolve(),
    )
    args.out.mkdir(parents=True, exist_ok=True)
    cat = catalog(args.lake)
    bronze_table = bronze_ingest(cat, args.csv, args.out)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("Frontend-Iceberg-HW6")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze = read_spark(spark, bronze_table)
        rates_path = fetch_rates(bronze, args.out)
        rates = (
            spark.read.option("header", True)
            .schema("currency string, published_date date, fx_rub double, fx_date date")
            .csv(str(rates_path))
        )
        silver_df = clean(
            bronze, rates, date.fromisoformat(args.as_of), args.out
        ).cache()
        silver_table = write_iceberg(cat, "silver.frontend", silver_df, partition=True)
        silver = read_spark(spark, silver_table).cache()
        export(
            silver.groupBy(F.date_format("published_date", "yyyy-MM").alias("month"))
            .agg(
                F.count("*").alias("vacancies"),
                F.count("salary_net_rub").alias("salary_count"),
            )
            .orderBy("month"),
            args.out / "silver_months",
        )
        dump(
            args.out / "silver_partitions.json",
            silver_table.inspect.partitions().to_pylist(),
        )
        dump(
            args.out / "silver_schema.json",
            silver_table.schema().model_dump(mode="json"),
        )
        agg = aggregate(silver).cache()
        agg.count()
        gold_table = write_iceberg(
            cat,
            "gold.skill_salaries",
            gold_version(agg, 30),
            properties={"salary.threshold": "30", "version.label": "hw3"},
        )
        if "hw3" in gold_table.refs():
            gold_table.manage_snapshots().remove_tag("hw3").commit()
        gold_table.manage_snapshots().create_tag(
            snapshot_id(gold_table), "hw3"
        ).commit()
        compare_hw3(spark, agg, read_spark(spark, gold_table, "hw3"), args.out)
        gold_table = write_iceberg(
            cat,
            "gold.skill_salaries",
            gold_version(agg, 10),
            properties={"salary.threshold": "10", "version.label": "threshold10"},
        )
        old, new = snapshots(gold_table, spark, args.out)
        export(top10(old), args.out / "top10_threshold30")
        export(top10(new), args.out / "top10_threshold10")
        export(
            silver.groupBy("currency", "gross_bool").agg(
                F.count("*").alias("vacancies"),
                F.count("salary_net_rub").alias("salary_count"),
            ),
            args.out / "salary_population",
        )
        dump(
            args.out / "run.json",
            {
                "spark": spark.version,
                "python": sys.version,
                "as_of": args.as_of,
                "bronze_rows": bronze.count(),
                "silver_rows": silver.count(),
                "gold_groups": new.count(),
                "silver_paid": silver.filter("salary_net_rub is not null").count(),
                "bronze_snapshot": snapshot_id(bronze_table),
                "silver_snapshot": snapshot_id(silver_table),
                "hw3_snapshot": gold_table.refs()["hw3"].snapshot_id,
                "current_snapshot": snapshot_id(gold_table),
                "started_from_hw3_commit": "f1abea89658dd42f1613faf291a28b0caa8e5432",
                "ml_included": not args.skip_ml,
            },
        )
        agg.unpersist()
        silver.unpersist()
        silver_df.unpersist()
        if not args.skip_ml:
            train_model(bronze, args.out)
        print(
            "SUCCESS: bronze / silver / gold / hw3 tag / threshold10 / ML", flush=True
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
