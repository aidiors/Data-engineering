"""Variant 8: local PySpark + PyIceberg/SQLite; run from any working directory."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from xml.etree import ElementTree as ET

import pyarrow as pa
import requests
from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import MonthTransform
from pyspark.sql import DataFrame, SparkSession, functions as F

ROOT = Path(__file__).resolve().parent
CONFIG = json.loads((ROOT.parent / "hw3/config.json").read_text(encoding="utf-8"))
csv.field_size_limit(2**31 - 1)
# Java's Unicode whitespace class plus Python's additional strip characters.
STRIP = r"^[\s\p{Z}\x{0085}\x{001C}-\x{001F}]+|[\s\p{Z}\x{0085}\x{001C}-\x{001F}]+$"


def dump(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def export(df: DataFrame, path: Path):
    """Only compact aggregates/evidence are collected to the driver."""
    rows = [r.asDict(recursive=True) for r in df.collect()]
    dump(path.with_suffix(".json"), rows)
    if rows:
        with path.with_suffix(".csv").open("w", encoding="utf-8-sig", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v
                             for k, v in row.items()} for row in rows)
    return rows


def catalog(lake: Path):
    lake.mkdir(parents=True, exist_ok=True)
    return load_catalog("local", type="sql", uri=f"sqlite:///{(lake / 'catalog.db').as_posix()}",
                        warehouse=(lake / "warehouse").as_uri())


def bronze_ingest(cat, source: Path, out: Path):
    digest = hashlib.file_digest(source.open("rb"), "sha256").hexdigest()
    expected = json.loads((ROOT.parent / "hw3/output/manifest.json").read_text(encoding="utf-8"))["csv"]
    if digest != expected["sha256"]:
        raise ValueError("CSV differs from the original HW3 input; use it_vacancies_2024.csv")
    cat.create_namespace_if_not_exists("bronze")
    if cat.table_exists("bronze.vacancies"):
        tbl = cat.load_table("bronze.vacancies")
        if tbl.properties.get("source.sha256") != digest:
            raise ValueError("Existing bronze has a different input")
        if sum(tbl.inspect.data_files()["record_count"].to_pylist()) != 229388:
            raise ValueError("Existing bronze is incomplete; rerun with a fresh --lake directory")
        return tbl
    count = 0
    with source.open(encoding="utf-8-sig", newline="") as inp:
        reader = csv.DictReader(inp)
        schema = pa.schema([(name, pa.string()) for name in reader.fieldnames])
        tbl = cat.create_table("bronze.vacancies", schema=schema,
                               properties={"source.sha256": digest, "write.format.default": "parquet"})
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
    dump(out / "source.json", {"file": source.name, "sha256": digest, "bytes": source.stat().st_size,
                               "rows": count, "hw3_input_identical": True, "schema": str(schema)})
    return tbl


def read_spark(spark, table, ref=None):
    """Read the files of an actual Iceberg snapshot planned by PyIceberg.

    This local adapter supports append/overwrite tables without row deletes.
    It fails explicitly for delete files rather than accidentally resurrecting rows.
    No directory globbing: unreferenced files and old snapshots are never included.
    """
    snapshot_id = table.refs()[ref].snapshot_id if ref else table.current_snapshot().snapshot_id
    tasks = list(table.scan(snapshot_id=snapshot_id).plan_files())
    if any(task.delete_files for task in tasks):
        raise NotImplementedError("Row-delete files require a native Iceberg Spark reader")
    return spark.read.parquet(*[task.file.file_path for task in tasks])


def write_iceberg(cat, name, df, out, partition=False, properties=None):
    # Silver/gold fit in driver memory; analytics and transformations remain in Spark.
    arrow = pa.Table.from_pandas(df.toPandas(), preserve_index=False)
    # Pandas produces nanosecond timestamps; Iceberg v2 stores microseconds.
    arrow = arrow.cast(pa.schema([pa.field(f.name, pa.timestamp("us")) if pa.types.is_timestamp(f.type)
                                  else f for f in arrow.schema]))
    cat.create_namespace_if_not_exists(name.split(".")[0])
    if not cat.table_exists(name):
        table = cat.create_table(name, schema=arrow.schema,
                                  properties={"write.format.default": "parquet"})
        if partition:
            with table.update_spec() as spec:
                spec.add_field("published_date", MonthTransform(), "published_month")
    else:
        table = cat.load_table(name)
    table.overwrite(arrow, snapshot_properties=properties or {})
    return table


def fetch_rates(bronze, out):
    """Freeze historical CBR rates and their effective dates for reproducibility."""
    path = out / "exchange_rates.csv"
    if path.exists():
        return path
    rows = bronze.select(F.to_date("published_at").alias("d")).agg(F.min("d"), F.max("d")).first()
    start, end = rows[0], rows[1]
    ids = {"USD": "R01235", "EUR": "R01239", "KZT": "R01335", "UZS": "R01717"}
    records = []
    for currency, cbr_id in ids.items():
        params = {"date_req1": (start - timedelta(days=14)).strftime("%d/%m/%Y"),
                  "date_req2": end.strftime("%d/%m/%Y"), "VAL_NM_RQ": cbr_id}
        response = requests.get("https://www.cbr.ru/scripts/XML_dynamic.asp", params=params, timeout=90)
        response.raise_for_status()
        (out / f"cbr_{currency}.xml").write_bytes(response.content)
        rates = sorted((datetime.strptime(r.attrib["Date"], "%d.%m.%Y").date(),
                        float(r.findtext("Value").replace(",", ".")) / int(r.findtext("Nominal")))
                       for r in ET.fromstring(response.content).findall("Record"))
        if not rates:
            raise ValueError(f"CBR returned no {currency} rates")
        for offset in range((end - start).days + 1):
            day = start + timedelta(days=offset)
            effective = [r for r in rates if r[0] <= day]
            if not effective:
                raise ValueError(f"Missing historical rate for {currency} at {day}")
            rate_date, rate = effective[-1]
            records.append({"currency": currency, "published_date": day.isoformat(),
                            "fx_rub": rate, "fx_date": rate_date.isoformat()})
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(records[0]))
        writer.writeheader()
        writer.writerows(records)
    return path


def segment():
    strip = lambda c: F.regexp_replace(F.col(c), STRIP, "")
    return (strip("role") == CONFIG["role"]) & F.lower("name").rlike(CONFIG["title_regex"])


def clean(bronze, rates, as_of, out):
    df = bronze.filter(segment())
    df = (df.withColumn("published_date", F.to_date("published_at"))
          .withColumn("published_ts", F.to_timestamp("published_at"))
          .withColumn("vacancy_id_num", F.expr("try_cast(vacancy_id as bigint)"))
          .withColumn("salary_from_num", F.expr("try_cast(nullif(salary_from, '') as double)"))
          .withColumn("salary_to_num", F.expr("try_cast(nullif(salary_to, '') as double)"))
          .withColumn("gross_bool", F.when(F.col("gross") == "true", True)
                      .when(F.col("gross") == "false", False))
          .withColumn("skills", F.array_sort(F.array_distinct(F.filter(
              F.transform(F.split(F.coalesce("key_skills", F.lit("")), ";"),
                          lambda x: F.lower(F.regexp_replace(x, STRIP, ""))), lambda x: x != "")))))
    df = df.join(F.broadcast(rates), ["currency", "published_date"], "left")
    df = (df.withColumn("fx_rub", F.when(F.col("currency") == "RUR", 1.0).otherwise(F.col("fx_rub")))
          .withColumn("fx_date", F.when(F.col("currency") == "RUR", F.col("published_date"))
                      .otherwise(F.col("fx_date"))))
    lo, hi = F.col("salary_from_num"), F.col("salary_to_num")
    present = (F.col("salary_from") != "") | (F.col("salary_to") != "")
    valid_bounds = ((F.col("salary_from") == "") | (lo.isNotNull() & ~F.isnan(lo) & (lo > 0) & (lo < float("inf")))) & \
                   ((F.col("salary_to") == "") | (hi.isNotNull() & ~F.isnan(hi) & (hi > 0) & (hi < float("inf")))) & \
                   (lo.isNull() | hi.isNull() | (lo <= hi))
    df = df.withColumn("salary_bounds_valid", valid_bounds)
    df = df.withColumn("salary_original", F.when(valid_bounds,
        F.when(lo.isNotNull() & hi.isNotNull(), (lo + hi) / 2).otherwise(F.coalesce(lo, hi))))
    # 2024 study assumption: resident, constant monthly pay, no deductions/other income.
    # Apply the annual 5m threshold to an annualized monthly estimate, then divide by 12.
    def net_rub(bound):
        rub = bound * F.col("fx_rub")
        tax = F.least(rub, F.lit(5_000_000 / 12)) * .13 + F.greatest(rub - 5_000_000 / 12, F.lit(0.0)) * .15
        return F.when(bound.isNull(), F.lit(None).cast("double")).otherwise(
            F.when(F.col("gross_bool"), rub - tax).otherwise(rub))
    df = df.withColumn("net_from_rub", net_rub(lo)).withColumn("net_to_rub", net_rub(hi))
    salary = F.when(lo.isNotNull() & hi.isNotNull(), (F.col("net_from_rub") + F.col("net_to_rub")) / 2) \
        .otherwise(F.coalesce("net_from_rub", "net_to_rub"))
    df = df.withColumn("salary_net_candidate", F.when(valid_bounds & F.col("gross_bool").isNotNull() &
                                                     F.col("fx_rub").isNotNull(), salary))
    # Preserve the old definition for an independent, like-for-like HW3 comparison.
    df = df.withColumn("salary_hw3", F.when(valid_bounds & (F.col("currency") == "RUR") &
                                             (F.col("gross") == "false"), F.col("salary_original")))
    # DQ1: Missing/invalid identity or title prevents attribution and safe counting.
    checks = {"required_fields": F.col("source").isNull() | (F.col("source") == "") | F.col("vacancy_id_num").isNull() |
              (F.trim("name") == "") | F.col("name").isNull(),
              # DQ2: Invalid/future publication dates corrupt monthly partitions and time split.
              "publication_date": F.col("published_date").isNull() | F.col("published_ts").isNull() |
              (F.col("published_date") > F.lit(as_of)),
              # DQ3: Non-numeric, negative, infinite or reversed bounds are not usable salary ranges.
              "salary_bounds": present & ~valid_bounds,
              # DQ4: Unknown gross/currency/rate would silently mix incompatible money units.
              "salary_unit": present & (F.col("gross_bool").isNull() | F.col("fx_rub").isNull()),
              # DQ5: Extreme net estimates often indicate a currency, period or typing mistake.
              "salary_range": F.col("salary_net_candidate").isNotNull() &
              ~F.col("salary_net_candidate").between(10000.0, 2000000.0),
              # DQ6: Blank/duplicate/untrimmed skills inflate combinations and vacancy counts.
              "skills_structure": (F.size("skills") != F.size(F.array_distinct("skills"))) |
              F.exists("skills", lambda x: (x == "") | (x != F.regexp_replace(x, STRIP, "")))}
    flags = df.select(*[F.sum(F.when(expr, 1).otherwise(0)).alias(name) for name, expr in checks.items()]).first().asDict()
    # DQ7: Repeated source/id would count the same vacancy multiple times; abort rather than choose arbitrarily.
    duplicates = df.groupBy("source", "vacancy_id").count().filter("count > 1").count()
    flags["duplicate_identity"] = duplicates
    assert duplicates == 0, "Duplicate vacancy identities; define an explicit deduplication policy"
    export(df.filter(checks["salary_bounds"] | checks["salary_unit"] | checks["salary_range"])
           .select("source", "vacancy_id", "name", "salary_from", "salary_to", "currency", "gross",
                   "salary_net_candidate"), out / "salary_anomalies")
    export(df.filter(checks["required_fields"] | checks["publication_date"])
           .select("source", "vacancy_id", "published_at", "name"), out / "quarantine")
    df = df.filter(~checks["required_fields"] & ~checks["publication_date"])
    df = df.withColumn("salary_net_rub", F.when(F.col("salary_net_candidate").between(10000.0, 2000000.0),
                                               F.round("salary_net_candidate", 2)))
    # Invalid salaries are nulled, not dropped: vacancies still contribute to demand counts.
    dump(out / "quality.json", {"failed_rows": flags, "as_of": as_of,
                                 "salary_failures_action": "salary_net_rub=NULL; keep vacancy",
                                 "identity_date_action": "quarantine", "duplicates_action": "abort"})
    assert flags["skills_structure"] == 0
    return df.select("source", "vacancy_id", "vacancy_id_num", "name", "role", "area",
                     "published_date", "published_ts", "skills", "salary_from_num", "salary_to_num",
                     "currency", "gross_bool", "fx_rub", "fx_date", "salary_original",
                     "salary_bounds_valid", "salary_hw3", "salary_net_rub", "experience")


def aggregate(silver):
    base = silver.select("source", "vacancy_id", "skills", "salary_net_rub", "salary_hw3")
    one = base.select("*", F.posexplode("skills").alias("i", "a"))
    two = one.select("*", F.posexplode("skills").alias("j", "b")).filter("i < j")
    three = two.select("*", F.posexplode("skills").alias("l", "c")).filter("j < l")
    def projection(df, names):
        return df.select(F.array(*names).alias("stack"), F.lit(len(names)).alias("k"),
                         "salary_net_rub", "salary_hw3")
    expanded = projection(one, ["a"]).unionByName(projection(two, ["a", "b"])) \
        .unionByName(projection(three, ["a", "b", "c"]))
    return (expanded.groupBy("k", "stack").agg(F.count("*").alias("vacancies"),
            F.count("salary_net_rub").alias("salary_count"), F.median("salary_net_rub").alias("median_raw"),
            F.count("salary_hw3").alias("hw3_count"), F.median("salary_hw3").alias("hw3_median"))
            .withColumn("skills", F.concat_ws(" + ", "stack")))


def gold_version(agg, threshold):
    return agg.select("k", "stack", "skills", "vacancies", "salary_count",
                      F.when(F.col("salary_count") >= threshold, F.col("median_raw")).alias("median_salary"),
                      F.lit(threshold).alias("min_salary_count"))


def top10(df):
    from pyspark.sql.window import Window
    window = Window.partitionBy("k").orderBy(F.desc("median_salary"), F.desc("salary_count"), F.asc("skills"))
    return (df.filter(F.col("median_salary").isNotNull()).withColumn("rank", F.row_number().over(window))
            .filter("rank <= 10").orderBy("k", "rank"))


def compare_hw3(spark, agg, old_gold, out):
    baseline = spark.read.option("header", True).option("inferSchema", True).csv(
        str(ROOT.parent / "hw3/output/salary_associations.csv"))
    # The published HW3 file contains only >=20 paid and >=20 complement observations.
    joined = baseline.alias("b").join(agg.alias("a"), ["k", "skills"], "left")
    detail = joined.select("k", "skills", F.col("support_paid").alias("published_count"), "hw3_count",
                           F.col("median_with").alias("published_median"), "hw3_median",
                           "salary_count", "median_raw")
    detail = detail.withColumn("legacy_equal", (F.col("published_count") == F.col("hw3_count")) &
                               (F.abs(F.col("published_median") - F.col("hw3_median")) < 1e-8))
    export(detail.orderBy("k", "skills"), out / "hw3_comparison_all")
    assert detail.filter(~F.coalesce("legacy_equal", F.lit(False))).count() == 0
    new_top = top10(old_gold).select("k", "skills", "rank", "salary_count", "median_salary")
    top_compare = (new_top.join(agg.select("k", "skills", "hw3_count", "hw3_median"), ["k", "skills"], "left")
                   .join(baseline.select("k", "skills", F.col("support_paid").alias("published_count"),
                                         F.col("median_with").alias("published_median")), ["k", "skills"], "left")
                   .withColumn("legacy_equal", F.when(F.col("published_count").isNotNull(),
                       (F.col("published_count") == F.col("hw3_count")) &
                       (F.abs(F.col("published_median") - F.col("hw3_median")) < 1e-8))))
    export(top_compare.orderBy("k", "rank"), out / "hw3_top10_comparison")
    from pyspark.sql.window import Window
    legacy_top = (baseline.withColumn("rank", F.row_number().over(Window.partitionBy("k").orderBy(
        F.desc("median_with"), F.desc("support_paid"), "skills"))).filter("rank <= 10"))
    export(legacy_top.orderBy("k", "rank"), out / "hw3_published_top10_by_median")
    summary = {"published_groups": baseline.count(), "legacy_mismatches": 0,
               "new_definition_changed_groups": detail.filter(
                   (F.col("published_count") != F.col("salary_count")) |
                   (F.abs(F.col("published_median") - F.col("median_raw")) > .005)).count(),
               "original_threshold": 20, "assignment_initial_threshold": 30,
               "ranking": "median descending, salary_count descending, skills ascending",
               "explanation": "HW3: net RUR only, threshold 20, ranked by delta vs complement. "
               "Current assignment: gross converted to net, historical FX, DQ range, threshold 30, "
               "ranked by median. Legacy recomputation uses HW3's exact salary and skill definitions."}
    dump(out / "hw3_verification.json", summary)


def snapshots(table, spark, out):
    # Reading by NAME resolves the immutable ref from Iceberg, never a hard-coded snapshot id.
    old = read_spark(spark, table, "hw3")
    new = read_spark(spark, table)
    a, b = old.alias("a"), new.alias("b")
    comparison = a.join(b, ["k", "skills"], "full").select("k", "skills",
        F.col("a.salary_count").alias("old_count"), F.col("b.salary_count").alias("new_count"),
        F.col("a.median_salary").alias("old_median"), F.col("b.median_salary").alias("new_median"),
        (~F.col("a.median_salary").eqNullSafe(F.col("b.median_salary"))).alias("changed"))
    assert comparison.filter(~F.col("old_count").eqNullSafe(F.col("new_count"))).count() == 0
    assert comparison.filter((F.col("old_count") >= 30) & F.col("changed")).count() == 0
    assert comparison.filter("changed AND NOT (new_count >= 10 AND new_count < 30)").count() == 0
    export(comparison.filter("changed").orderBy("k", "skills"), out / "version_changes")
    export(comparison.groupBy("k").agg(F.count("*").alias("groups"),
        F.sum(F.col("changed").cast("long")).alias("newly_available_medians"),
        F.count("old_median").alias("medians_at_30"), F.count("new_median").alias("medians_at_10"))
        .orderBy("k"), out / "version_summary")
    dump(out / "snapshots.json", table.inspect.snapshots().to_pylist())
    dump(out / "history.json", table.inspect.history().to_pylist())
    dump(out / "refs.json", table.inspect.refs().to_pylist())
    return old, new


def train_model(bronze, out):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import HashingTF, IDF, RegexTokenizer
    from pyspark.ml.functions import vector_to_array
    # Labels follow the variant; features use DESCRIPTION ONLY (no title/role/skills).
    data = bronze.select("source", "vacancy_id", F.to_date("published_at").alias("d"),
        F.when(segment(), 1.0).otherwise(0.0).alias("label"),
        F.lower(F.regexp_replace(F.coalesce("description", F.lit("")), "<[^>]+>", " ")).alias("text"))
    invalid = data.filter(F.col("d").isNull()).count()
    assert invalid == 0
    months = sorted(r[0] for r in data.select(F.date_format("d", "yyyy-MM").alias("month")).distinct().collect())
    holdout = months[-2:]
    test_start = date.fromisoformat(holdout[0] + "-01")
    train = data.filter(F.col("d") < F.lit(test_start)).cache()
    test = data.filter(F.col("d") >= F.lit(test_start)).cache()
    counts = {int(r.label): r["count"] for r in train.groupBy("label").count().collect()}
    train = train.withColumn("weight", F.when(F.col("label") == 1, sum(counts.values()) / (2 * counts[1]))
                             .otherwise(sum(counts.values()) / (2 * counts[0])))
    # IDF and classifier are fitted on train only; holdout is used once for final scoring.
    pipeline = Pipeline(stages=[RegexTokenizer(inputCol="text", outputCol="words", pattern=r"[^\p{L}\p{N}+#.]+", minTokenLength=2),
        HashingTF(inputCol="words", outputCol="tf", numFeatures=32768),
        IDF(inputCol="tf", outputCol="features", minDocFreq=3),
        LogisticRegression(maxIter=40, regParam=.05, elasticNetParam=0.0, weightCol="weight", threshold=.5)])
    model = pipeline.fit(train)
    predictions = model.transform(test).cache()
    cells = {(int(r.label), int(r.prediction)): r["count"] for r in predictions.groupBy("label", "prediction").count().collect()}
    tp, fp, tn, fn = (cells.get(key, 0) for key in [(1, 1), (0, 1), (0, 0), (1, 0)])
    precision = tp / (tp + fp) if tp + fp else 0
    recall = tp / (tp + fn) if tp + fn else 0
    metrics = {"train_months": months[:-2], "test_months": holdout, "test_start": test_start,
        "train_rows": sum(counts.values()), "train_positive": counts[1], "test_rows": tp + fp + tn + fn,
        "test_positive": tp + fn, "tp": tp, "fp": fp, "tn": tn, "fn": fn,
        "precision": precision, "recall": recall,
        "positive_f1": 2 * precision * recall / (precision + recall) if precision + recall else 0,
        "accuracy": (tp + tn) / (tp + fp + tn + fn),
        "majority_baseline_accuracy": (tn + fp) / (tp + fp + tn + fn),
        "majority_baseline_positive_f1": 0, "random_baseline_pr_auc": (tp + fn) / (tp + fp + tn + fn),
        "roc_auc": BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(predictions),
        "pr_auc": BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(predictions),
        "features": "HTML-stripped description only; 32768 hashed TF-IDF features",
        "threshold": .5, "idf_fit": "training months only", "label": CONFIG["title_regex"]}
    dump(out / "ml_metrics.json", metrics)
    model.write().overwrite().save(str(out / "model"))
    export(predictions.select("source", "vacancy_id", "d", "label", "prediction",
        vector_to_array("probability")[1].alias("probability_frontend")).orderBy("source", "vacancy_id"),
        out / "ml_predictions")
    predictions.unpersist()
    test.unpersist()
    train.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--lake", type=Path, default=ROOT / "lake")
    parser.add_argument("--out", type=Path, default=ROOT / "artifacts")
    parser.add_argument("--as-of", default=date.today().isoformat())
    parser.add_argument("--skip-ml", action="store_true", help="Debug only; full submission includes ML")
    args = parser.parse_args()
    args.csv, args.lake, args.out = args.csv.resolve(), args.lake.resolve(), args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    cat = catalog(args.lake)
    bronze_table = bronze_ingest(cat, args.csv, args.out)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    spark = (SparkSession.builder.master("local[4]").appName("Frontend-Iceberg-HW6")
             .config("spark.driver.memory", "6g").config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze = read_spark(spark, bronze_table)
        rates_path = fetch_rates(bronze, args.out)
        rates = spark.read.option("header", True).schema("currency string, published_date date, fx_rub double, fx_date date").csv(str(rates_path))
        silver_df = clean(bronze, rates, date.fromisoformat(args.as_of), args.out).cache()
        silver_table = write_iceberg(cat, "silver.frontend", silver_df, args.out, partition=True)
        # Downstream calculations read the committed Iceberg silver table.
        silver = read_spark(spark, silver_table).cache()
        export(silver.groupBy(F.date_format("published_date", "yyyy-MM").alias("month"))
               .agg(F.count("*").alias("vacancies"), F.count("salary_net_rub").alias("salary_count"))
               .orderBy("month"), args.out / "silver_months")
        dump(args.out / "silver_partitions.json", silver_table.inspect.partitions().to_pylist())
        dump(args.out / "silver_schema.json", silver_table.schema().model_dump(mode="json"))
        agg = aggregate(silver).cache()
        agg.count()
        gold_table = write_iceberg(cat, "gold.skill_salaries", gold_version(agg, 30), args.out,
                                   properties={"salary.threshold": "30", "version.label": "hw3"})
        # On repeat runs update the tag explicitly to the newly computed initial version.
        if "hw3" in gold_table.refs():
            gold_table.manage_snapshots().remove_tag("hw3").commit()
        gold_table.manage_snapshots().create_tag(gold_table.current_snapshot().snapshot_id, "hw3").commit()
        compare_hw3(spark, agg, read_spark(spark, gold_table, "hw3"), args.out)
        gold_table = write_iceberg(cat, "gold.skill_salaries", gold_version(agg, 10), args.out,
                                   properties={"salary.threshold": "10", "version.label": "threshold10"})
        old, new = snapshots(gold_table, spark, args.out)
        export(top10(old), args.out / "top10_threshold30")
        export(top10(new), args.out / "top10_threshold10")
        export(silver.groupBy("currency", "gross_bool").agg(F.count("*").alias("vacancies"),
            F.count("salary_net_rub").alias("salary_count")), args.out / "salary_population")
        dump(args.out / "run.json", {"spark": spark.version, "python": sys.version, "as_of": args.as_of,
            "bronze_rows": bronze.count(), "silver_rows": silver.count(), "gold_groups": new.count(),
            "silver_paid": silver.filter("salary_net_rub is not null").count(),
            "bronze_snapshot": bronze_table.current_snapshot().snapshot_id,
            "silver_snapshot": silver_table.current_snapshot().snapshot_id,
            "hw3_snapshot": gold_table.refs()["hw3"].snapshot_id,
            "current_snapshot": gold_table.current_snapshot().snapshot_id,
            "started_from_hw3_commit": "f1abea89658dd42f1613faf291a28b0caa8e5432", "ml_included": not args.skip_ml})
        agg.unpersist()
        silver.unpersist()
        silver_df.unpersist()
        if not args.skip_ml:
            train_model(bronze, args.out)
        print("SUCCESS: bronze / silver / gold / hw3 tag / threshold10 / ML", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
