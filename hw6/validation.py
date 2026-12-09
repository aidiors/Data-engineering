from pathlib import Path

from pyiceberg.table import Table
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import ROOT, dump, export
from storage import read_spark
from transforms import top10


def compare_hw3(
    spark: SparkSession, agg: DataFrame, old_gold: DataFrame, out: Path
) -> None:
    baseline = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(ROOT.parent / "hw3/output/salary_associations.csv"))
    )
    joined = baseline.alias("b").join(agg.alias("a"), ["k", "skills"], "left")
    detail = joined.select(
        "k",
        "skills",
        F.col("support_paid").alias("published_count"),
        "hw3_count",
        F.col("median_with").alias("published_median"),
        "hw3_median",
        "salary_count",
        "median_raw",
    )
    detail = detail.withColumn(
        "legacy_equal",
        (F.col("published_count") == F.col("hw3_count"))
        & (F.abs(F.col("published_median") - F.col("hw3_median")) < 1e-8),
    )
    export(detail.orderBy("k", "skills"), out / "hw3_comparison_all")
    assert detail.filter(~F.coalesce("legacy_equal", F.lit(False))).count() == 0
    new_top = top10(old_gold).select(
        "k", "skills", "rank", "salary_count", "median_salary"
    )
    top_compare = (
        new_top.join(
            agg.select("k", "skills", "hw3_count", "hw3_median"),
            ["k", "skills"],
            "left",
        )
        .join(
            baseline.select(
                "k",
                "skills",
                F.col("support_paid").alias("published_count"),
                F.col("median_with").alias("published_median"),
            ),
            ["k", "skills"],
            "left",
        )
        .withColumn(
            "legacy_equal",
            F.when(
                (~F.isnull(F.col("published_count"))),
                (F.col("published_count") == F.col("hw3_count"))
                & (F.abs(F.col("published_median") - F.col("hw3_median")) < 1e-8),
            ),
        )
    )
    export(top_compare.orderBy("k", "rank"), out / "hw3_top10_comparison")
    from pyspark.sql.window import Window

    legacy_top = baseline.withColumn(
        "rank",
        F.row_number().over(
            Window.partitionBy("k").orderBy(
                F.desc("median_with"), F.desc("support_paid"), "skills"
            )
        ),
    ).filter("rank <= 10")
    export(legacy_top.orderBy("k", "rank"), out / "hw3_published_top10_by_median")
    summary = {
        "published_groups": baseline.count(),
        "legacy_mismatches": 0,
        "new_definition_changed_groups": detail.filter(
            (F.col("published_count") != F.col("salary_count"))
            | (F.abs(F.col("published_median") - F.col("median_raw")) > 0.005)
        ).count(),
        "original_threshold": 20,
        "assignment_initial_threshold": 30,
        "ranking": "median descending, salary_count descending, skills ascending",
        "explanation": "HW3 uses net RUR, support 20 and complement 20. "
        "The new calculation includes gross, historical FX, salary range checks "
        "and support 30. The old definitions are reproduced separately.",
    }
    dump(out / "hw3_verification.json", summary)


def snapshots(
    table: Table, spark: SparkSession, out: Path
) -> tuple[DataFrame, DataFrame]:
    old = read_spark(spark, table, "hw3")
    new = read_spark(spark, table)
    a, b = old.alias("a"), new.alias("b")
    comparison = a.join(b, ["k", "skills"], "full").select(
        "k",
        "skills",
        F.col("a.salary_count").alias("old_count"),
        F.col("b.salary_count").alias("new_count"),
        F.col("a.median_salary").alias("old_median"),
        F.col("b.median_salary").alias("new_median"),
        (~F.equal_null(F.col("a.median_salary"), F.col("b.median_salary"))).alias(
            "changed"
        ),
    )
    assert (
        comparison.filter(~F.equal_null(F.col("old_count"), F.col("new_count"))).count()
        == 0
    )
    assert comparison.filter((F.col("old_count") >= 30) & F.col("changed")).count() == 0
    assert (
        comparison.filter(
            "changed AND NOT (new_count >= 10 AND new_count < 30)"
        ).count()
        == 0
    )
    export(comparison.filter("changed").orderBy("k", "skills"), out / "version_changes")
    export(
        comparison.groupBy("k")
        .agg(
            F.count("*").alias("groups"),
            F.sum(F.col("changed").cast("long")).alias("newly_available_medians"),
            F.count("old_median").alias("medians_at_30"),
            F.count("new_median").alias("medians_at_10"),
        )
        .orderBy("k"),
        out / "version_summary",
    )
    dump(out / "snapshots.json", table.inspect.snapshots().to_pylist())
    dump(out / "history.json", table.inspect.history().to_pylist())
    dump(out / "refs.json", table.inspect.refs().to_pylist())
    return old, new
