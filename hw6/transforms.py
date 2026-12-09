from datetime import date
from pathlib import Path

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common import CONFIG, STRIP, dump, export


def segment() -> Column:
    def strip(column):
        return F.regexp_replace(F.col(column), STRIP, "")

    return (strip("role") == CONFIG["role"]) & F.lower("name").rlike(
        CONFIG["title_regex"]
    )


def clean(bronze: DataFrame, rates: DataFrame, as_of: date, out: Path) -> DataFrame:
    df = bronze.filter(segment())
    df = (
        df.withColumn("published_date", F.to_date("published_at"))
        .withColumn("published_ts", F.to_timestamp("published_at"))
        .withColumn("vacancy_id_num", F.expr("try_cast(vacancy_id as bigint)"))
        .withColumn(
            "salary_from_num", F.expr("try_cast(nullif(salary_from, '') as double)")
        )
        .withColumn(
            "salary_to_num", F.expr("try_cast(nullif(salary_to, '') as double)")
        )
        .withColumn(
            "gross_bool",
            F.when(F.col("gross") == "true", True).when(
                F.col("gross") == "false", False
            ),
        )
        .withColumn(
            "skills",
            F.array_sort(
                F.array_distinct(
                    F.filter(
                        F.transform(
                            F.split(F.coalesce("key_skills", F.lit("")), ";"),
                            lambda x: F.lower(F.regexp_replace(x, STRIP, "")),
                        ),
                        lambda x: x != "",
                    )
                )
            ),
        )
    )
    df = df.join(F.broadcast(rates), ["currency", "published_date"], "left")
    df = df.withColumn(
        "fx_rub", F.when(F.col("currency") == "RUR", 1.0).otherwise(F.col("fx_rub"))
    ).withColumn(
        "fx_date",
        F.when(F.col("currency") == "RUR", F.col("published_date")).otherwise(
            F.col("fx_date")
        ),
    )
    lo, hi = F.col("salary_from_num"), F.col("salary_to_num")
    present = (F.col("salary_from") != "") | (F.col("salary_to") != "")
    valid_bounds = (
        (
            (F.col("salary_from") == "")
            | ((~F.isnull(lo)) & ~F.isnan(lo) & (lo > 0) & (lo < float("inf")))
        )
        & (
            (F.col("salary_to") == "")
            | ((~F.isnull(hi)) & ~F.isnan(hi) & (hi > 0) & (hi < float("inf")))
        )
        & (F.isnull(lo) | F.isnull(hi) | (lo <= hi))
    )
    df = df.withColumn("salary_bounds_valid", valid_bounds)
    df = df.withColumn(
        "salary_original",
        F.when(
            valid_bounds,
            F.when((~F.isnull(lo)) & (~F.isnull(hi)), (lo + hi) / 2).otherwise(
                F.coalesce(lo, hi)
            ),
        ),
    )

    def net_rub(bound):
        rub = bound * F.col("fx_rub")
        tax = (
            F.least(rub, F.lit(5_000_000 / 12)) * 0.13
            + F.greatest(rub - 5_000_000 / 12, F.lit(0.0)) * 0.15
        )
        return F.when(F.isnull(bound), F.lit(None).cast("double")).otherwise(
            F.when(F.col("gross_bool"), rub - tax).otherwise(rub)
        )

    df = df.withColumn("net_from_rub", net_rub(lo)).withColumn(
        "net_to_rub", net_rub(hi)
    )
    salary = F.when(
        (~F.isnull(lo)) & (~F.isnull(hi)),
        (F.col("net_from_rub") + F.col("net_to_rub")) / 2,
    ).otherwise(F.coalesce("net_from_rub", "net_to_rub"))
    df = df.withColumn(
        "salary_net_candidate",
        F.when(
            valid_bounds
            & (~F.isnull(F.col("gross_bool")))
            & (~F.isnull(F.col("fx_rub"))),
            salary,
        ),
    )
    df = df.withColumn(
        "salary_hw3",
        F.when(
            valid_bounds & (F.col("currency") == "RUR") & (F.col("gross") == "false"),
            F.col("salary_original"),
        ),
    )
    # DQ1: Пустые source, ID и название мешают определить и посчитать вакансию.
    checks = {
        "required_fields": F.isnull(F.col("source"))
        | (F.col("source") == "")
        | F.isnull(F.col("vacancy_id_num"))
        | (F.trim("name") == "")
        | F.isnull(F.col("name")),
        # DQ2: Ошибочная или будущая дата искажает месяцы и разделение для ML.
        "publication_date": F.isnull(F.col("published_date"))
        | F.isnull(F.col("published_ts"))
        | (F.col("published_date") > F.lit(as_of)),
        # DQ3: Отрицательные, бесконечные и обратные границы не задают верный интервал.
        "salary_bounds": present & ~valid_bounds,
        # DQ4: Без gross и курса нельзя привести суммы к одной валюте и налоговой базе.
        "salary_unit": present
        & (F.isnull(F.col("gross_bool")) | F.isnull(F.col("fx_rub"))),
        # DQ5: Сумма вне диапазона ловит ошибки единиц, валюты и порядка величины.
        "salary_range": (~F.isnull(F.col("salary_net_candidate")))
        & ~F.col("salary_net_candidate").between(10000.0, 2000000.0),
        # DQ6: Пустые и повторные навыки завышают число комбинаций одной вакансии.
        "skills_structure": (F.size("skills") != F.size(F.array_distinct("skills")))
        | F.exists(
            "skills", lambda x: (x == "") | (x != F.regexp_replace(x, STRIP, ""))
        ),
    }
    counts = df.select(
        *[
            F.sum(F.when(expr, 1).otherwise(0)).alias(name)
            for name, expr in checks.items()
        ]
    ).first()
    assert counts is not None
    flags = counts.asDict()
    # DQ7: Повтор source/ID увеличивает число вакансий, поэтому расчёт прекращается.
    duplicates = df.groupBy("source", "vacancy_id").count().filter("count > 1").count()
    flags["duplicate_identity"] = duplicates
    assert duplicates == 0, (
        "Duplicate vacancy identities; define an explicit deduplication policy"
    )
    export(
        df.filter(
            checks["salary_bounds"] | checks["salary_unit"] | checks["salary_range"]
        ).select(
            "source",
            "vacancy_id",
            "name",
            "salary_from",
            "salary_to",
            "currency",
            "gross",
            "salary_net_candidate",
        ),
        out / "salary_anomalies",
    )
    export(
        df.filter(checks["required_fields"] | checks["publication_date"]).select(
            "source", "vacancy_id", "published_at", "name"
        ),
        out / "quarantine",
    )
    df = df.filter(~checks["required_fields"] & ~checks["publication_date"])
    df = df.withColumn(
        "salary_net_rub",
        F.when(
            F.col("salary_net_candidate").between(10000.0, 2000000.0),
            F.round("salary_net_candidate", 2),
        ),
    )
    dump(
        out / "quality.json",
        {
            "failed_rows": flags,
            "as_of": as_of,
            "salary_failures_action": "salary_net_rub=NULL; keep vacancy",
            "identity_date_action": "quarantine",
            "duplicates_action": "abort",
        },
    )
    assert flags["skills_structure"] == 0
    return df.select(
        "source",
        "vacancy_id",
        "vacancy_id_num",
        "name",
        "role",
        "area",
        "published_date",
        "published_ts",
        "skills",
        "salary_from_num",
        "salary_to_num",
        "currency",
        "gross_bool",
        "fx_rub",
        "fx_date",
        "salary_original",
        "salary_bounds_valid",
        "salary_hw3",
        "salary_net_rub",
        "experience",
    )


def aggregate(silver: DataFrame) -> DataFrame:
    base = silver.select(
        "source", "vacancy_id", "skills", "salary_net_rub", "salary_hw3"
    )
    one = base.select("*", F.posexplode("skills").alias("i", "a"))
    two = one.select("*", F.posexplode("skills").alias("j", "b")).filter("i < j")
    three = two.select("*", F.posexplode("skills").alias("l", "c")).filter("j < l")

    def projection(df, names):
        return df.select(
            F.array(*names).alias("stack"),
            F.lit(len(names)).alias("k"),
            "salary_net_rub",
            "salary_hw3",
        )

    expanded = (
        projection(one, ["a"])
        .unionByName(projection(two, ["a", "b"]))
        .unionByName(projection(three, ["a", "b", "c"]))
    )
    return (
        expanded.groupBy("k", "stack")
        .agg(
            F.count("*").alias("vacancies"),
            F.count("salary_net_rub").alias("salary_count"),
            F.median("salary_net_rub").alias("median_raw"),
            F.count("salary_hw3").alias("hw3_count"),
            F.median("salary_hw3").alias("hw3_median"),
        )
        .withColumn("skills", F.concat_ws(" + ", "stack"))
    )


def gold_version(agg: DataFrame, threshold: int) -> DataFrame:
    return agg.select(
        "k",
        "stack",
        "skills",
        "vacancies",
        "salary_count",
        F.when(F.col("salary_count") >= threshold, F.col("median_raw")).alias(
            "median_salary"
        ),
        F.lit(threshold).alias("min_salary_count"),
    )


def top10(df: DataFrame) -> DataFrame:
    from pyspark.sql.window import Window

    window = Window.partitionBy("k").orderBy(
        F.desc("median_salary"), F.desc("salary_count"), F.asc("skills")
    )
    return (
        df.filter(~F.isnull(F.col("median_salary")))
        .withColumn("rank", F.row_number().over(window))
        .filter("rank <= 10")
        .orderBy("k", "rank")
    )
