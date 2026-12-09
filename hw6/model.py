from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import CONFIG, dump, export
from transforms import segment


def train_model(bronze: DataFrame, out: Path) -> None:
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.ml.feature import IDF, HashingTF, RegexTokenizer
    from pyspark.ml.functions import vector_to_array

    data = bronze.select(
        "source",
        "vacancy_id",
        F.to_date("published_at").alias("d"),
        F.when(segment(), 1.0).otherwise(0.0).alias("label"),
        F.lower(
            F.regexp_replace(F.coalesce("description", F.lit("")), "<[^>]+>", " ")
        ).alias("text"),
    )
    invalid = data.filter(F.isnull(F.col("d"))).count()
    assert invalid == 0
    months = sorted(
        r[0]
        for r in data.select(F.date_format("d", "yyyy-MM").alias("month"))
        .distinct()
        .collect()
    )
    holdout = months[-2:]
    test_start = date.fromisoformat(holdout[0] + "-01")
    train = data.filter(F.col("d") < F.lit(test_start)).cache()
    test = data.filter(F.col("d") >= F.lit(test_start)).cache()
    counts = {
        int(r.label): r["count"] for r in train.groupBy("label").count().collect()
    }
    train = train.withColumn(
        "weight",
        F.when(F.col("label") == 1, sum(counts.values()) / (2 * counts[1])).otherwise(
            sum(counts.values()) / (2 * counts[0])
        ),
    )
    pipeline = Pipeline(
        stages=[
            RegexTokenizer(
                inputCol="text",
                outputCol="words",
                pattern=r"[^\p{L}\p{N}+#.]+",
                minTokenLength=2,
            ),
            HashingTF(inputCol="words", outputCol="tf", numFeatures=32768),
            IDF(inputCol="tf", outputCol="features", minDocFreq=3),
            LogisticRegression(
                maxIter=40,
                regParam=0.05,
                elasticNetParam=0.0,
                weightCol="weight",
                threshold=0.5,
            ),
        ]
    )
    model = pipeline.fit(train)
    predictions = model.transform(test).cache()
    cells = {
        (int(r.label), int(r.prediction)): r["count"]
        for r in predictions.groupBy("label", "prediction").count().collect()
    }
    tp, fp, tn, fn = (cells.get(key, 0) for key in [(1, 1), (0, 1), (0, 0), (1, 0)])
    precision = tp / (tp + fp) if tp + fp else 0
    recall = tp / (tp + fn) if tp + fn else 0
    metrics = {
        "train_months": months[:-2],
        "test_months": holdout,
        "test_start": test_start,
        "train_rows": sum(counts.values()),
        "train_positive": counts[1],
        "test_rows": tp + fp + tn + fn,
        "test_positive": tp + fn,
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "precision": precision,
        "recall": recall,
        "positive_f1": 2 * precision * recall / (precision + recall)
        if precision + recall
        else 0,
        "accuracy": (tp + tn) / (tp + fp + tn + fn),
        "majority_baseline_accuracy": (tn + fp) / (tp + fp + tn + fn),
        "majority_baseline_positive_f1": 0,
        "random_baseline_pr_auc": (tp + fn) / (tp + fp + tn + fn),
        "roc_auc": BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(
            predictions
        ),
        "pr_auc": BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(
            predictions
        ),
        "features": "HTML-stripped description only; 32768 hashed TF-IDF features",
        "threshold": 0.5,
        "idf_fit": "training months only",
        "label": CONFIG["title_regex"],
    }
    dump(out / "ml_metrics.json", metrics)
    model.write().overwrite().save(str(out / "model"))
    export(
        predictions.select(
            "source",
            "vacancy_id",
            "d",
            "label",
            "prediction",
            vector_to_array(F.col("probability"))[1].alias("probability_frontend"),
        ).orderBy("source", "vacancy_id"),
        out / "ml_predictions",
    )
    predictions.unpersist()
    test.unpersist()
    train.unpersist()
