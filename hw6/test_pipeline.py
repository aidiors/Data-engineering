import os
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from storage import catalog, read_spark, snapshot_id, write_iceberg
from transforms import aggregate, clean, gold_version


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
        os.environ["PYSPARK_PYTHON"] = sys.executable
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("hw6-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_salary_normalization_and_quality_policy(self):
        rows = []

        def add(i, lo, hi="", currency="RUR", gross="false", published="2024-01-15"):
            rows.append(
                (
                    "hh",
                    str(i),
                    "Frontend developer",
                    "Программист, разработчик",
                    "Москва",
                    published,
                    " React ; react;\tSQL\u00a0 ;",
                    lo,
                    hi,
                    currency,
                    gross,
                    "1-3",
                )
            )

        add(1, "100000", gross="true")
        add(2, "1000", currency="USD")
        add(3, "200000", "100000")
        add(4, "5000")
        add(5, "100000", published="2099-01-01")
        add(6, "", "200000")
        add(7, "500000", gross="true")
        add(8, "NaN")
        add(9, "100000", gross="unknown")
        raw = self.spark.createDataFrame(
            rows,
            "source string, vacancy_id string, name string, role string, "
            "area string, published_at string, key_skills string, "
            "salary_from string, salary_to string, currency string, "
            "gross string, experience string",
        )
        rates = self.spark.createDataFrame(
            [("USD", date(2024, 1, 15), 90.0, date(2024, 1, 13))],
            "currency string, published_date date, fx_rub double, fx_date date",
        )
        with tempfile.TemporaryDirectory() as tmp:
            actual = {
                r.vacancy_id: r.asDict()
                for r in clean(raw, rates, date(2026, 12, 9), Path(tmp)).collect()
            }
        self.assertNotIn("5", actual)
        self.assertEqual(actual["1"]["salary_net_rub"], 87000)
        self.assertEqual(actual["2"]["salary_net_rub"], 90000)
        self.assertIsNone(actual["3"]["salary_net_rub"])
        self.assertIsNone(actual["4"]["salary_net_rub"])
        self.assertEqual(actual["6"]["salary_net_rub"], 200000)
        self.assertAlmostEqual(actual["7"]["salary_net_rub"], 433333.33)
        self.assertIsNone(actual["8"]["salary_net_rub"])
        self.assertIsNone(actual["9"]["salary_net_rub"])
        self.assertEqual(actual["1"]["skills"], ["react", "sql"])
        self.assertIsNone(actual["1"]["salary_hw3"])

    def test_vacancy_combinations_include_unpaid_and_exact_even_median(self):
        df = self.spark.createDataFrame(
            [
                ("hh", "1", ["a", "b", "c"], 10000.0, 10000.0),
                ("hh", "2", ["a", "b"], 20000.0, 20000.0),
                ("hh", "3", ["a", "b"], None, None),
            ],
            "source string, vacancy_id string, skills array<string>, "
            "salary_net_rub double, salary_hw3 double",
        )
        rows = {r.skills: r for r in aggregate(df).collect()}
        self.assertEqual(len(rows), 7)
        self.assertEqual(rows["a + b"].vacancies, 3)
        self.assertEqual(rows["a + b"].salary_count, 2)
        self.assertEqual(rows["a + b"].median_raw, 15000)
        self.assertEqual(rows["a + b + c"].vacancies, 1)

    def test_threshold_uses_paid_count_and_inclusive_boundaries(self):
        agg = self.spark.createDataFrame(
            [(1, [str(n)], str(n), 100, n, 12345.0) for n in [9, 10, 29, 30]],
            "k int, stack array<string>, skills string, vacancies long, "
            "salary_count long, median_raw double",
        )
        a = {r.salary_count: r.median_salary for r in gold_version(agg, 30).collect()}
        b = {r.salary_count: r.median_salary for r in gold_version(agg, 10).collect()}
        self.assertEqual(a, {9: None, 10: None, 29: None, 30: 12345.0})
        self.assertEqual(b, {9: None, 10: 12345.0, 29: 12345.0, 30: 12345.0})

    def test_iceberg_sqlite_month_partition_and_tag_survive_overwrite(self):
        df = self.spark.createDataFrame(
            [(date(2024, 1, 15), 10000.0), (date(2024, 2, 15), 20000.0)],
            "published_date date, salary double",
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            cat = catalog(path / "lake")
            table = write_iceberg(cat, "silver.test", df, partition=True)
            table.manage_snapshots().create_tag(snapshot_id(table), "hw3").commit()
            table = write_iceberg(
                cat, "silver.test", df.withColumn("salary", F.col("salary") * 2)
            )
            old = (
                read_spark(self.spark, table, "hw3").orderBy("published_date").collect()
            )
            new = read_spark(self.spark, table).orderBy("published_date").collect()
            self.assertEqual([r.salary for r in old], [10000.0, 20000.0])
            self.assertEqual([r.salary for r in new], [20000.0, 40000.0])
            self.assertEqual(table.inspect.partitions().num_rows, 2)
            self.assertGreaterEqual(len(table.metadata.snapshots), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
