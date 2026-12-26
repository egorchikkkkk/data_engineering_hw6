from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, StringType, IntegerType

from config import (
    ICEBERG_RUNTIME,
    SILVER_TABLE,
    GOLD_TABLE,
    SQLITE_JDBC,
    SQLITE_PATH,
    WAREHOUSE_DIR,
)

def main():
    spark = (
        SparkSession.builder
        .appName("hw6-gold")
        .master("local[*]")
        .config("spark.jars.packages", f"{ICEBERG_RUNTIME},{SQLITE_JDBC}")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "jdbc")
        .config("spark.sql.catalog.local.uri", f"jdbc:sqlite:{SQLITE_PATH}")
        .config("spark.sql.catalog.local.warehouse", WAREHOUSE_DIR.as_uri())
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        silver = spark.table(f"local.{SILVER_TABLE}")

        # берем нужные колонки для подсчета зарплат по навыкам
        base = silver.select("vacancy_id", "salary_net", "skills")

        # разделяем по навыкам
        singles = (
            base
            .select(
                "vacancy_id",
                "salary_net",
                F.explode("skills").alias("skill_1") # по строке на каждый навык, записываем в колонку skill_1
            )
            .withColumn("skill_2", F.lit(None).cast(StringType()))
            .withColumn("skill_3", F.lit(None).cast(StringType()))
            .withColumn("stack_size", F.lit(1))
        )

        skills = base.select(
            "vacancy_id",
            "salary_net",
            F.explode("skills").alias("skill"),
        )

        left = skills.alias("a")
        right = skills.alias("b")

        # пары навыков
        pairs = (
            left.join(
                right,
                (F.col("a.vacancy_id") == F.col("b.vacancy_id"))
                & (F.col("a.skill") < F.col("b.skill")),
            )
            .select(
                F.col("a.vacancy_id").alias("vacancy_id"),
                F.col("a.salary_net").alias("salary_net"),
                F.col("a.skill").alias("skill_1"),
                F.col("b.skill").alias("skill_2"),
            )
            .withColumn("skill_3", F.lit(None).cast(StringType()))
            .withColumn("stack_size", F.lit(2))
        )

        a = skills.alias("a")
        b = skills.alias("b")
        c = skills.alias("c")

        # тройки
        triples = (
            a.join(
                b,
                (F.col("a.vacancy_id") == F.col("b.vacancy_id"))
                & (F.col("a.skill") < F.col("b.skill")),
            )
            .join(
                c,
                (F.col("a.vacancy_id") == F.col("c.vacancy_id"))
                & (F.col("b.skill") < F.col("c.skill")),
            )
            .select(
                F.col("a.vacancy_id").alias("vacancy_id"),
                F.col("a.salary_net").alias("salary_net"),
                F.col("a.skill").alias("skill_1"),
                F.col("b.skill").alias("skill_2"),
                F.col("c.skill").alias("skill_3"),
            )
            .withColumn("stack_size", F.lit(3))
        )

        # объединяем таблицы в одну
        all_stacks = singles.unionByName(pairs).unionByName(triples)

        gold = (
            all_stacks
            .groupBy("stack_size", "skill_1", "skill_2", "skill_3")
            .agg(
                F.count_distinct("vacancy_id").alias("vacancy_count"),
                F.count("salary_net").alias("salary_count"),
                F.percentile("salary_net", 0.5).alias("median_candidate"),
            )
            .withColumn(
                "median_salary",
                # F.when(F.col("salary_count") >= 30, F.col("median_candidate")),
                F.when(F.col("salary_count") >= 10, F.col("median_candidate")),
            )
            .drop("median_candidate")
            # .withColumn("version", F.lit("hw_3"))
            .withColumn("version", F.lit("threshold_10"))
        )

        print("Gold rows:", gold.count())
        gold.groupBy("stack_size").count().orderBy("stack_size").show()

        # записываем в таблицу iceberg
        (
            # gold.writeTo(f"local.{GOLD_TABLE}")
            # .using("iceberg")
            # .createOrReplace()

            gold.writeTo(f"local.{GOLD_TABLE}")
            .overwrite(F.lit(True))
        )

        print("Saved:", f"local.{GOLD_TABLE}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()