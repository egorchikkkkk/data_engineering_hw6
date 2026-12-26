import pandas as pd
from pyspark.sql import SparkSession, functions as F

from config import (
    GOLD_TABLE,
    ICEBERG_RUNTIME,
    SQLITE_JDBC,
    SQLITE_PATH,
    WAREHOUSE_DIR,
)

def main():
    spark = (
        SparkSession.builder
        .appName("hw6-top-ten")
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
        gold = spark.table(f"local.{GOLD_TABLE}")

        for size in (1, 2, 3):
            old_path = f"data/hw3_reference/skills_{size}.csv"
            old = pd.read_csv(old_path)

            print(f"\n===== Stack size: {size} =====")
            print("HW № 3 — top-10 frequencies:")
            print(old.sort_values(
                ["count"] + [f"skill_{i}" for i in range(1, size + 1)],
                ascending=[False] + [True] * size,
            ).head(10).to_string(index=False))

            print("\nGold — top-10 by vacancy counts:")
            (
                gold
                .filter(F.col("stack_size") == size)
                .orderBy(
                    F.desc("vacancy_count"),
                    "skill_1",
                    "skill_2",
                    "skill_3",
                )
                .select(
                    *[f"skill_{i}" for i in range(1, size + 1)],
                    "vacancy_count",
                    "salary_count",
                    "median_salary",
                )
                .show(10, truncate=False)
            )
    finally:
        spark.stop()

if __name__ == "__main__":
    main()