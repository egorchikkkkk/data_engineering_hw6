from pyspark.sql import SparkSession, functions as F
from pyiceberg.catalog import load_catalog

from config import (
    CATALOG_NAME,
    ICEBERG_RUNTIME,
    GOLD_TABLE,
    SQLITE_JDBC,
    SQLITE_PATH,
    WAREHOUSE_DIR,
)

def main():
    spark = (
        SparkSession.builder
        .appName("hw6-snapshots")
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
        # присваиваем метку версии - hw3
        # spark.sql(
        #     f"ALTER TABLE local.{GOLD_TABLE} "
        #     "CREATE TAG IF NOT EXISTS `hw3`"
        # )

        # spark.sql(
        #     f"ALTER TABLE local.{GOLD_TABLE} "
        #     "CREATE TAG IF NOT EXISTS `threshold_10`"
        # )

        catalog = load_catalog(
            CATALOG_NAME,
            type="sql",
            uri=f"sqlite:///{SQLITE_PATH}",
            warehouse=WAREHOUSE_DIR.as_uri(),
        )
        table = catalog.load_table(GOLD_TABLE)

        history = table.inspect.snapshots().select(
            ["committed_at", "snapshot_id", "parent_id", "operation"]
        )
        print("Snapshot history:")
        print(history.to_pandas().to_string(index=False))

        refs = table.inspect.refs().select(["name", "type", "snapshot_id"])
        print("Tags and branches:")
        print(refs.to_pandas().to_string(index=False))

        hw3_snapshot = table.snapshot_by_name("hw3")
        if hw3_snapshot is None:
            raise RuntimeError("В таблице Gold не найдена метка hw3")

        old_data = table.scan(
            snapshot_id=hw3_snapshot.snapshot_id,
            selected_fields=(
                "stack_size",
                "skill_1",
                "skill_2",
                "skill_3",
                "salary_count",
                "median_salary",
            ),
        ).to_arrow()

        print("Snapshot hw3:", hw3_snapshot.snapshot_id)
        print("Строк hw3, прочитанных PyIceberg:", old_data.num_rows)

        old = spark.sql(
            f"SELECT * FROM local.{GOLD_TABLE} VERSION AS OF 'hw3'"
        ).alias("old")

        new = spark.table(f"local.{GOLD_TABLE}").alias("new")

        same_stack = (
            (F.col("old.stack_size") == F.col("new.stack_size"))
            & F.col("old.skill_1").eqNullSafe(F.col("new.skill_1"))
            & F.col("old.skill_2").eqNullSafe(F.col("new.skill_2"))
            & F.col("old.skill_3").eqNullSafe(F.col("new.skill_3"))
        )

        comparison = (
            old.join(new, same_stack, "inner")
            .filter(
                (F.col("old.salary_count") >= 10)
                & (F.col("old.salary_count") < 30)
            )
            .select(
                F.col("old.stack_size").alias("stack_size"),
                F.col("old.skill_1").alias("skill_1"),
                F.col("old.skill_2").alias("skill_2"),
                F.col("old.skill_3").alias("skill_3"),
                F.col("old.salary_count").alias("salary_count"),
                F.col("old.median_salary").alias("median_hw3"),
                F.col("new.median_salary").alias("median_threshold_10"),
            )
        )

        print("Группы с 10–29 зарплатами:")
        print("Количество:", comparison.count())
        comparison.orderBy(
            "stack_size",
            "skill_1",
            "skill_2",
            "skill_3",
        ).show(50, truncate=False)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()