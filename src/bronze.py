from pyspark.sql import SparkSession

from config import (
    BRONZE_TABLE,
    CSV_PATH,
    ICEBERG_RUNTIME,
    SQLITE_JDBC,
    SQLITE_PATH,
    WAREHOUSE_DIR,
)

def main():
    if not CSV_PATH.exists():
        raise FileNotFoundError(f"CSV not found: {CSV_PATH}")

    spark = (
        SparkSession.builder # builder сессии
        .appName("hw6-bronze") # имя приложения для логов
        .master("local[*]") # кол-во используемых ядер, * - все
        .config("spark.jars.packages", f"{ICEBERG_RUNTIME},{SQLITE_JDBC}")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "jdbc")
        .config("spark.sql.catalog.local.uri", f"jdbc:sqlite:{SQLITE_PATH}")
        .config("spark.sql.catalog.local.warehouse", WAREHOUSE_DIR.as_uri())
        .getOrCreate() # создает или возвращает существующую Spark-сессию
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS local.hw6")

        # читаем csv
        bronze = (
            spark.read
            .option("header", True)
            .option("inferSchema", False) # все берем как string
            .option("encoding", "UTF-8")
            .csv(str(CSV_PATH))
        )

        print("Bronze schema:")
        bronze.printSchema()
        print("Rows:", bronze.count())

        # записываем в таблицу iceberg
        (
            bronze.writeTo(f"local.{BRONZE_TABLE}")
            .using("iceberg")
            .createOrReplace()
        )

        print("Saved:", f"local.{BRONZE_TABLE}")
    finally:
        spark.stop() # останвливаем сессию

if __name__ == "__main__":
    main()