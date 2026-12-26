from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "data"
WAREHOUSE_DIR = PROJECT_DIR / "warehouse"

CSV_PATH = DATA_DIR / "it_vacancies_2024.csv"
SQLITE_PATH = WAREHOUSE_DIR / "iceberg_catalog.db"

CATALOG_NAME = "local"
NAMESPACE = "hw6"

BRONZE_TABLE = f"{NAMESPACE}.vacancies_bronze"
SILVER_TABLE = f"{NAMESPACE}.vacancies_silver"
GOLD_TABLE = f"{NAMESPACE}.skills_gold"

ICEBERG_RUNTIME = (
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
)
SQLITE_JDBC = "org.xerial:sqlite-jdbc:3.49.1.0"