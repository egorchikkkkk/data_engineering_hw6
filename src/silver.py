from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, StringType
import re

from config import (
    BRONZE_TABLE,
    SILVER_TABLE,
    ICEBERG_RUNTIME,
    SQLITE_JDBC,
    SQLITE_PATH,
    WAREHOUSE_DIR,
)

PROGRAMMER = "Программист, разработчик"
MOBILE = r"(?iu)android|ios|mobile|мобильн|flutter|swift|kotlin|react native" # (?iu) = re.IGNORCASE
INVISIBLE = re.compile("[\u200b\u200c\u200d\u2060\ufeff]")
SPACES = re.compile(r"\s+")
EDGES = re.compile("^[ *•-]+|[ .,;:]+$")

def normalize_skills(value):
    if not value:
        return []

    skills = set()

    for skill in value.split(";"):
        skill = INVISIBLE.sub("", skill)
        skill = SPACES.sub(" ", skill)
        skill = EDGES.sub("", skill).lower().replace("|", "/")

        if skill:
            skills.add(skill)

    return sorted(skills)

def main():
    spark = (
        SparkSession.builder
        .appName("hw6-silver")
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
        raw = spark.table(f"local.{BRONZE_TABLE}")

        # udf - user defined function, применяем свою функцию к колноке Spark DF
        skills_udf = F.udf(normalize_skills, ArrayType(StringType()))

        # отбираем вакансии мобильных разработчиков + отбираем нужные колонки и преобразуем зарплату
        parsed = (
            raw
            .filter(
                (F.col("role") == PROGRAMMER)
                & F.col("name").rlike(MOBILE)
            ) # отбираем мобильных разработчиков
            .withColumn("vacancy_id", F.col("vacancy_id").cast("long"))
            .withColumn("published_at", F.to_date("published_at", "yyyy-MM-dd"))
            .withColumn("skills", skills_udf("key_skills"))
            .withColumn("salary_from", F.col("salary_from").cast("double"))
            .withColumn(
                "salary_net",
                F.when(
                    F.col("currency") != "RUR",
                    F.lit(None).cast("double")
                ) # if для нерублевой зарплаты - переводим в NULL который считаем double'ом
                .when(
                    F.lower(F.col("gross")) == "true",
                    F.floor(F.col("salary_from") * F.lit(0.87))
                )
                .otherwise(F.col("salary_from"))
            )
            .withColumn("publication_month", F.date_trunc("month", "published_at").cast("date"))
        )

        # определяем корректные строки (добавляем к parsed булевые колонки по которым позднее отфильтруем)
        checked = (
            parsed
            .withColumn(
                "check_required_fields",
                F.col("vacancy_id").isNotNull() # для группировок по парам и тройкам
                & F.col("published_at").isNotNull() # для партиций
                & F.col("name").isNotNull() # очевидно нужно название вакансии
            ) # без пропусков важных значений
            .withColumn(
                "check_date_not_future",
                F.col("published_at") <= F.current_date()
            ) # без дат из будущего, т.к. некорректное значение, непонятно как с этим работать
            .withColumn(
                "check_skills_parsed",
                F.col("skills").isNotNull()
                & (F.size("skills") > 0)
            ) # указан хотя бы один навык, иначе не берем, т.к. хотелось бы знать какие навыки требуются, иначе вакансия неполная 
            .withColumn(
                "check_salary_range",
                F.col("salary_net").isNull() # чтобы не ломалась следующая проверка
                | F.col("salary_net").between(10_000, 2_000_000) # аномально низкая или высокая зарплата - скорее всего ошибка, потом переведем в NULL
            ) # зарплата в адекватном диапазоне
        )

        check_columns = [
            "check_required_fields",
            "check_date_not_future",
            "check_skills_parsed",
            "check_salary_range",
        ]

        print("Rows after mobile filter:", checked.count())
        checked.groupBy(*check_columns).count().show(truncate=False)

        # оставляем только те вакансии, в которых все проверки - True
        valid = checked.filter(
            F.col("check_required_fields")
            & F.col("check_date_not_future")
            & F.col("check_skills_parsed")
        ).withColumn(
            "salary_net",
            F.when(F.col("check_salary_range"), F.col("salary_net"))
            .otherwise(F.lit(None).cast("double"))
        )

        # записываем в таблицу iceberg
        (
            valid.writeTo(f"local.{SILVER_TABLE}")
            .using("iceberg")
            .partitionedBy("publication_month")
            .createOrReplace()
        )

        print("Rows written to Silver:", valid.count())
        print("Saved:", f"local.{SILVER_TABLE}")
    finally:
        spark.stop() # останвливаем сессию

if __name__ == "__main__":
    main()