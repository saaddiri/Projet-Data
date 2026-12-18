"""Création de la session Spark avec Delta Lake + utilitaires d'écriture."""
import os
from pyspark.sql import SparkSession, DataFrame

from common.config import DWH_URL, DWH_PROPS


def get_spark(app_name: str, shuffle_partitions: int = 8) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if "spark.master" not in os.environ.get("PYSPARK_SUBMIT_ARGS", "") and not os.environ.get("SPARK_MASTER"):
        builder = builder.master(os.environ.get("SPARK_LOCAL_MASTER", "local[*]"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def write_dwh(df: DataFrame, table: str, mode: str = "overwrite") -> None:
    """Publie un DataFrame dans l'entrepôt de service PostgreSQL (lu par Superset et Grafana).
    En mode overwrite, la table est vidée (TRUNCATE) et non recréée : les droits sont conservés."""
    (df.write.format("jdbc")
       .option("url", DWH_URL).option("dbtable", table)
       .option("user", DWH_PROPS["user"]).option("password", DWH_PROPS["password"])
       .option("driver", DWH_PROPS["driver"])
       .option("truncate", "true").option("batchsize", "10000")
       .mode(mode).save())


def read_dwh(spark: SparkSession, query: str) -> DataFrame:
    return (spark.read.format("jdbc").option("url", DWH_URL).option("query", query)
            .option("user", DWH_PROPS["user"]).option("password", DWH_PROPS["password"])
            .option("driver", DWH_PROPS["driver"]).load())


def delta_exists(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, path)
