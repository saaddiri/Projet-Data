"""Télécharge une fois les dépendances Java de Spark (exécuté au build de l'image)."""
from pyspark.sql import SparkSession

PACKAGES = ",".join([
    "io.delta:delta-spark_2.12:3.3.1",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5",
    "com.databricks:spark-xml_2.12:0.18.0",
    "org.postgresql:postgresql:42.7.4",
])
spark = (SparkSession.builder.master("local[1]")
         .config("spark.jars.packages", PACKAGES).getOrCreate())
print("Spark", spark.version, "- JARs téléchargés")
spark.stop()
