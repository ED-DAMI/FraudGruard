"""Convertit le CSV PaySim stocké dans HDFS en Parquet."""
from pyspark.sql import SparkSession

SOURCE = "hdfs://namenode:9000/fraudguard/raw/paysim.csv"
CIBLE = "hdfs://namenode:9000/fraudguard/parquet/transactions"

SCHEMA = """
    step INT, type STRING, amount DECIMAL(18,2),
    nameOrig STRING, oldbalanceOrg DECIMAL(18,2), newbalanceOrig DECIMAL(18,2),
    nameDest STRING, oldbalanceDest DECIMAL(18,2), newbalanceDest DECIMAL(18,2),
    isFraud INT, isFlaggedFraud INT
"""

spark = SparkSession.builder.appName("csv_to_parquet").getOrCreate()

df = spark.read.csv(SOURCE, header=True, schema=SCHEMA, mode="FAILFAST", enforceSchema=False)
df.write.mode("overwrite").parquet(CIBLE)

lignes_csv = df.count()
lignes_parquet = spark.read.parquet(CIBLE).count()
print(f"CSV : {lignes_csv} lignes | Parquet : {lignes_parquet} lignes")
assert lignes_csv == lignes_parquet, "Les volumes ne correspondent pas"

spark.stop()
