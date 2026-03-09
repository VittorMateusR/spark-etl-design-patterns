# Salva como /opt/bitnami/spark/jobs/query.py
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Query Analysis") \
    .master("spark://etl-spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*60)
print("RESTAURANTS ANALYSIS")
print("="*60)
df_rest = spark.read.parquet("/tmp/spark-output/restaurants_analysis")
print(f"Schema:")
df_rest.printSchema()
print(f"\nTotal de linhas: {df_rest.count()}")
print(f"\nAmostra:")
df_rest.show(20, truncate=False)

print("\n" + "="*60)
print("ORDERS ANALYSIS")
print("="*60)
df_ord = spark.read.parquet("/tmp/spark-output/orders_analysis")
print(f"Schema:")
df_ord.printSchema()
print(f"\nTotal de linhas: {df_ord.count()}")
print(f"\nAmostra:")
df_ord.show(20, truncate=False)

spark.stop()