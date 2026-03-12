from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Query Analysis") \
    .master("spark://etl-spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n" + "="*60)
print("RESTAURANTS ANALYSIS")
print("="*60)
df_rest = spark.read.parquet("/opt/bitnami/spark/jobs/output/restaurants_analysis")
df_rest.printSchema()
print(f"Total de linhas: {df_rest.count()}")
df_rest.show(20, truncate=False)

print("\n" + "="*60)
print("ORDERS ANALYSIS")
print("="*60)
df_ord = spark.read.parquet("/opt/bitnami/spark/jobs/output/orders_analysis")
df_ord.printSchema()
print(f"Total de linhas: {df_ord.count()}")
df_ord.show(20, truncate=False)

spark.stop()
