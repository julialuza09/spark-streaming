from pyspark.sql import SparkSession
import pyspark

spark = SparkSession.builder \
    .appName("LAB11_StructuredStreaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("PySpark version:", pyspark.__version__)
print("Spark version:", spark.version)
print("PySpark działa poprawnie.")

spark.stop()
