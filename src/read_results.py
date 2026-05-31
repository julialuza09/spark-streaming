from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("ReadStreamingResults") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("data/output_stream")

df.show(truncate=False)
df.printSchema()

spark.stop()
