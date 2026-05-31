from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pyspark.sql.functions import (
    col,
    count,
    sum,
    round,
    to_timestamp,
    window
)

spark = SparkSession.builder \
    .appName("LAB11_StructuredStreaming") \
    .master("local[*]") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("category", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("status", StringType(), True)
])

df = spark.readStream \
    .schema(schema) \
    .option("header", True) \
    .csv("data/input_stream")

df = df.withColumn(
    "event_time",
    to_timestamp(col("event_time"))
)

df = df.filter(
    col("event_time").isNotNull()
)

df = df.filter(
    col("status") == "paid"
)

df = df.withColumn(
    "amount_with_tax",
    round(col("amount") * 1.23, 2)
)

print("Czy DataFrame jest strumieniowy?")
print(df.isStreaming)

print("Schemat DataFrame:")
df.printSchema()

category_summary = df.groupBy("category").agg(
    count("*").alias("events_count"),
    round(sum("amount"), 2).alias("total_amount")
)

category_query = category_summary.writeStream \
    .format("console") \
    .outputMode("complete") \
    .option("truncate", False) \
    .option("checkpointLocation", "checkpoints/category_summary") \
    .start()

fixed_window_summary = df.withWatermark(
    "event_time",
    "10 minutes"
).groupBy(
    window(col("event_time"), "10 minutes"),
    col("category")
).agg(
    count("*").alias("events_count"),
    round(sum("amount"), 2).alias("total_amount")
)

fixed_window_console_query = fixed_window_summary.writeStream \
    .format("console") \
    .outputMode("update") \
    .option("truncate", False) \
    .option("checkpointLocation", "checkpoints/fixed_window_console") \
    .start()

sliding_window_summary = df.withWatermark(
    "event_time",
    "10 minutes"
).groupBy(
    window(col("event_time"), "10 minutes", "5 minutes"),
    col("category")
).agg(
    count("*").alias("events_count"),
    round(sum("amount"), 2).alias("total_amount")
)

sliding_window_console_query = sliding_window_summary.writeStream \
    .format("console") \
    .outputMode("update") \
    .option("truncate", False) \
    .option("checkpointLocation", "checkpoints/sliding_window_console") \
    .start()

file_query = fixed_window_summary.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "data/output_stream") \
    .option("checkpointLocation", "checkpoints/lab11") \
    .start()

spark.streams.awaitAnyTermination()
