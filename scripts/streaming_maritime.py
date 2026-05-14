from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, unix_timestamp, avg, sum
from delta import configure_spark_with_delta_pip
from pyspark.sql.types import *
from pyspark.sql.functions import window

vessel_schema = StructType([
    StructField("vessel_id", IntegerType(), False),
    StructField("vessel_name", StringType(), True),
    StructField("arrival_port", StringType(), True),
    StructField("departure_port", StringType(), True),
    StructField("cargo_type", StringType(), True),
    StructField("cargo_weight_tons", IntegerType(), True),
    StructField("fuel_consumption", IntegerType(), True),
    StructField("arrival_timestamp", StringType(), True),
    StructField("departure_timestamp", StringType(), True),
    StructField("weather_condition", StringType(), True),
    StructField("delay_minutes", IntegerType(), True),
    StructField("country_origin", StringType(), True)
])

builder = (
    SparkSession.builder
    .appName("BahamasMaritimeAnalytics")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

print("Spark Session Created")

streaming_df = (
    spark.readStream
    .option("header", True)
    .schema(vessel_schema)
    .csv("streaming_data/")
)

streaming_transformed_df = (
    streaming_df
    .withColumn(
        "arrival_timestamp",
        to_timestamp("arrival_timestamp")
    )
    .withColumn(
        "fuel_efficiency",
        col("cargo_weight_tons") / col("fuel_consumption")
    )
)

watermarked_df = (
    streaming_transformed_df
    .withWatermark(
        "arrival_timestamp",
        "10 minutes"
    )
)

windowed_delay_df = (
    watermarked_df
    .groupBy(
        window(
            col("arrival_timestamp"),
            "10 minutes"
        ),
        col("weather_condition")
    )
    .agg(
        avg("delay_minutes")
        .alias("avg_delay")
    )
)

streaming_agg_df = (
    streaming_transformed_df
    .groupBy("weather_condition")
    .agg(
        avg("delay_minutes").alias("avg_delay")
    )
)

weather_query = (
    streaming_agg_df.writeStream
    .outputMode("complete")
    .format("console")
    .option("checkpointLocation", "checkpoints/weather")
    .start()
)

raw_stream_query = (
    streaming_transformed_df.writeStream
    .format("console")
    .outputMode("append")
    .option("checkpointLocation", "checkpoints/raw")
    .start()
)

window_query = (
    windowed_delay_df.writeStream
    .outputMode("append")
    .format("console")
    .option(
        "checkpointLocation",
        "checkpoints/windowed_weather"
    )
    .start()
)

spark.streams.awaitAnyTermination()