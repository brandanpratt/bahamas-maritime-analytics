from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, unix_timestamp, avg, sum
from delta import configure_spark_with_delta_pip
from pyspark.sql.types import *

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

# -----------------------------------
# Bronze Layer - Raw Data Ingestion
# -----------------------------------

bronze_df = (
    spark.read
    .option("header", True)
    .schema(vessel_schema)
    .csv("data/vessel_logs.csv")
)

bronze_df.show()

bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("output/bronze")

# -----------------------------------
# Silver Layer - Data Cleansing
# -----------------------------------

silver_df = (
    bronze_df
    .filter(col("cargo_weight_tons") > 0)
    .filter(col("fuel_consumption") > 0)
    .dropDuplicates(["vessel_id", "arrival_timestamp"])
)

silver_df = (
    silver_df
    .withColumn(
        "arrival_timestamp",
        to_timestamp("arrival_timestamp")
    )
    .withColumn(
        "departure_timestamp",
        to_timestamp("departure_timestamp")
    )
)

silver_df = silver_df.withColumn(
    "voyage_duration_hours",
    (
        unix_timestamp("departure_timestamp") -
        unix_timestamp("arrival_timestamp")
    ) / 3600
)

silver_df = silver_df.withColumn(
    "fuel_efficiency",
    col("cargo_weight_tons") / col("fuel_consumption")
)

silver_df.cache()
silver_df.explain()
silver_df.count()

invalid_delay_df = silver_df.filter(
    col("delay_minutes") < 0
)

print("Invalid Delay Records:")
invalid_delay_df.show()

null_vessels_df = silver_df.filter(
    col("vessel_name").isNull()
)

print("Null Vessel Names:")
null_vessels_df.show()

silver_df.show(truncate=False)

route_delay_df = (
    silver_df
    .groupBy(
        "arrival_port",
        "departure_port"
    )
    .agg(
        avg("delay_minutes")
        .alias("avg_delay")
    )
    .orderBy(col("avg_delay").desc())
)

route_delay_df.show()

route_fuel_efficiency_df = (
    silver_df
    .groupBy("arrival_port", "departure_port", "weather_condition")
    .agg(
        avg("fuel_efficiency").alias("avg_fuel_efficiency"),
        avg("fuel_consumption").alias("avg_fuel_consumption"),
        avg("delay_minutes").alias("avg_delay_minutes")
    )
    .orderBy(col("avg_fuel_efficiency").desc())
)

route_fuel_efficiency_df.show(truncate=False)

efficient_routes_df = (
    silver_df
    .groupBy(
        "arrival_port",
        "departure_port"
    )
    .agg(
        avg("fuel_efficiency")
        .alias("avg_efficiency")
    )
    .orderBy(col("avg_efficiency").desc())
)

efficient_routes_df.show()

port_delay_df = (
    silver_df
    .groupBy("arrival_port")
    .agg(
        avg("delay_minutes")
        .alias("avg_delay_minutes")
    )
)

port_delay_df.show()

port_traffic_df = (
    silver_df
    .groupBy("arrival_port")
    .count()
)

port_traffic_df.show()

fuel_consumption_df = (
    silver_df
    .groupBy("cargo_type")
    .agg(
        sum("fuel_consumption")
        .alias("total_fuel_consumption")
    )
)

fuel_consumption_df.show(truncate=False)

weather_delay_df = (
    silver_df
    .groupBy("weather_condition")
    .agg(
        avg("delay_minutes")
        .alias("avg_delay")
    )
)

weather_delay_df.show()

silver_df.write \
    .format("delta") \
    .partitionBy("arrival_port") \
    .mode("overwrite") \
    .save("output/silver_partitioned")

port_delay_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("output/gold/port_delays")

port_traffic_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("output/gold/port_traffic")

fuel_consumption_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("output/gold/fuel_consumption")

weather_delay_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("output/gold/weather_delays")