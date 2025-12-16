from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    """Create Spark session connected to cluster"""
    return SparkSession.builder \
        .appName("IoT-Cluster-Processor") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
        .config("spark.executor.memory", "1g") \
        .config("spark.driver.memory", "1g") \
        .getOrCreate()

def main():
    logger.info("Starting IoT Spark Streaming Processor...")
    
    spark = create_spark_session()
    logger.info(f"Spark session created: {spark.version}")
    
    # Define schema
    schema = StructType([
        StructField("sensor_id", StringType()),
        StructField("timestamp", StringType()),
        StructField("sensor_type", StringType()),
        StructField("location", StringType()),
        StructField("value", DoubleType()),
        StructField("unit", StringType()),
        StructField("status", StringType())
    ])
    
    # Read from Kafka - using service name
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "iot-sensor-data") \
        .option("startingOffsets", "latest") \
        .load()
    
    # Parse JSON
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")
    
    # Add timestamp
    df_with_time = parsed_df.withColumn(
        "event_time", to_timestamp(col("timestamp"))
    )
    
    # Process with windows
    windowed_df = df_with_time \
        .withWatermark("event_time", "1 minute") \
        .groupBy(
            window("event_time", "30 seconds", "10 seconds"),
            "sensor_type",
            "location"
        ) \
        .agg(
            count("*").alias("message_count"),
            avg("value").alias("avg_value"),
            max("value").alias("max_value")
        )
    
    # Write to console
    query = windowed_df \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    logger.info("Streaming started!")
    query.awaitTermination()

if __name__ == "__main__":
    main()