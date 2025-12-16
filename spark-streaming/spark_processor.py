from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import logging
import sys

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class SimpleSparkProcessor:
    def __init__(self):
        self.spark = self._create_spark_session()
        
    def _create_spark_session(self):
        """Create Spark session"""
        spark = SparkSession.builder \
            .appName("IoT-Spark-Processor") \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        logger.info("Spark session created")
        return spark
    
    def read_from_kafka(self):
        """Read data from Kafka"""
        df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "iot-sensor-data") \
            .option("startingOffsets", "latest") \
            .load()
        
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
        
        # Parse JSON
        df_parsed = df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")
        
        # Add timestamp
        df_with_time = df_parsed.withColumn(
            "event_time", to_timestamp(col("timestamp"))
        )
        
        return df_with_time
    
    def process_stream(self, df):
        """Simple stream processing"""
        # Add window aggregations
        df_processed = df \
            .withWatermark("event_time", "1 minute") \
            .groupBy(
                window("event_time", "30 seconds"),
                "sensor_type",
                "location"
            ) \
            .agg(
                avg("value").alias("avg_value"),
                min("value").alias("min_value"),
                max("value").alias("max_value"),
                count("*").alias("count")
            )
        
        return df_processed
    
    def run(self):
        """Run the streaming pipeline"""
        logger.info("Starting Spark streaming processor...")
        
        # Read from Kafka
        kafka_df = self.read_from_kafka()
        
        # Process stream
        processed_df = self.process_stream(kafka_df)
        
        # Write to console for debugging
        query = processed_df \
            .writeStream \
            .outputMode("complete") \
            .format("console") \
            .option("truncate", "false") \
            .trigger(processingTime="30 seconds") \
            .start()
        
        logger.info("Spark streaming started. Check console output every 30 seconds.")
        
        query.awaitTermination()

def main():
    try:
        processor = SimpleSparkProcessor()
        processor.run()
    except KeyboardInterrupt:
        logger.info("Spark processor stopped by user")
    except Exception as e:
        logger.error(f"Spark processor failed: {e}")

if __name__ == "__main__":
    main()