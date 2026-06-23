import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType

# Define the schema for the incoming Kafka data
# This must match the JSON from your producer.py
SCHEMA = StructType([
    StructField("city", StringType(), True),
    StructField("timestamp", IntegerType(), True),
    StructField("pm25", FloatType(), True),
    StructField("pm10", FloatType(), True),
    StructField("no2", FloatType(), True),
    StructField("so2", FloatType(), True),
    StructField("co", FloatType(), True)
])

# --- KAFKA and MONGODB Configuration ---
KAFKA_TOPIC = "air_quality_events"
KAFKA_SERVER = "kafka:29092"  # 'kafka' is the service name from docker-compose

# MongoDB configuration
# 'mongo' is the service name from docker-compose
MONGO_URI = "mongodb://mongo:27017/air_quality" 
MONGO_DB = "air_quality_db"
MONGO_COLLECTION = "aggregated_metrics"

# --- Spark Packages ---
# These are the drivers Spark needs to talk to Kafka and MongoDB
# We'll pass these to spark-submit later, but good to define them
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0"
MONGO_PACKAGE = "org.mongodb.spark:mongo-spark-connector_2.12:10.1.1"


def main():
    print("Starting Spark Streaming job...")

    # Build the SparkSession
    # We connect to our Spark Master, which is 'spark-master'
    # and on port 7077 (as seen in docker-compose.yml)
    spark = SparkSession.builder \
        .appName("AirQualityStreaming") \
        .master("spark://spark-master:7077") \
        .config("spark.mongodb.write.connection.uri", MONGO_URI) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    print("SparkSession created.")

    # 1. Read from Kafka
    # Create a streaming DataFrame that reads from your Kafka topic
    raw_kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    print("Reading from Kafka topic:", KAFKA_TOPIC)

    # 2. Transform the Data
    # Kafka messages are binary. We need to:
    #   a) Cast the 'value' from binary to a string
    #   b) Parse the JSON string into a structured DataFrame using our schema
    json_df = raw_kafka_df.select(
        from_json(col("value").cast("string"), SCHEMA).alias("data")
    ).select("data.*")

    #   c) Convert the Unix integer timestamp to a real timestamp
    #      and add a watermark for late data, as planned
    events_df = json_df.withColumn(
        "event_timestamp",
        col("timestamp").cast(TimestampType())
    ).withWatermark("event_timestamp", "2 minutes")

    # 3. Perform Aggregations
    # This is the 10-minute rolling average from your proposal
    aggregated_df = events_df \
        .groupBy(
            window(col("event_timestamp"), "10 minutes"),
            col("city")
        ) \
        .agg(
            avg("pm25").alias("avg_pm25"),
            avg("pm10").alias("avg_pm10"),
            avg("no2").alias("avg_no2"),
            avg("so2").alias("avg_so2"),
            avg("co").alias("avg_co")
        )

    # 4. Add Alerting Logic (Simple Example)
    # You can make this much more complex as needed
    alerts_df = aggregated_df.withColumn(
        "alert_fired",
        (col("avg_pm25") > 40.0) | (col("avg_pm10") > 80.0)
    ).withColumn("processing_time", current_timestamp())

    print("Streaming transformations and aggregations defined.")

    # 5. Write to MongoDB
    # We write the final aggregated data to MongoDB
    # We use 'foreachBatch' to handle the streaming write
    def write_to_mongo(batch_df, epoch_id):
        print(f"Writing batch {epoch_id} to MongoDB...")
        batch_df.write \
            .format("mongodb") \
            .mode("append") \
            .option("database", MONGO_DB) \
            .option("collection", MONGO_COLLECTION) \
            .save()
        print(f"Batch {epoch_id} written successfully.")

    query = alerts_df.writeStream \
        .foreachBatch(write_to_mongo) \
        .outputMode("update") \
        .trigger(processingTime="1 minute") \
        .start()

    print("Writing stream to MongoDB. Awaiting termination...")
    query.awaitTermination()

if __name__ == "__main__":
    main()