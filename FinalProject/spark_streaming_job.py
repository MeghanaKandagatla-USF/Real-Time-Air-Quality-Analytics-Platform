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
# This is the internal port we configured in docker-compose.yml
KAFKA_SERVER = "kafka:29092" 

# MongoDB configuration
# We just define the server. The database and collection are
# specified in the .write() options.
# 'mongo' is the service name from docker-compose.yml
MONGO_URI = "mongodb://mongo:27017/" 
MONGO_DB = "air_quality_db"
MONGO_COLLECTION = "aggregated_metrics"

# --- Spark Packages ---
# These MUST match the Spark version from your cluster (which is 3.3.0)
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0"
MONGO_PACKAGE = "org.mongodb.spark:mongo-spark-connector_2.12:10.1.1" # A version compatible with Spark 3.3


def main():
    print("Starting Spark Streaming job...")

    # Build the SparkSession
    # We connect to our Spark Master, which is 'spark-master:7077'
    spark = SparkSession.builder \
        .appName("AirQualityStreaming") \
        .master("spark://spark-master:7077") \
        .config("spark.mongodb.write.connection.uri", MONGO_URI) \
        .config("spark.jars.packages", f"{KAFKA_PACKAGE},{MONGO_PACKAGE}") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    print("SparkSession created. Connecting to Kafka...")

    # 1. Read from Kafka
    raw_kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_SERVER) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    print("Successfully reading from Kafka topic:", KAFKA_TOPIC)

    # 2. Transform the Data
    # Parse the JSON string from Kafka into a structured DataFrame
    json_df = raw_kafka_df.select(
        from_json(col("value").cast("string"), SCHEMA).alias("data")
    ).select("data.*")

    # Convert Unix integer timestamp to a real timestamp
    # Add a watermark for 2 minutes to handle late data
    events_df = json_df.withColumn(
        "event_timestamp",
        col("timestamp").cast(TimestampType())
    ).withWatermark("event_timestamp", "2 minutes")

    # 3. Perform Aggregations
    #
    # --- THIS IS THE FIX ---
    # This is a 10-MINUTE ROLLING AVERAGE (matches proposal)
    # that "slides" or updates EVERY 1 MINUTE (better demo).
    #
    aggregated_df = events_df \
        .groupBy(
            window(col("event_timestamp"), "10 minutes", "1 minute"),
            col("city")
        ) \
        .agg(
            avg("pm25").alias("avg_pm25"),
            avg("pm10").alias("avg_pm10"),
            avg("no2").alias("avg_no2"),
            avg("so2").alias("avg_so2"),
            avg("co").alias("avg_co")
        )

    # 4. Add Alerting Logic
    # This flags an alert based on your proposal's thresholds
    # The 'test spike' data will easily exceed avg_pm25 > 40.0
    alerts_df = aggregated_df.withColumn(
        "alert_fired",
        (col("avg_pm25") > 40.0) | (col("avg_pm10") > 80.0)
    ).withColumn("processing_time", current_timestamp())

    print("Streaming transformations and aggregations defined.")

    # 5. Write to MongoDB
    # This function will be called for each micro-batch
    def write_to_mongo(batch_df, epoch_id):
        print(f"--- Writing batch {epoch_id} to MongoDB... ---")
        batch_df.write \
            .format("mongodb") \
            .mode("append") \
            .option("database", MONGO_DB) \
            .option("collection", MONGO_COLLECTION) \
            .save()
        print(f"--- Batch {epoch_id} written successfully. ---")

    # Start the streaming query
    query = alerts_df.writeStream \
        .foreachBatch(write_to_mongo) \
        .outputMode("update")\
        .trigger(processingTime="30 seconds") \
        .start()

    print("Writing stream to MongoDB. Awaiting termination...")
    query.awaitTermination()

if __name__ == "__main__":
    main()