import os
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructType, IntegerType, StructField
from pyspark.sql.functions import from_json, col, count, when, to_timestamp, window


CHECKPOINTS_FOLDER = "/output/checkpoints/tickets"

def create_spark_session():
    return SparkSession \
        .builder \
        .appName("TicketStreaming") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINTS_FOLDER) \
        .config("spark.sql.shuffle.partitions", "12") \
        .config("spark.default.parallelism", "12") \
        .config("spark.streaming.backpressure.enabled", "true") \
        .config("spark.streaming.kafka.maxRatePerPartition", "100") \
        .getOrCreate()


def process_stream(spark):
    spark = SparkSession.builder \
        .appName("TicketStreaming") \
        .getOrCreate()


    schema = StructType() \
        .add("ticket_id", StringType()) \
        .add("client_id", IntegerType()) \
        .add("created_at", StringType()) \
        .add("request", StringType()) \
        .add("request_type", StringType()) \
        .add("priority_level", StringType())

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "redpanda-0:9092,redpanda-1:9092,redpanda-2:9092") \
        .option("subscribe", "client_tickets") \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()

    tickets = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*") \
        .withColumn(
            "team",
            when(col("request_type") == "billing", "Finance Team")
            .when(col("request_type") == "technical", "Tech Support")
            .when(col("request_type") == "delivery", "Logistics")
            .when(col("request_type") == "refund", "Customer Care")
            .otherwise("General Support")
        )

    return tickets.writeStream \
        .format("json") \
        .option("path", "/output/tickets") \
        .option("checkpointLocation", CHECKPOINTS_FOLDER) \
        .outputMode("append") \
        .trigger(processingTime="10 seconds") \
        .start()


def run():
    spark = None
    query = None
    
    try:
        spark = create_spark_session()
        query = process_stream(spark)

        query.awaitTermination()

    except Exception as e:
        print(f"Erreur critique: {e}")

    finally:
        if query is not None:
            query.stop()
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    run()
