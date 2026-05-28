from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, count, avg, sum as _sum,
    when, lit, current_timestamp, to_json, struct, expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, BooleanType, TimestampType
)
from dotenv import load_dotenv
import os

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT", "")
COSMOS_KEY      = os.getenv("COSMOS_KEY", "")
OUTPUT_PATH     = os.getenv("OUTPUT_PATH", "/tmp/zomatoshield")  

# ─── Spark Session ────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("ZomatoShield-StreamProcessor") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,"
            "org.apache.kafka:kafka-clients:3.4.0") \
    .config("spark.sql.streaming.checkpointLocation", f"{OUTPUT_PATH}/checkpoints") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ─── Event Schemas ────────────────────────────────────────────────────────────
order_schema = StructType([
    StructField("event_type",        StringType()),
    StructField("order_id",          StringType()),
    StructField("user_id",           StringType()),
    StructField("restaurant_id",     StringType()),
    StructField("zone",              StringType()),
    StructField("order_value",       DoubleType()),
    StructField("items_count",       IntegerType()),
    StructField("estimated_eta_min", IntegerType()),
    StructField("surge_mode",        StringType()),
    StructField("timestamp",         StringType()),
])

gps_schema = StructType([
    StructField("event_type",  StringType()),
    StructField("rider_id",    StringType()),
    StructField("lat",         DoubleType()),
    StructField("lon",         DoubleType()),
    StructField("speed_kmh",   DoubleType()),
    StructField("bearing_deg", IntegerType()),
    StructField("zone",        StringType()),
    StructField("surge_mode",  StringType()),
    StructField("timestamp",   StringType()),
])

api_schema = StructType([
    StructField("event_type",       StringType()),
    StructField("ip",               StringType()),
    StructField("endpoint",         StringType()),
    StructField("method",           StringType()),
    StructField("request_count",    IntegerType()),
    StructField("status_code",      IntegerType()),
    StructField("response_time_ms", IntegerType()),
    StructField("user_agent",       StringType()),
    StructField("is_malicious",     BooleanType()),
    StructField("surge_mode",       StringType()),
    StructField("timestamp",        StringType()),
])

# ─── Read from Kafka ──────────────────────────────────────────────────────────
def read_kafka_topic(topic, schema):
    raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", topic) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()

    parsed = raw.select(
        from_json(col("value").cast("string"), schema).alias("data"),
        col("timestamp").alias("kafka_ts")
    ).select("data.*", "kafka_ts") \
     .withColumn("event_time", expr("CAST(timestamp AS TIMESTAMP)"))

    return parsed

orders_stream = read_kafka_topic("zomato.orders",   order_schema)
gps_stream    = read_kafka_topic("zomato.gps",      gps_schema)
api_stream    = read_kafka_topic("zomato.api_logs",  api_schema)

# ─── STREAM 1: Surge Score per Zone (2-minute rolling window) ─────────────────
surge_agg = orders_stream \
    .withWatermark("event_time", "1 minute") \
    .groupBy(
        window("event_time", "2 minutes", "30 seconds"),
        col("zone")
    ) \
    .agg(
        count("order_id").alias("order_count"),
        avg("estimated_eta_min").alias("avg_eta_min"),
        avg("order_value").alias("avg_order_value"),
    ) \
    .withColumn(
        "surge_score",
        # Normalise: 0-5 orders = score 0-2, 5-15 = 2-6, 15+ = 6-10
        when(col("order_count") < 5,  col("order_count") * 0.4)
        .when(col("order_count") < 15, 2.0 + (col("order_count") - 5) * 0.4)
        .otherwise(6.0 + (col("order_count") - 15) * 0.2)
    ) \
    .withColumn(
        "surge_level",
        when(col("surge_score") < 3, "LOW")
        .when(col("surge_score") < 6, "MEDIUM")
        .when(col("surge_score") < 8, "HIGH")
        .otherwise("CRITICAL")
    ) \
    .withColumn("processed_at", current_timestamp())

# ─── STREAM 2: Rider Speed ──────────
rider_agg = gps_stream \
    .withWatermark("event_time", "1 minute") \
    .groupBy(
        window("event_time", "1 minute", "30 seconds"),
        col("zone")
    ) \
    .agg(
        count("rider_id").alias("active_riders"),
        avg("speed_kmh").alias("avg_speed_kmh"),
    ) \
    .withColumn(
        "rider_status",
        when(col("avg_speed_kmh") < 12, "VERY_SLOW")
        .when(col("avg_speed_kmh") < 22, "SLOW")
        .otherwise("NORMAL")
    ) \
    .withColumn("processed_at", current_timestamp())

# ─── STREAM 3: API Threat Score per IP (1-minute window) ──────────────────────
api_threat = api_stream \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window("event_time", "1 minute", "30 seconds"),
        col("ip"),
        col("endpoint")
    ) \
    .agg(
        count("*").alias("hit_count"),
        _sum("request_count").alias("total_requests"),
        avg("response_time_ms").alias("avg_response_ms"),
        _sum(when(col("status_code") >= 400, 1).otherwise(0)).alias("error_count"),
        _sum(when(col("is_malicious"), 1).otherwise(0)).alias("flagged_count"),
    ) \
    .withColumn(
        "threat_score",
        # Score 0-10: weighted sum of signals
        (col("total_requests") / 100.0 * 3.0)          # volume signal
        + (col("error_count") / col("hit_count") * 4.0) # error rate signal
        + (col("flagged_count") * 3.0)                  # ground truth signal
    ) \
    .withColumn(
        "threat_level",
        when(col("threat_score") < 2,  "CLEAN")
        .when(col("threat_score") < 5,  "SUSPICIOUS")
        .when(col("threat_score") < 8,  "THREAT")
        .otherwise("CRITICAL")
    ) \
    .withColumn("processed_at", current_timestamp())

# ─── Write to Console (dev) and Parquet/ADLS (prod) ───────────────────────────

def write_stream(df, name, output_subdir):
    
    console_query = df.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", False) \
        .queryName(f"{name}_console") \
        .trigger(processingTime="10 seconds") \
        .start()

    parquet_query = df \
        .select(to_json(struct("*")).alias("value")) \
        .writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", f"{OUTPUT_PATH}/{output_subdir}") \
        .option("checkpointLocation", f"{OUTPUT_PATH}/checkpoints/{output_subdir}") \
        .queryName(f"{name}_parquet") \
        .trigger(processingTime="30 seconds") \
        .start()

    return console_query, parquet_query


surge_q1, surge_q2   = write_stream(surge_agg,  "surge",   "surge_scores")
rider_q1, rider_q2   = write_stream(rider_agg,  "riders",  "rider_metrics")
threat_q1, threat_q2 = write_stream(api_threat, "threats", "api_threats")

print("=" * 55)
print("  ZomatoShield Stream Processor RUNNING")
print(f"  Kafka Broker : {KAFKA_BROKER}")
print(f"  Output Path  : {OUTPUT_PATH}")
print("  Streams      : surge | riders | threats")
print("=" * 55)

spark.streams.awaitAnyTermination()
