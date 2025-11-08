# spark/kafka_to_oracle.py
import os
from pyspark.sql import SparkSession, functions as F

APP_NAME         = "KafkaToOracle"
KAFKA_BROKERS    = os.getenv("KAFKA_BROKERS", "kafka:9092")
KAFKA_TOPICS     = os.getenv("KAFKA_TOPICS", "news.headlines.raw,market.quotes.raw")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
CHECKPOINT_DIR   = os.getenv("CHECKPOINT_DIR", "/tmp/ckpt_kafka_oracle")

ORACLE_HOST      = os.getenv("ORACLE_HOST", "oracle")
ORACLE_PORT      = os.getenv("ORACLE_PORT", "1521")
ORACLE_SERVICE   = os.getenv("ORACLE_SERVICE", "XEPDB1")
ORACLE_USER      = os.getenv("ORACLE_USER", "APP")
ORACLE_PASSWORD  = os.getenv("ORACLE_PASSWORD", "app_pwd")
DBTABLE          = os.getenv("ORACLE_DBTABLE", "APP.SIGNALS_RAW")

JDBC_URL         = f"jdbc:oracle:thin:@//{ORACLE_HOST}:{ORACLE_PORT}/{ORACLE_SERVICE}"

spark = (
    SparkSession.builder
    .appName(APP_NAME)
    .getOrCreate()
)

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKERS)
    .option("subscribe", KAFKA_TOPICS)
    .option("startingOffsets", STARTING_OFFSETS)
    .load()
)

# The Kafka 'value' is bytes; cast to string then extract ts if present
# ... existing df build ...
value_str = F.col("value").cast("string")
df = raw.select(
    F.current_timestamp().alias("ingest_ts"),
    F.col("topic").cast("string").alias("topic"),
    value_str.alias("json"),
    F.coalesce(F.get_json_object(value_str, "$.ts"),
               F.get_json_object(value_str, "$.timestamp")).alias("ts")
)

# NEW: uppercase the column names to match Oracle table
df_u = df.select(
    F.col("ingest_ts").alias("INGEST_TS"),
    F.col("topic").alias("TOPIC"),
    F.col("json").alias("JSON"),
    F.col("ts").alias("TS")
)

def write_to_oracle(batch_df, batch_id):
    (batch_df
      .write.format("jdbc").mode("append")
      .option("url", JDBC_URL)
      .option("dbtable", DBTABLE)
      .option("user", ORACLE_USER)
      .option("password", ORACLE_PASSWORD)
      .option("driver", "oracle.jdbc.OracleDriver")
      .save())

q = (df_u.writeStream.outputMode("append")
      .foreachBatch(write_to_oracle)
      .option("checkpointLocation", CHECKPOINT_DIR)
      .start())
q.awaitTermination()

