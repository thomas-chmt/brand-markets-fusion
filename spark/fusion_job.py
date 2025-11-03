import os, json
from pyspark.sql import SparkSession, functions as F, types as T
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
import oracledb
from dotenv import load_dotenv

load_dotenv()

KAFKA_BROKERS  = os.getenv("KAFKA_BROKERS", "kafka:9092")
ORACLE_HOST    = os.getenv("ORACLE_HOST", "oracle")
ORACLE_PORT    = int(os.getenv("ORACLE_PORT", "1522"))
ORACLE_SERVICE = os.getenv("ORACLE_SERVICE", "FREEPDB1")
ORACLE_USER    = os.getenv("ORACLE_USER", "bmf_user")
ORACLE_PASSWORD= os.getenv("ORACLE_PASSWORD", "bmf_password")

TOPIC_REDDIT = "social.reddit.raw"
TOPIC_NEWS   = "news.headlines.raw"
TOPIC_QUOTES = "market.quotes.raw"

analyzer = SentimentIntensityAnalyzer()

def make_spark():
    return (SparkSession.builder
            .appName("bmf-fusion")
            .getOrCreate())

# IMPORTANT: use a concrete returnType (not a string) so SparkSession isn't needed at import time
@F.udf(T.DoubleType())
def vader_score(text):
    if not text:
        return 0.0
    try:
        return float(analyzer.polarity_scores(text)["compound"])
    except Exception:
        return 0.0

def write_signals_to_oracle(df, epoch_id):
    rows = df.collect()
    if not rows:
        return
    dsn = oracledb.makedsn(ORACLE_HOST, ORACLE_PORT, service_name=ORACLE_SERVICE)
    with oracledb.connect(user=ORACLE_USER, password=ORACLE_PASSWORD, dsn=dsn) as conn:
        cur = conn.cursor()
        sql = '''INSERT INTO signals_live
                 (ticker, window_start, window_end, sentiment_avg, sentiment_delta,
                  price_return_5m, divergence_score, anomaly, top_terms, drivers)
                 VALUES (:1,:2,:3,:4,:5,:6,:7,:8,:9,:10)'''
        for r in rows:
            cur.execute(sql, [
                r['ticker'],
                r['window_start'],
                r['window_end'],
                float(r['sentiment_avg']) if r['sentiment_avg'] is not None else 0.0,
                float(r['sentiment_avg']) if r['sentiment_avg'] is not None else 0.0,  # placeholder delta
                float(r['price_return_5m']) if r['price_return_5m'] is not None else 0.0,
                float(r['divergence_score']) if r['divergence_score'] is not None else 0.0,
                1 if r['anomaly'] else 0,
                json.dumps(r['top_terms']) if r['top_terms'] else None,
                json.dumps(r['drivers']) if r['drivers'] else None
            ])
        conn.commit()

def main():
    spark = make_spark()
    spark.sparkContext.setLogLevel("WARN")

    def read_topic(topic):
        return (spark.readStream
                .format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BROKERS)
                .option("subscribe", topic)
                .option("startingOffsets", "latest")
                .load()
                .select(F.col("timestamp").alias("kafka_ts"),
                        F.col("value").cast("string").alias("value")))

    reddit = read_topic(TOPIC_REDDIT)
    news   = read_topic(TOPIC_NEWS)
    quotes = read_topic(TOPIC_QUOTES)

    schema_text = T.StructType([
        T.StructField("ts", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("brand", T.StringType()),
        T.StructField("ticker", T.StringType()),
        T.StructField("title", T.StringType()),
        T.StructField("text", T.StringType()),
        T.StructField("url", T.StringType()),
        T.StructField("meta", T.MapType(T.StringType(), T.StringType()))
    ])
    schema_quotes = T.StructType([
        T.StructField("ts", T.StringType()),
        T.StructField("ticker", T.StringType()),
        T.StructField("price", T.DoubleType()),
        T.StructField("open", T.DoubleType()),
        T.StructField("high", T.DoubleType()),
        T.StructField("low", T.DoubleType()),
        T.StructField("volume", T.DoubleType())
    ])

    text_df = (reddit.unionByName(news, allowMissingColumns=True)
               .select(F.from_json("value", schema_text).alias("j")).select("j.*")
               .withColumn("event_ts", F.to_timestamp("ts"))
               .withWatermark("event_ts", "10 minutes")
               .withColumn("sentiment", vader_score(F.concat_ws(" ", "title", "text"))))

    quotes_df = (quotes
                 .select(F.from_json("value", schema_quotes).alias("j")).select("j.*")
                 .withColumn("quote_ts", F.to_timestamp("ts"))
                 .withWatermark("quote_ts", "10 minutes"))

    win_text = (text_df
                .groupBy(F.window("event_ts", "5 minutes", "1 minute"), "ticker")
                .agg(F.avg("sentiment").alias("sentiment_avg"),
                     F.count("*").alias("mention_count")))

    win_price = (quotes_df
                 .groupBy(F.window("quote_ts", "5 minutes", "1 minute"), "ticker")
                 .agg(((F.last("price", ignorenulls=True) - F.first("price", ignorenulls=True))
                       / F.first("price", ignorenulls=True)).alias("price_return_5m")))

    joined = (win_text.join(
                    win_price,
                    (win_text.ticker == win_price.ticker) & (win_text.window == win_price.window),
                    "inner")
              .select(win_text.ticker.alias("ticker"),
                      win_text.window.start.alias("window_start"),
                      win_text.window.end.alias("window_end"),
                      "sentiment_avg", "mention_count", "price_return_5m"))

    # streaming-safe simple features (no non-time window functions)
    signals = (joined
               .withColumn("divergence_score", F.col("sentiment_avg") - F.col("price_return_5m"))
               .withColumn("anomaly", (F.col("mention_count") > F.lit(0)).cast("boolean"))
               .withColumn("top_terms", F.array().cast("array<string>"))
               .withColumn("drivers", F.array().cast("array<map<string,string>>"))
               )

    (signals.writeStream
        .outputMode("append")  # must be append for stream-stream join
        .foreachBatch(write_signals_to_oracle)
        .option("checkpointLocation", "/tmp/bmf_checkpoint_signals")
        .start()
        .awaitTermination())

if __name__ == "__main__":
    main()

