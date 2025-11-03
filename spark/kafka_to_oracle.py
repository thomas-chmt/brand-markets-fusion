from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.appName('KafkaToOracle').getOrCreate()
raw = (spark.readStream.format('kafka')
  .option('kafka.bootstrap.servers','kafka:9092')
  .option('subscribe','news.headlines.raw,market.quotes.raw')
  .option('startingOffsets','latest').load())
df = raw.select(
  F.current_timestamp().alias('ingest_ts'),
  F.col('topic').cast('string').alias('topic'),
  F.col('value').cast('string').alias('json'),
  F.coalesce(F.get_json_object(F.col('value').cast('string'), '$.ts'),
             F.get_json_object(F.col('value').cast('string'), '$.timestamp')).alias('ts'))
jdbc_url = 'jdbc:oracle:thin:@//host.docker.internal:1522/XEPDB1'
dbtable, dbuser, dbpass = 'APP.SIGNALS_RAW','APP','app_pwd'
def write_to_oracle(batch_df, batch_id):
  (batch_df.select('ingest_ts','topic','json','ts')
    .write.format('jdbc').mode('append')
    .option('url', jdbc_url).option('dbtable', dbtable)
    .option('user', dbuser).option('password', dbpass)
    .option('driver', 'oracle.jdbc.OracleDriver').save())
q = (df.writeStream.outputMode('append')
  .foreachBatch(write_to_oracle)
  .option('checkpointLocation','/tmp/ckpt_kafka_oracle').start())
q.awaitTermination()
