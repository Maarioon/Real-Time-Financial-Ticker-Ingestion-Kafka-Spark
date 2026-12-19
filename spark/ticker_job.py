import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, expr, window

spark = (SparkSession.builder.appName("CryptoTickerStreaming")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.7.3")
         .getOrCreate())

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "crypto-tickers").load())

ticks = (raw.selectExpr("CAST(value AS STRING) AS value")
         .select(expr("from_json(value, 'symbol STRING, price DOUBLE, timestamp TIMESTAMP')").alias("t"))
         .select("t.*"))

agg = (ticks.withWatermark("timestamp", "10 minutes")
       .groupBy(window(col("timestamp"), "1 minute"), col("symbol"))
       .agg(avg("price").alias("moving_avg_price")))


def write_batch(df, batch_id):
    (df.select(col("window.start").alias("window_start"), "symbol", "moving_avg_price").write
       .format("jdbc").option("url", "jdbc:postgresql://localhost:5432/ticks").option("dbtable", "ticker_avg")
       .option("user", "postgres").option("password", os.environ["POSTGRES_PASSWORD"]).mode("append").save())


(agg.writeStream.outputMode("update").foreachBatch(write_batch)
    .option("checkpointLocation", "/tmp/checkpoints/ticker").start().awaitTermination())
