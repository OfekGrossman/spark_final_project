from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time
from config import BOOTSTRAP, KAFKA_PACKAGE, ALERTS_TOPIC, ENRICHED_EVENT_SCHEMA

#Start spark
spark = (
    SparkSession.builder
    .appName("AlertCounter")
    .master('local')
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .getOrCreate()
)
print("Started Spark Session")

#Read last 15 minutes of alerts (Kafka write time, in milliseconds)
start_ts = int((time.time() - 15 * 60) * 1000)

alerts_df = (
    spark.read
    .format('kafka')
    .option('kafka.bootstrap.servers', BOOTSTRAP)
    .option('subscribe', ALERTS_TOPIC)
    .option('startingTimestamp', start_ts)
    .option('startingOffsetsByTimestampStrategy', 'latest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), ENRICHED_EVENT_SCHEMA).alias('alert'))
    .select('alert.*')
)

#Aggregate and print
alerts_df.agg(
    F.count('*').alias('num_of_rows'),
    F.sum(F.when(F.lower('color_name') == 'black', 1).otherwise(0)).alias('num_of_black'),
    F.sum(F.when(F.lower('color_name') == 'white', 1).otherwise(0)).alias('num_of_white'),
    F.sum(F.when(F.lower('color_name') == 'silver', 1).otherwise(0)).alias('num_of_silver'),
    F.max('speed').alias('maximum_speed'),
    F.max('gear').alias('maximum_gear'),
    F.max('rpm').alias('maximum_rpm'),
).show(truncate=False)

#Stop spark
spark.stop()
print("Stopped Spark Session")
