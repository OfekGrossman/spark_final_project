from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from config import (
    BOOTSTRAP, KAFKA_PACKAGE, ENRICHED_TOPIC, ALERTS_TOPIC, CHECKPOINTS_PATH,
    ENRICHED_EVENT_SCHEMA
)

#Start spark
spark = (
    SparkSession.builder
    .appName("AlertDetection")
    .master('local')
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .getOrCreate()
)
print("Started Spark Session")

#Read stream
enriched_df = (
    spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', BOOTSTRAP)
    .option('subscribe', ENRICHED_TOPIC)
    .option('startingOffsets', 'earliest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), ENRICHED_EVENT_SCHEMA).alias('event'))
    .select('event.*')
)

#Detect alerts
alerts_df = enriched_df.filter(
    (F.col('speed') > 120) &
    (F.col('expected_gear') != F.col('gear')) &
    (F.col('rpm') > 6000)
)

#Write stream
query = (
    alerts_df
    .select(
        F.to_json(F.struct('*')).alias('value')
    )
    .writeStream
    .format('kafka')
    .option('kafka.bootstrap.servers', BOOTSTRAP)
    .option('topic', ALERTS_TOPIC)
    .option('checkpointLocation', f'{CHECKPOINTS_PATH}/alert_detection')
    .outputMode('append')
    .start()
)
print("Started alert detection stream")

query.awaitTermination() # ctrl+c to stop the stream
