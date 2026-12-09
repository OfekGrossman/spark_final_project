from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP = 'course-kafka:9092'
INPUT_TOPIC = 'samples-enriched'
OUTPUT_TOPIC = 'alert-data'
DATA_PATH = '/home/developer/spark_final_project/data'

#Start spark
spark = (
    SparkSession.builder
    .appName("AlertDetection")
    .master('local')
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0")
    .getOrCreate()
)
print("Started Spark Session")

enriched_event_schema = T.StructType([
    T.StructField('car_id', T.IntegerType()),
    T.StructField('event_id', T.LongType()),
    T.StructField('event_time', T.StringType()),
    T.StructField('speed', T.IntegerType()),
    T.StructField('rpm', T.IntegerType()),
    T.StructField('gear', T.IntegerType()),
    T.StructField('driver_id', T.IntegerType()),
    T.StructField('brand_name', T.StringType()),
    T.StructField('model_name', T.StringType()),
    T.StructField('color_name', T.StringType()),
    T.StructField('expected_gear', T.IntegerType()),
])

#Read stream
enriched_df = (
    spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', BOOTSTRAP)
    .option('subscribe', INPUT_TOPIC)
    .option('startingOffsets', 'earliest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), enriched_event_schema).alias('event'))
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
    .option('topic', OUTPUT_TOPIC)
    .option('checkpointLocation', f'{DATA_PATH}/checkpoints/alert_detection')
    .outputMode('append')
    .start()
)
print("Started alert detection stream")

query.awaitTermination() # ctrl+c to stop the stream

