from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

BOOTSTRAP = 'course-kafka:9092'
INPUT_TOPIC = 'sensors-sample'
OUTPUT_TOPIC = 'samples-enriched'
DATA_PATH = '/home/developer/spark_final_project/data'

#Start spark
spark = (
    SparkSession.builder
    .appName("DataEnrichment")
    .master('local')
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0")
    .getOrCreate()
)
print("Started Spark Session")

#Enrichment data extraction
cars_df = spark.read.parquet(f'{DATA_PATH}/dims/cars')
car_models_df = spark.read.parquet(f'{DATA_PATH}/dims/car_models')
car_colors_df = spark.read.parquet(f'{DATA_PATH}/dims/car_colors')

cars_enriched_df = F.broadcast(
    cars_df
    .join(car_models_df, 'model_id')
    .join(car_colors_df, 'color_id')
    .select(
        'car_id',
        'driver_id',
        F.col('car_brand').alias('brand_name'),
        F.col('car_model').alias('model_name'),
        'color_name'
    )
    .cache()
)

event_schema = T.StructType([
    T.StructField('event_id', T.LongType()),
    T.StructField('event_time', T.StringType()),
    T.StructField('car_id', T.IntegerType()),
    T.StructField('speed', T.IntegerType()),
    T.StructField('rpm', T.IntegerType()),
    T.StructField('gear', T.IntegerType()),
])

#Read stream
events_df = (
    spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', BOOTSTRAP)
    .option('subscribe', INPUT_TOPIC)
    .option('startingOffsets', 'earliest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), event_schema).alias('event'))
    .select('event.*')
)

#Enrich events
enriched_df = (
    events_df
    .join(cars_enriched_df, 'car_id', 'left')
    .withColumn('expected_gear', F.round(F.col('speed') / 30).cast('int'))
)

#Write stream
query = (
    enriched_df
    .select(
        F.to_json(F.struct('*')).alias('value')
    )
    .writeStream
    .format('kafka')
    .option('kafka.bootstrap.servers', BOOTSTRAP)
    .option('topic', OUTPUT_TOPIC)
    .option('checkpointLocation', f'{DATA_PATH}/checkpoints/data_enrichment')
    .outputMode('append')
    .start()
)
print("Started data enrichment stream")

query.awaitTermination() # ctrl+c to stop the stream