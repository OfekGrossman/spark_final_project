from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from config import (
    BOOTSTRAP, KAFKA_PACKAGE, SENSORS_TOPIC, ENRICHED_TOPIC,
    CARS_PATH, CAR_MODELS_PATH, CAR_COLORS_PATH, CHECKPOINTS_PATH,
    EVENT_SCHEMA
)

#Start spark
spark = (
    SparkSession.builder
    .appName("DataEnrichment")
    .master('local')
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .getOrCreate()
)
print("Started Spark Session")

#Enrichment data extraction
cars_df = spark.read.parquet(CARS_PATH)
car_models_df = spark.read.parquet(CAR_MODELS_PATH)
car_colors_df = spark.read.parquet(CAR_COLORS_PATH)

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

#Read stream
events_df = (
    spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', BOOTSTRAP)
    .option('subscribe', SENSORS_TOPIC)
    .option('startingOffsets', 'earliest')
    .load()
    .select(F.from_json(F.col('value').cast('string'), EVENT_SCHEMA).alias('event'))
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
    .option('topic', ENRICHED_TOPIC)
    .option('checkpointLocation', f'{CHECKPOINTS_PATH}/data_enrichment')
    .outputMode('append')
    .start()
)
print("Started data enrichment stream")

query.awaitTermination() # ctrl+c to stop the stream
