from pyspark.sql import types as T

#Kafka
BOOTSTRAP = 'course-kafka:9092'
KAFKA_PACKAGE = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0'

SENSORS_TOPIC = 'sensors-sample'
ENRICHED_TOPIC = 'samples-enriched'
ALERTS_TOPIC = 'alert-data'

#Paths
DATA_PATH = '/home/developer/spark_final_project/data'
CARS_PATH = f'{DATA_PATH}/dims/cars'
CAR_MODELS_PATH = f'{DATA_PATH}/dims/car_models'
CAR_COLORS_PATH = f'{DATA_PATH}/dims/car_colors'
CHECKPOINTS_PATH = f'{DATA_PATH}/checkpoints'

#Schemas
CARS_SCHEMA = T.StructType([
    T.StructField('car_id', T.IntegerType()),
    T.StructField('driver_id', T.IntegerType()),
    T.StructField('model_id', T.IntegerType()),
    T.StructField('color_id', T.IntegerType()),
])

CAR_MODELS_SCHEMA = T.StructType([
    T.StructField('model_id', T.IntegerType()),
    T.StructField('car_brand', T.StringType()),
    T.StructField('car_model', T.StringType()),
])

CAR_COLORS_SCHEMA = T.StructType([
    T.StructField('color_id', T.IntegerType()),
    T.StructField('color_name', T.StringType()),
])

EVENT_SCHEMA = T.StructType([
    T.StructField('event_id', T.LongType()),
    T.StructField('event_time', T.StringType()),
    T.StructField('car_id', T.IntegerType()),
    T.StructField('speed', T.IntegerType()),
    T.StructField('rpm', T.IntegerType()),
    T.StructField('gear', T.IntegerType()),
])

ENRICHED_EVENT_SCHEMA = T.StructType(EVENT_SCHEMA.fields + [
    T.StructField('driver_id', T.IntegerType()),
    T.StructField('brand_name', T.StringType()),
    T.StructField('model_name', T.StringType()),
    T.StructField('color_name', T.StringType()),
    T.StructField('expected_gear', T.IntegerType()),
])
