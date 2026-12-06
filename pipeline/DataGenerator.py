from pyspark.sql import SparkSession
from kafka import KafkaProducer
import time

#Start spark
spark = (
    SparkSession.builder
    .appName("mid_project_ModelCreation")
    .master('local')
    .getOrCreate()
)
print("Started spark session")

#Data read
cars_df = spark.read.parquet('/home/developer/spark_final_project/data/dims/cars')

# Kafka producer setup
producer = KafkaProducer(bootstrap_servers='course-kafka:9092', value_serializer=lambda v: v.encode('utf-8'))

cars_json = cars_df.toJSON()

for car in cars_json.collect():
    producer.send(topic = 'sensors-sample', value = car)
    producer.flush()
    time.sleep(1)


#Stop spark
spark.stop()
print('Stopped spark session')
