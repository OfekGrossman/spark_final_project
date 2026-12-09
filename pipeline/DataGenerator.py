from pyspark.sql import SparkSession
from kafka import KafkaProducer
import time
import datetime
import random
import json
from config import BOOTSTRAP, SENSORS_TOPIC, CARS_PATH

#Start spark
spark = (
    SparkSession.builder
    .appName("DataGenerator")
    .master('local')
    .getOrCreate()
)
print("Started Spark Session")

#Data read
cars = [row["car_id"] for row in spark.read.parquet(CARS_PATH).select("car_id").collect()]
print(f"Read {len(cars)} cars")

#Stop spark
spark.stop()
print("Stopped Spark Session")

# Kafka producer setup
producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, value_serializer=lambda v: json.dumps(v).encode('utf-8'))

print("Starting data generation")

while True:
    ts = int(time.time())
    for car in cars:
        event = {}
        event["event_id"] = int(f"{ts}{car}")
        event["event_time"] = datetime.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
        event["car_id"] = car
        event["speed"] = random.randint(0, 200)
        event["rpm"] = random.randint(0, 8000)
        event["gear"] = random.randint(1, 7)
        producer.send(topic = SENSORS_TOPIC, value = event)
    producer.flush()
    time.sleep(1)
