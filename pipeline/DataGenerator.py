from pyspark.sql import SparkSession
from kafka import KafkaProducer
import time
import datetime
import random
import json

TOPIC = 'sensors-sample'
BOOTSTRAP = 'course-kafka:9092'

#Start spark
spark = (
    SparkSession.builder
    .appName("mid_project_ModelCreation")
    .master('local')
    .getOrCreate()
)
print("Started Spark Session")

#Data read
cars = [row["car_id"] for row in spark.read.parquet('/home/developer/spark_final_project/data/dims/cars').select("car_id").collect()]

#Stop spark
spark.stop()
print('Stopped Spark Session')

# Kafka producer setup
producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, value_serializer=lambda v: json.dumps(v).encode('utf-8'))

print("Starting data generation")

try:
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
            producer.send(topic = TOPIC, value = event)
        producer.flush()
        time.sleep(1)
except KeyboardInterrupt: # ctrl+c to stop
    pass

producer.flush()
producer.close()
print("Data generation stopped")

