import pandas as pd
from kafka import KafkaProducer
import time
import datetime
import random
import json

TOPIC = 'sensors-sample'
BOOTSTRAP = 'course-kafka:9092'

#Data read
cars = pd.read_parquet('/home/developer/spark_final_project/data/dims/cars', columns=['car_id'])['car_id'].tolist()
print(f"Read {len(cars)} cars")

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
        producer.send(topic = TOPIC, value = event)
    producer.flush()
    time.sleep(1)
