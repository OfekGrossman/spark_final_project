from pyspark.sql import SparkSession
import pandas as pd
import random
from config import CARS_PATH, CARS_SCHEMA

#generate cars
cars = {'car_id':[],'driver_id':[],'model_id':[],'color_id':[]}

cars['car_id'] = random.sample(range(1000000, 10000000), 20)
cars['driver_id'] = random.sample(range(100000000, 1000000000), 20)
cars['model_id'] = random.choices(range(1,8), k=20)
cars['color_id'] = random.choices(range(1,8), k=20)

#Start spark
spark = (
    SparkSession.builder
    .appName("CarsGenerator")
    .master('local')
    .getOrCreate()
)
print("Started spark session")

#create dataframes

cars_df = spark.createDataFrame(pd.DataFrame(cars), schema = CARS_SCHEMA)

#write data

cars_df.write.parquet(CARS_PATH, mode = 'overwrite')

#Stop spark

spark.stop()

print('Stopped spark session')
