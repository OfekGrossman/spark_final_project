from pyspark.sql import functions as F
from pyspark.sql import types as T
import pandas as pd
import random
from pyspark.sql import SparkSession

#generate cars
cars = {'car_id':[],'driver_id':[],'model_id':[],'color_id':[]}

cars_schema = T.StructType([
    T.StructField('car_id',T.IntegerType()),
    T.StructField('driver_id',T.IntegerType()),
    T.StructField('model_id',T.IntegerType()),
    T.StructField('color_id',T.IntegerType()),
])

cars['car_id'] = random.sample(range(1000000, 10000000), 20)
cars['driver_id'] = random.sample(range(100000000, 1000000000),20)
cars['model_id'] = random.choices(range(1,8),k=20)
cars['color_id'] = random.choices(range(1,8),k=20)

#Start spark
spark = (
    SparkSession.builder
    .appName("mid_project_ModelCreation")
    .master('local')
    .getOrCreate()
)
print("Started spark session")

#create dataframes

cars_df = spark.createDataFrame(pd.DataFrame(cars),schema = cars_schema)

#write data

cars_df.write.parquet('/home/developer/spark_final_project/data/dims/cars', mode = 'overwrite')

#Stop spark

spark.stop()

print('Stopped spark session')
