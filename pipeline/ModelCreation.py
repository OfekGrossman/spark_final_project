from pyspark.sql import SparkSession
import pandas as pd
from config import CAR_MODELS_PATH, CAR_COLORS_PATH, CAR_MODELS_SCHEMA, CAR_COLORS_SCHEMA

#car_models
car_models = {
    'model_id':[1,2,3,4,5,6,7]
    ,'car_brand':['Mazda','Mazda','Toyota','Hyundai','Kia','Kia','Kia']
    ,'car_model':['3','6','Corolla','i20','Sportage','Rio','Picanto']
    }

#car_colors
car_colors = {
    'color_id':[1,2,3,4,5,6,7]
    ,'color_name':['Black','Red','Gray','White','Green','Blue','Pink']
    }

#Start spark
spark = (
    SparkSession.builder
    .appName("ModelCreation")
    .master('local')
    .getOrCreate()
)
print("Started spark session")

#create dataframes

car_models_df = spark.createDataFrame(pd.DataFrame(car_models), schema = CAR_MODELS_SCHEMA)

car_colors_df = spark.createDataFrame(pd.DataFrame(car_colors), schema = CAR_COLORS_SCHEMA)

#Write data to parquet

car_models_df.write.parquet(CAR_MODELS_PATH, mode = 'overwrite')

car_colors_df.write.parquet(CAR_COLORS_PATH, mode = 'overwrite')

#Stop spark

spark.stop()

print("Stopped spark session")
