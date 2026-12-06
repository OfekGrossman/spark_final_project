from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import pandas as pd

#models ans schemas definition

#car_models
car_models = {
    'model_id':[1,2,3,4,5,6,7]
    ,'car_brand':['Mazda','Mazda','Toyota','Hyundai','Kia','Kia','Kia']
    ,'car_model':['3','6','Corolla','i20','Sportage','Rio','Picanto']
    }

car_models_schema = T.StructType([
    T.StructField('model_id',T.IntegerType()),
    T.StructField('car_brand',T.StringType()),
    T.StructField('car_model',T.StringType())
])

#car_colors
car_colors = {
    'color_id':[1,2,3,4,5,6,7]
    ,'color_name':['Black','Red','Gray','White','Green','Blue','Pink']
    }

car_colors_schema = T.StructType([
    T.StructField('color_id',T.IntegerType()),
    T.StructField('color_name',T.StringType()),
])

#Start spark
spark = (
    SparkSession.builder
    .appName("mid_project_ModelCreation")
    .master('local')
    .getOrCreate()
)
print("Started spark session")

#create dataframes

car_models_df = spark.createDataFrame(pd.DataFrame(car_models), schema = car_models_schema)

car_colors_df = spark.createDataFrame(pd.DataFrame(car_colors), schema = car_colors_schema)

#Write data to parquet

car_models_df.write.parquet('/home/developer/spark_final_project/data/dims/car_models',mode = 'overwrite')

car_colors_df.write.parquet('/home/developer/spark_final_project/data/dims/car_colors',mode = 'overwrite')

#Stop spark

spark.stop()

print("Stopped spark session")



