from pyspark.sql import SparkSession
import logging
from pyspark.sql.functions import col, sum as spark_sum, when

def get_spark_session():
    try:
        return SparkSession.builder.appName("sales_etl").getOrCreate()
    except Exception as e:
        logging.error(f"Error creating the sparksession:{e}")
        raise

def extract(path):
    try:
        spark = get_spark_session()
        df = spark.read.csv(path, header = True, inferSchema = True)
        df.printSchema()
        df.show(5)
        return df
    except Exception as e:
        logging.error(f"error extracting the file:{e}")
        raise

def transform(df):
    try:
        df = df.fillna({'customer_email' : 'unknown@email.com', 'region' : 'Unknown'})
        df = df.withColumn('total_price', col('quantity')*col('unit_price'))
        df.select([spark_sum(when(col(c).isNull(),1).otherwise(0)).alias(c) for c in df.columns]).show()
        df.show(5)
        return df
    except Exception as e:
        logging.error(f"Error transforming data:{e}")
        raise

def load(df):
    try:
        df.write.mode('overwrite').parquet('data/processed/sales_cleaned_spark')
    except Exception as e:
        logging.error(f"Error loading data to parquet:{e}")
        raise
    else:
        print("Successfully loaded data to parquet")

def run_pipeline(path):
    try:
        df = extract(path)
        df1 = transform(df)
        load(df1)
    except Exception as e:
        logging.error(f"Error running the pipline:{e}")
        raise
    


run_pipeline("data/raw/sales.csv")



