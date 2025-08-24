# Databricks notebook source
import pyspark.sql.types as T
from delta.tables import DeltaTable

nyc_schema = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("host_id", T.StringType()),
    T.StructField("host_name", T.StringType()),
    T.StructField("neighbourhood_group", T.StringType()),
    T.StructField("neighbourhood", T.StringType()),
    T.StructField("latitude", T.StringType()),
    T.StructField("longitude", T.StringType()),
    T.StructField("room_type", T.StringType()),
    T.StructField("price", T.IntegerType()),
    T.StructField("minimum_nights", T.IntegerType()),
    T.StructField("number_of_reviews", T.IntegerType()),
    T.StructField("last_review", T.DateType()),
    T.StructField("reviews_per_month", T.DoubleType()),
    T.StructField("calculated_host_listings_count", T.IntegerType()),
    T.StructField("availability_365", T.IntegerType())
    ])

nyc_df = (spark.read
          .format("csv")
          .option("header", "true")
          .schema(nyc_schema)
          .load("dbfs:/FileStore/pavlo_mistsenko/bronze/AB_NYC_2019.csv"))

create_nyc_df = (DeltaTable.createIfNotExists(spark)
                .tableName("pavlo_mistsenko.bronze.nyc_2019")
                .addColumns(nyc_schema))


spark.sql(f"""DROP TABLE IF EXISTS `pavlo_mistsenko`.`bronze`.`nyc_2019`""");
spark.sql(f"""CREATE TABLE IF NOT EXISTS `pavlo_mistsenko`.`bronze`.`nyc_2019`(
  id STRING, 
  name STRING,
  host_id STRING,
  host_name STRING,
  neighbourhood_group STRING,
  neighbourhood STRING,
  latitude STRING,
  longitude STRING,
  room_type STRING,
  price INTEGER,
  minimum_nights INTEGER,
  number_of_reviews INTEGER,
  last_review DATE,
  reviews_per_month DOUBLE,
  calculated_host_listings_count INTEGER,
  availability_365 INTEGER
) USING DELTA;""")

write_data_to_bronze = (nyc_df
              .write
              .format("delta")
              .mode("append")
              .saveAsTable("pavlo_mistsenko.bronze.nyc_2019"))

df = spark.read.format("delta").table("pavlo_mistsenko.bronze.nyc_2019")
display(df)