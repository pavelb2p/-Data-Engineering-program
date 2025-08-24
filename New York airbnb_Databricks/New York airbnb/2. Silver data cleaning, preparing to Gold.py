# Databricks notebook source
from pyspark.sql import functions as F
import pyspark.sql.types as T
from pyspark.sql import DataFrame

df_bronze_layer = spark.read.format("delta").table("pavlo_mistsenko.bronze.nyc_2019")
# display(df_bronze_layer)

def data_cleaning(df: DataFrame):
    rows_before = df.count()
    df = df.dropDuplicates()
    print(f"droped duplicates : {rows_before - df.count()}")
    
    df = df.withColumn("rules", F.map_from_arrays(
    F.array(F.lit("name shoud not be null"), 
            F.lit("name length shoud be greater than 3"), 
            F.lit("id shoud not be null"), 
            F.lit("id shoud be number")),
    F.array(
        F.col("name").isNotNull(),
        ((F.length(F.col("name")) > 3)),
        F.col("id").isNotNull(),
        F.col("id").cast(T.IntegerType()).isNotNull())
    )
                       )
    
    df = df.withColumn("Status",
                   F.when(
                       (F.col("rules")["name shoud not be null"] == False) | 
                       (F.col("rules")["name length shoud be greater than 3"] == False) |
                       (F.col("rules")["id shoud not be null"] == False) | 
                       (F.col("rules")["id shoud be number"] == False), 
                       "quarantine"
                   ).otherwise("healthy")
                   )
                                    
    most_frequent_neighbourhood_group = (df.groupBy("neighbourhood_group")
                   .count()
                   .orderBy(F.col("count").desc())
                   .limit(1)
                   .collect()[0][0]
                   )
    
    replace_null_df = df.fillna(
        {
        "id": "0000000",
        "name": "unknown",
        "host_id": "00000000",
        "host_name": "unknown",
        "neighbourhood_group": most_frequent_neighbourhood_group,
        "neighbourhood": "unknown",
        "latitude": "0.00000",
        "longitude": "0.00000",
        "room_type": "unknown",
        "price": 0,
        "minimum_nights": 0,
        "number_of_reviews": 0,
        "last_review": "1900-01-01",
        "reviews_per_month": 0.00,
        "calculated_host_listings_count": 0,
        "availability_365": 0
        }
    )

    regex_clean_non_numbers = "[^0-9]"
    regex_clean_non_english_symbols_space = "[^a-zA-Z\\s]"
    regex_clean_non_english_symbols_slash = "[^a-zA-Z\\/ ]"
    unknown_string = "unknown"
    
    normalization_data = (
        replace_null_df
        .withColumn("id", 
                    F.when(F.trim(F.regexp_replace(F.col("id"), regex_clean_non_numbers, "")) == "", "0000000")
                    .otherwise(F.lpad(F.regexp_replace(F.col("id"), regex_clean_non_numbers, ""), 7, "0")))

        .withColumn( "name", 
                    F.when(F.trim(F.regexp_replace(F.regexp_replace(F.col("name"), regex_clean_non_english_symbols_space, ""), "\\s+", " ")) == "", unknown_string) 
                    .otherwise(F.lower(F.trim(F.regexp_replace(F.regexp_replace(F.col("name"), regex_clean_non_english_symbols_space, ""), "\\s+", " ")))))
        
        .withColumn("host_id", 
                    F.when(F.trim(F.regexp_replace(F.col("host_id"), regex_clean_non_numbers, "")) == "", "00000000")
                    .otherwise(F.lpad(F.regexp_replace(F.col("host_id"), regex_clean_non_numbers, ""), 8, "0")))
        
        .withColumn("host_name", F.when(F.trim(F.regexp_replace(F.regexp_replace(F.col("host_name"), regex_clean_non_english_symbols_space, ""), "\\s+", " ")) == "", unknown_string)
                    .otherwise(F.lower(F.trim(F.regexp_replace(F.regexp_replace(F.col("host_name"), regex_clean_non_english_symbols_space, ""), "\\s+", " ")))))

        .withColumn("neighbourhood", 
                    F.when(F.trim(F.regexp_replace(F.regexp_replace(F.col("neighbourhood"), regex_clean_non_english_symbols_space, ""), "\\s+", " ")) == "", unknown_string) 
                    .otherwise(F.lower(F.trim(F.regexp_replace(F.regexp_replace(F.col("neighbourhood"), regex_clean_non_english_symbols_space, ""), "\\s+", " ")))))
        
        .withColumn("latitude", 
                    F.when(F.trim(F.regexp_replace(F.col("latitude"), regex_clean_non_numbers, "")) == "", "0.00000")
                    .otherwise(F.format_string("%02.5f", F.col("latitude").cast("double"))))
        
        .withColumn("longitude", 
                    F.when(F.trim(F.regexp_replace(F.col("longitude"), regex_clean_non_numbers, "")) == "", "0.00000")
                    .otherwise(F.format_string("%02.5f", F.col("longitude").cast("double"))))
        
        .withColumn("room_type", 
                    F.when(F.trim(F.regexp_replace(F.regexp_replace(F.col("room_type"), regex_clean_non_english_symbols_slash, ""), "\\s+", " ")) == "", unknown_string)
                    .otherwise(F.lower(F.trim(F.regexp_replace(F.col("room_type"), regex_clean_non_english_symbols_slash, "")))))
        
        .withColumn("reviews_per_month", 
                    F.when(F.trim(F.regexp_replace(F.col("reviews_per_month"), "[^0-9.]", "")) == "", "0.00")
                    .otherwise(F.format_string("%02.2f", F.col("reviews_per_month"))))
    )
    
    return normalization_data

spark.sql(f"""DROP TABLE IF EXISTS `pavlo_mistsenko`.`silver`.`normalized_nyc_2019`""");
spark.sql(f"""CREATE TABLE IF NOT EXISTS `pavlo_mistsenko`.`silver`.`normalized_nyc_2019`(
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
  reviews_per_month STRING,
  calculated_host_listings_count INTEGER,
  availability_365 INTEGER,
  rules MAP<STRING, BOOLEAN>,
  status STRING
) USING DELTA;""")

normalized_df = data_cleaning(df_bronze_layer)

write_data = (normalized_df
              .write
              .format("delta")
              .mode("overwrite")
              .saveAsTable("pavlo_mistsenko.silver.normalized_nyc_2019"))

df = spark.read.format("delta").table("pavlo_mistsenko.silver.normalized_nyc_2019")
display(df)
df.printSchema()