# Databricks notebook source
pip install geopy


dbutils.library.restartPython()


from pyspark.sql import functions as F
from pyspark.sql.window import Window as W
from geopy.geocoders import Nominatim
import pyspark.sql.types as T


df = spark.read.format("delta").table("pavlo_mistsenko.silver.normalized_nyc_2019")
display(df)
df.printSchema()
# df.show(1)


most_popular_host_name_word = (df.withColumn("host_name", F.explode(F.split("host_name", " ")))
                      .where(F.length("host_name") > 3)
                      .groupBy("host_name").count()
                      .orderBy(F.desc("count")))

print("The most popular word that are using in host_name is:")
most_popular_host_name_word.show(1)

average_price_nh = (df
                    .groupBy("neighbourhood")
                    .agg(F.avg("price").cast(T.IntegerType()).alias("average_price_of_neighbourhood"))
                    )

average_price_nh = (average_price_nh
                    .orderBy("neighbourhood")
                    )

average_price_nh.show()


from pyspark.sql import functions as F

quantiles = df.approxQuantile("price", [0.25, 0.75], 0.01)
Q1, Q3 = quantiles
IQR = Q3 - Q1

lower_bound = Q1 - 1.5 * IQR
upper_bound = Q3 + 1.5 * IQR

print(f"Q1 (25th percentile): {Q1}")
print(f"Q3 (75th percentile): {Q3}")
print(f"IQR: {IQR}")
print(f"Lower bound for outliers: {lower_bound}")
print(f"Upper bound for outliers: {upper_bound}")

outliers_df = df.filter((F.col("price") < lower_bound) | (F.col("price") > upper_bound))
filtered_df = df.filter((F.col("price") >= lower_bound) & (F.col("price") <= upper_bound))

print(f"Total rows before filtering: {df.count()}")
print(f"Rows considered outliers: {outliers_df.count()}")
print(f"Rows after removing outliers: {filtered_df.count()}")

print("Sample outliers:")
outliers_df.show(10)