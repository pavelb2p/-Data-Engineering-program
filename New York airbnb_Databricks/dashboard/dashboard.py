# Databricks notebook source
from pyspark.sql import functions as F


# COMMAND ----------

df = spark.read.format("delta").table("pavlo_mistsenko.silver.normalized_nyc_2019")
# display(df)
df.show(1)

# COMMAND ----------


# Кількість апартаментів в neighbourhood_group (від 100).
df_neighbourhood_group = (df.groupBy("neighbourhood_group")
    .count()
    .filter(F.col("count") > 100)
    .orderBy(F.desc("count")))
# df_neighbourhood_group.show()
display(df_neighbourhood_group)

# Кількість апартаментів (більше ніж 1) по room_type, без врахування "unknown"
df_room_type = (df.groupBy("room_type")
    .count()
    .filter((F.col("count") > 1) & (F.col("room_type") != "unknown"))
    .orderBy(F.desc("count")))
# df_room_type.show()
display(df_room_type)

# COMMAND ----------

# Кількість апартаментів по статусу
status_count = (df.groupBy("status")
    .count()
    .orderBy(F.desc("count")))
# status_count.show()
display(status_count)

# COMMAND ----------

