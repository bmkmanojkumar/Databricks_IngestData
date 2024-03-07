# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ## Create dataframe
# MAGIC

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.functions import col, expr

# Create a Spark session


# Define the initial data
data = [
    (8635349, None, 8635349, 1),
    (10330587, 8635349, 10330587, 1),
    (12016292, 10330587, 12016292, 1),
    (14736371,	12016292,	14736371,	1)  ,
      (25452717, 14736371, 25452717, 1),
    (29719033, 25452717, 29719033, 1),
    (40959657, 29719033, 40959657, 1),
    (123,	None,	123	,1),
    (124,	123,	124,	1),
    (125,	124,	125,	1),
    (126,	125,	126,	1)
]

columns = ['bltitm_id', 'bltitm_id_prev', 'parent_id', 'level']

# Create an initial DataFrame
df = spark.createDataFrame(data, columns)

parent_map = dict([(r['bltitm_id'], r['bltitm_id_prev']) for r in df.collect()])

def find_parent(id):
    while id is not None and parent_map.get(id) is not None:
        id = parent_map[id]
    return id
spark.udf.register("find_parent_iterative", find_parent)

# Apply the iterative function to create the Parent_id column
df = df.withColumn("real_parent_id", expr("find_parent_iterative(bltitm_id)"))

df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ### After creating dataframe create temp table and use cross join

# COMMAND ----------

df.createOrReplaceTempView("df_table")

df2 = spark.sql("select t2.bltitm_id,t2.bltitm_id_prev,t1.parent_id  from df_table t1 join df_table t2 on t1.bltitm_id >= coalesce(t2.bltitm_id_prev,0) \
                and  t1.real_parent_id = t2.real_parent_id \
                 order by  t1.bltitm_id,t2.bltitm_id_prev")    


df2.createOrReplaceTempView("df2_table")

df3 = spark.sql("select *, row_number() over (partition by parent_id order by bltitm_id) level from df2_table where coalesce(bltitm_id_prev,0) != parent_id ")
df3.show(60)
display(df3)

# COMMAND ----------


