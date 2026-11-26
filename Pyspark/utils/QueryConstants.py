# import pyspark.sql import SparkSession
# import pyspark.sql.functions as F

def fileread(filepath):
    return spark.read.format("json").option("header","true").load(filepath)

def writetoTable(df,tableName):
    df.write.mode("overwrite").saveAsTable(tableName)
