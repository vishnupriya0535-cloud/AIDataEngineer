from pyspark.sql import SparkSession
import QueryConstants as QC
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntergerType

def transform_order(df):
    # Perform transformations on the DataFrame
    for column_type, column_name in df.dtypes:
        if column_type == 'string':
            df = df.withColumn(column_name, F.trim(F.col(column_name)))
    df = df.filter(F.col("order_id").isNotNull())
    df = (df.withColumn("quantity", F.col("quantity").cast("integer"))
            .withColumn("price", F.col("price").cast("double"))
          )
    df = df.filter((F.col("quantity") > 0) & (F.col("price") > 0)
                   & (F.col("order_date").isNotNull()))
    return df