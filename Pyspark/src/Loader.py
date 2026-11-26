from pyspark.sql import SparkSession
import QueryConstants as QC
from pyspark.sql import functions as F

def load_to_table(df, output_path, batch_id):

    final_df = df.withColumn(
        "batch_id",
        F.lit(batch_id))

    # Write to table
    (
       QC.writetoTable(final_df, table_name)
    )

    return table_name