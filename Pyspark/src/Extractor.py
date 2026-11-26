import sys
from pyspark.sql import SparkSession
import QueryConstants as QC
import pyspark.sql.functions as F
from Transformer import transform_order
from Loader import load_to_table

def main():
    spark = (SparkSession.builder.appName("Extractor").getOrCreate())
    try:
        df = QC.fileread(filepath)
        transformed_df = transform_order(df)
        output_path = "s3://ordersdata25/processed_orders/"
        batch_id = "2026-01-01"
        table_name = load_to_table(transformed_df, output_path, batch_id)
        if transformed_df.count() == 0:
            print("No valid records to load.")
            return
        else:
            load_to_table(transformed_df, output_path, batch_id)
        return df
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
