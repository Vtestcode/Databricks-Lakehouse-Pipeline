
import os
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from utils.schema_normalizer import normalize_uploaded_dataframe
from utils.spark_session import clear_output_path, create_spark_session, get_local_table_format
from data_quality.quality_checks import run_quality_checks

table_format = get_local_table_format()

bronze_path = os.getenv("BRONZE_TABLE_PATH", "tables/bronze_sales")
silver_path = os.getenv("SILVER_TABLE_PATH", "tables/silver_sales")

clear_output_path(silver_path)

if os.name == "nt":
    bronze_file = Path(bronze_path) / "data.csv"
    silver_dir = Path(silver_path)
    silver_dir.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(bronze_file)
    df = normalize_uploaded_dataframe(df, bronze_file)
    df_clean = (
        df.drop_duplicates(subset=["order_id"])
        .fillna({"quantity": 0, "price": 0})
        .assign(total_amount=lambda frame: frame["quantity"] * frame["price"])
    )

    run_quality_checks(df_clean)
    df_clean.to_csv(silver_dir / "data.csv", index=False)
else:
    spark = create_spark_session("SilverTransformation")
    df = spark.read.format(table_format).load(bronze_path)

    df_clean = (
        df.dropDuplicates(["order_id"])
        .fillna({"quantity": 0, "price": 0})
        .withColumn("total_amount", F.col("quantity") * F.col("price"))
    )

    run_quality_checks(df_clean)
    df_clean.write.format(table_format).mode("overwrite").save(silver_path)

print("Silver table created successfully")
