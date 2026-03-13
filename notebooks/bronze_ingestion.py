
import os
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from utils.spark_session import clear_output_path, create_spark_session, get_local_table_format
from utils.schema_normalizer import load_tabular_dataset, normalize_uploaded_dataframe

table_format = get_local_table_format()

input_path = os.getenv("INPUT_DATASET_PATH")
bronze_table_path = os.getenv("BRONZE_TABLE_PATH", "tables/bronze_sales")

if not input_path:
    raise RuntimeError("INPUT_DATASET_PATH was not provided to the bronze layer.")

clear_output_path(bronze_table_path)

if os.name == "nt":
    output_dir = Path(bronze_table_path)
    output_dir.mkdir(parents=True, exist_ok=True)

    df = load_tabular_dataset(input_path)
    df = normalize_uploaded_dataframe(df, input_path)
    df["ingestion_timestamp"] = pd.Timestamp.now()
    df.to_csv(output_dir / "data.csv", index=False)
else:
    input_format = Path(input_path).suffix.lower().lstrip(".")
    if input_format not in {"csv", "json"}:
        raise RuntimeError("The pipeline currently supports CSV or JSON input files.")

    spark = create_spark_session("BronzeIngestion")
    df = (
        spark.read.format(input_format)
        .option("header", input_format == "csv")
        .option("inferSchema", True)
        .load(input_path)
    )

    df = df.withColumn("ingestion_timestamp", F.current_timestamp())
    df.write.format(table_format).mode("overwrite").save(bronze_table_path)

print("Bronze table created successfully")
