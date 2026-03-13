
import pandas as pd

def run_quality_checks(dataframe):
    if isinstance(dataframe, pd.DataFrame):
        pandas_df = dataframe
    else:
        pandas_df = dataframe.toPandas()

    if pandas_df["order_id"].isnull().any():
        raise Exception("Data Quality Validation Failed: order_id contains nulls")

    if pandas_df["order_id"].duplicated().any():
        raise Exception("Data Quality Validation Failed: order_id contains duplicates")

    price_out_of_range = ~pandas_df["price"].fillna(0).between(0, 10000)
    if price_out_of_range.any():
        raise Exception("Data Quality Validation Failed: price is outside the expected range")

    print("Data Quality Checks Passed")
