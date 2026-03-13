from pathlib import Path

import pandas as pd


SALES_COLUMNS = [
    "order_id",
    "customer_id",
    "product",
    "category",
    "quantity",
    "price",
    "order_date",
]


def _normalize_column_names(dataframe):
    normalized = dataframe.copy()
    normalized.columns = [str(column).strip().lower().replace(" ", "_") for column in normalized.columns]
    return normalized


def load_tabular_dataset(dataset_path):
    dataset_path = Path(dataset_path)
    suffix = dataset_path.suffix.lower()

    if suffix == ".csv":
        return pd.read_csv(dataset_path)

    if suffix == ".json":
        try:
            return pd.read_json(dataset_path)
        except ValueError:
            return pd.read_json(dataset_path, lines=True)

    raise ValueError("Unsupported dataset format. Please upload a CSV or JSON file.")


def _pick_column(columns, preferred_names, excluded=None):
    excluded = set(excluded or [])
    for column in columns:
        if column in excluded:
            continue
        if column in preferred_names:
            return column

    for column in columns:
        if column in excluded:
            continue
        for name in preferred_names:
            if name in column:
                return column

    return None


def normalize_uploaded_dataframe(dataframe, dataset_path=None):
    normalized = _normalize_column_names(dataframe)

    if all(column in normalized.columns for column in SALES_COLUMNS):
        return normalized

    stock_columns = {"date", "open", "high", "low", "close", "volume"}
    if stock_columns.issubset(set(normalized.columns)):
        dataset_name = Path(dataset_path).stem if dataset_path else "Uploaded Asset"
        reshaped = pd.DataFrame(
            {
                "order_id": normalized["date"].astype(str),
                "customer_id": dataset_name,
                "product": dataset_name,
                "category": "Electronics",
                "quantity": 1,
                "price": normalized["close"],
                "order_date": normalized["date"],
            }
        )
        return reshaped

    dataset_name = Path(dataset_path).stem if dataset_path else "Uploaded Asset"
    columns = list(normalized.columns)
    numeric_columns = list(normalized.select_dtypes(include=["number"]).columns)

    order_id_column = _pick_column(columns, {"order_id", "id", "record_id", "transaction_id", "date"})
    order_date_column = _pick_column(columns, {"order_date", "date", "timestamp", "datetime"})
    price_column = _pick_column(
        numeric_columns,
        {"price", "close", "amount", "value", "cost", "sales", "revenue"},
    )
    quantity_column = _pick_column(
        numeric_columns,
        {"quantity", "qty", "volume", "count", "units"},
        excluded={price_column} if price_column else set(),
    )
    category_column = _pick_column(columns, {"category", "type", "class", "group", "sector"})
    product_column = _pick_column(columns, {"product", "item", "name", "title", "symbol", "company"})
    customer_column = _pick_column(columns, {"customer_id", "customer", "client", "user", "account"})

    row_ids = pd.Series(range(1, len(normalized) + 1), index=normalized.index)

    reshaped = pd.DataFrame(
        {
            "order_id": normalized[order_id_column].astype(str) if order_id_column else row_ids.astype(str),
            "customer_id": normalized[customer_column].astype(str) if customer_column else dataset_name,
            "product": normalized[product_column].astype(str) if product_column else dataset_name,
            "category": normalized[category_column].astype(str) if category_column else "Uploaded Data",
            "quantity": normalized[quantity_column].fillna(1) if quantity_column else 1,
            "price": normalized[price_column].fillna(0) if price_column else 0,
            "order_date": normalized[order_date_column].astype(str) if order_date_column else pd.Timestamp.today().date().isoformat(),
        }
    )

    return reshaped
