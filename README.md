# Databricks Lakehouse Pipeline

## What it does

The pipeline accepts a CSV or JSON upload, normalizes it into a standard analytics-friendly shape, runs Bronze and Silver processing locally, seeds the curated Silver output into Databricks, and then builds dbt models and tests.

Pipeline stages:

1. Bronze
   Loads the uploaded dataset and normalizes it into a standard schema.
2. Silver
   Cleans the normalized data, removes duplicates, fills missing numeric values, and computes `total_amount`.
3. Data Quality
   Validates key fields such as `order_id` and `price`.
4. dbt seed
   Uploads the Silver output into Databricks as a seed table.
5. dbt run
   Builds `stg_sales` and `sales_summary` in Databricks.
6. dbt test
   Validates the dbt models.

## Supported uploads

The app accepts:

- CSV files
- JSON files

The pipeline can handle:

- sales-style datasets that already contain fields like `order_id`, `price`, and `order_date`
- stock-style datasets such as OHLCV files
- generic tabular datasets, using heuristics to infer the required fields

## Setup

1. Install dependencies:

```bash
pip install -r requirements.txt
```

2. Create a `.env` file in the project root 

3. Fill in your Databricks settings:

```env
DATABRICKS_HOST=https://your-databricks-workspace.cloud.databricks.com
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/your-warehouse-id
DATABRICKS_TOKEN=your-databricks-token
DATABRICKS_CATALOG=workspace
DATABRICKS_SCHEMA=default
```

## Run options

### Terminal

Run the pipeline directly and provide a dataset path when prompted:

```bash
python run_pipeline.py
```

Example:

```text
Enter the path to the CSV dataset you want to process: C:\path\to\your_dataset.csv
```

### Gradio app

Launch the web app:

```bash
python gradio_app.py
```

Then:

1. Upload a CSV or JSON file
2. Preview the normalized dataset
3. Review the detected schema metrics
4. Download the normalized dataset if needed
5. Run the pipeline and watch live stage progress for:
   `Bronze`, `Silver`, `dbt seed`, `dbt run`, `dbt test`

## Outputs

Local runtime artifacts are generated under:

- `tables_runtime/`
- `uploads/`
- `dbt_project/seeds/silver_sales.csv`

dbt builds these Databricks objects:

- `stg_sales`
- `sales_summary`

## Verification

Full pipeline run:

```bash
python run_pipeline.py
```

dbt-only checks:

```bash
cd dbt_project
dbt debug
dbt seed --full-refresh
dbt run
dbt test
```

A successful end-to-end run finishes with:

```text
Pipeline completed successfully
```
