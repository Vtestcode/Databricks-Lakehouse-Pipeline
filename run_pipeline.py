import importlib
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv
from utils.spark_session import get_windows_safe_path


ROOT = Path(__file__).resolve().parent
DBT_PROFILES_PATH = ROOT / "dbt_project" / "profiles.yml"
DBT_SEEDS_DIR = ROOT / "dbt_project" / "seeds"
ENV_FILE_PATH = ROOT / ".env"
REQUIRED_DATABRICKS_ENV_VARS = (
    "DATABRICKS_HOST",
    "DATABRICKS_HTTP_PATH",
    "DATABRICKS_TOKEN",
    "DATABRICKS_CATALOG",
    "DATABRICKS_SCHEMA",
)


def ensure_python_modules():
    required_modules = {
        "pyspark": "PySpark is required for the bronze and silver layers.",
        "delta": "delta-spark is required for Delta Lake table reads and writes.",
        "great_expectations": "Great Expectations is required for the silver quality checks.",
    }

    missing = []
    for module_name, message in required_modules.items():
        try:
            importlib.import_module(module_name)
        except ModuleNotFoundError:
            missing.append(f"- {module_name}: {message}")

    if missing:
        print("Missing required Python packages:")
        print("\n".join(missing))
        print("\nInstall them with: pip install -r requirements.txt")
        sys.exit(1)


def ensure_dbt_available():
    dbt_executable = shutil.which("dbt")
    if dbt_executable:
        return dbt_executable

    local_dbt = Path(sys.executable).resolve().parent / "dbt.exe"
    if local_dbt.exists():
        return str(local_dbt)

    print("The `dbt` command was not found on PATH.")
    print("Install project dependencies with: pip install -r requirements.txt")
    sys.exit(1)


def ensure_databricks_profile_configured():
    missing_vars = [name for name in REQUIRED_DATABRICKS_ENV_VARS if not os.environ.get(name)]
    if missing_vars:
        print("Databricks environment variables are missing.")
        print("\n".join(f"- {name}" for name in missing_vars))
        print("\nAdd them to your .env file or shell environment before running the pipeline.")
        sys.exit(1)


def prepare_dbt_seed(env):
    silver_path = Path(env["SILVER_TABLE_PATH"])
    silver_csv = silver_path / "data.csv"
    seed_path = DBT_SEEDS_DIR / "silver_sales.csv"

    if not silver_csv.exists():
        print(f"Expected silver output at '{silver_csv}', but it was not found.")
        sys.exit(1)

    DBT_SEEDS_DIR.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(silver_csv, seed_path)


def get_dataset_path():
    dataset_from_env = os.environ.get("INPUT_DATASET_PATH")
    if dataset_from_env:
        dataset_path = Path(dataset_from_env).expanduser()
        if not dataset_path.is_absolute():
            dataset_path = ROOT / dataset_path

        if not dataset_path.exists():
            print(f"Dataset not found: {dataset_path}")
            sys.exit(1)

        if dataset_path.suffix.lower() not in {".csv", ".json"}:
            print("The pipeline currently expects a CSV or JSON dataset.")
            sys.exit(1)

        return dataset_path.resolve()

    dataset_input = input("Enter the path to the CSV dataset you want to process: ").strip().strip('"')
    if not dataset_input:
        print("A dataset path is required.")
        sys.exit(1)

    dataset_path = Path(dataset_input).expanduser()
    if not dataset_path.is_absolute():
        dataset_path = ROOT / dataset_path

    if not dataset_path.exists():
        print(f"Dataset not found: {dataset_path}")
        sys.exit(1)

    if dataset_path.suffix.lower() not in {".csv", ".json"}:
        print("The pipeline currently expects a CSV or JSON dataset.")
        sys.exit(1)

    return dataset_path.resolve()


def run_step(label, command, workdir, env):
    print(label)
    result = subprocess.run(command, cwd=workdir, env=env, check=False)
    if result.returncode != 0:
        print(f"{label} failed with exit code {result.returncode}.")
        sys.exit(result.returncode)


def get_runtime_env():
    env = os.environ.copy()
    local_python = ROOT / "venv" / "Scripts" / "python.exe"
    local_scripts = ROOT / "venv" / "Scripts"

    if os.name == "nt" and local_python.exists():
        local_data_root = ROOT / "tables_runtime"
        run_root = local_data_root / datetime.now().strftime("%Y%m%d_%H%M%S")
        run_root.mkdir(parents=True, exist_ok=True)
        env["PYSPARK_PYTHON"] = get_windows_safe_path(local_python)
        env["PYSPARK_DRIVER_PYTHON"] = get_windows_safe_path(local_python)
        env["PATH"] = f"{local_scripts};{env.get('PATH', '')}"
        env["LAKEHOUSE_LOCAL_DATA_DIR"] = get_windows_safe_path(local_data_root)
        env["BRONZE_TABLE_PATH"] = get_windows_safe_path(run_root / "bronze_sales")
        env["SILVER_TABLE_PATH"] = get_windows_safe_path(run_root / "silver_sales")

    return env


def resolve_python_executable():
    if os.name == "nt":
        local_python = ROOT / "venv" / "Scripts" / "python.exe"
        if local_python.exists():
            return str(local_python)
    return sys.executable


def main():
    load_dotenv(ENV_FILE_PATH)
    sys.executable = resolve_python_executable()

    ensure_python_modules()
    dbt_executable = ensure_dbt_available()
    runtime_env = get_runtime_env()
    dataset_path = get_dataset_path()
    runtime_env["INPUT_DATASET_PATH"] = get_windows_safe_path(dataset_path) if os.name == "nt" else str(dataset_path)

    run_step("Running Bronze Layer", [sys.executable, "-m", "notebooks.bronze_ingestion"], ROOT, runtime_env)
    run_step("Running Silver Layer", [sys.executable, "-m", "notebooks.silver_transform"], ROOT, runtime_env)

    ensure_databricks_profile_configured()
    prepare_dbt_seed(runtime_env)
    run_step("Running dbt seeds", [dbt_executable, "seed", "--full-refresh"], ROOT / "dbt_project", runtime_env)
    run_step("Running dbt models", [dbt_executable, "run"], ROOT / "dbt_project", runtime_env)
    run_step("Running dbt tests", [dbt_executable, "test"], ROOT / "dbt_project", runtime_env)

    print("Pipeline completed successfully")


if __name__ == "__main__":
    main()
