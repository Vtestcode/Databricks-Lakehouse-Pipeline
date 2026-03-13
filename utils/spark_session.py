
import os
import shutil
import sys
from ctypes import create_unicode_buffer, windll
from pathlib import Path

from delta import configure_spark_with_delta_pip
import pyspark
from pyspark.sql import SparkSession


def ensure_windows_hadoop():
    if os.name != "nt":
        return

    hadoop_home = os.environ.get("HADOOP_HOME") or os.environ.get("hadoop.home.dir")
    default_hadoop_home = Path("C:/hadoop")

    if not hadoop_home and (default_hadoop_home / "bin" / "winutils.exe").exists():
        hadoop_home = str(default_hadoop_home)
        os.environ["HADOOP_HOME"] = hadoop_home
        os.environ["hadoop.home.dir"] = hadoop_home
        os.environ["PATH"] = f"{default_hadoop_home / 'bin'};{os.environ.get('PATH', '')}"

    if not hadoop_home:
        raise RuntimeError(
            "PySpark on Windows requires HADOOP_HOME to point to a Hadoop directory that contains "
            "bin\\winutils.exe."
        )

    winutils_path = Path(hadoop_home) / "bin" / "winutils.exe"
    if not winutils_path.exists():
        raise RuntimeError(
            f"HADOOP_HOME is set to '{hadoop_home}', but '{winutils_path}' was not found."
        )


def get_windows_safe_path(path):
    path = Path(path).resolve()
    if os.name != "nt":
        return str(path)

    buffer = create_unicode_buffer(260)
    result = windll.kernel32.GetShortPathNameW(str(path), buffer, len(buffer))
    if result:
        return buffer.value

    return str(path)


def create_spark_session(app_name="LakehousePipeline"):
    project_root = Path(__file__).resolve().parents[1]
    local_python = project_root / "venv" / "Scripts" / "python.exe"
    ivy_home = project_root / ".ivy2"
    ivy_cache = ivy_home / "cache"
    ivy_jars = ivy_home / "jars"
    spark_home = Path(pyspark.__file__).resolve().parent

    ivy_cache.mkdir(parents=True, exist_ok=True)
    ivy_jars.mkdir(parents=True, exist_ok=True)

    python_executable = get_windows_safe_path(
        local_python if os.name == "nt" and local_python.exists() else Path(sys.executable).resolve()
    )

    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_executable
    os.environ.setdefault("SPARK_HOME", get_windows_safe_path(spark_home))
    os.environ.setdefault("IVY_HOME", get_windows_safe_path(ivy_home))

    ensure_windows_hadoop()

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.jars.ivy", get_windows_safe_path(ivy_home))
    )

    if os.name == "nt":
        local_data_root = Path(os.environ.get("LAKEHOUSE_LOCAL_DATA_DIR", str(project_root / "tables_runtime")))
        local_data_root.mkdir(parents=True, exist_ok=True)
        builder = (
            builder
            .config("spark.delta.logStore.class", "io.delta.storage.LocalLogStore")
            .config("spark.databricks.delta.logStore.class", "io.delta.storage.LocalLogStore")
            .config("spark.sql.warehouse.dir", get_windows_safe_path(local_data_root / "spark-warehouse"))
        )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    return spark


def get_local_table_format():
    if os.name == "nt":
        return "parquet"
    return "delta"


def clear_output_path(path):
    target = Path(path)
    if not target.exists():
        return

    def onerror(func, target_path, exc_info):
        os.chmod(target_path, 0o777)
        func(target_path)

    shutil.rmtree(target, onerror=onerror)
