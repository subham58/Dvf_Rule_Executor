"""
Excel connector
"""
import builtins
import glob
import os
from typing import Optional, Any
import pandas as pd
from pyspark.sql import SparkSession, DataFrame
from dvf_comparator.database.base_conn import BaseConnectionManager
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.exceptions.dvf_exceptions import FormatError


class ExcelConnectionManager(BaseConnectionManager):
    """
    Class-based Excel connector to read Excel files into Pandas or Spark.
    """

    def __init__(self, **kwargs: Any):
        super().__init__()
        self._entered = False
        raw_path = kwargs.get("file_path", None)
        if raw_path is None:
            raise ValueError("file_path must be provided for EXCEL connection")
        self.filepath = os.path.abspath(os.path.join(os.getcwd(), raw_path))
        self.spark_session: Optional[SparkSession] = None
        self.use_spark = False
        self.convertors = kwargs.get("dtype_convertors", {})

    def __enter__(self):
        self._entered = True
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        self._entered = False

    def _ensure_entered(self):
        if not self._entered:
            raise RuntimeError(
                "ExcelConnectionManager must be used inside a 'with' block."
            )

    def create_pyspark(self):
        """
        Create Spark session for reading Excel files.
        Requires spark-excel JAR to be available in spark.jars config.
        """
        try:
            self._ensure_entered()
            jar_path = os.path.abspath(
                os.path.join(
                    os.path.dirname(__file__),
                    "../../../dvf_rule_executor/dvf_comparator/spark-jars",
                )
            )

            jar_files = glob.glob(os.path.join(jar_path, "*.jar"))
            self.spark_session = (
                SparkSession.builder.appName("ExcelReader")
                .config("spark.jars", ",".join(jar_files))
                .config("spark.executor.instances", "1")  # Single executor
                .config(
                    "spark.executor.cores", "2"
                )  # 2 cores (if 4-8 core CPU)
                .config("spark.executor.memory", "6g")  # Keep room for OS
                .config("spark.driver.memory", "4g")  # Reasonable for driver
                .getOrCreate()
            )
            self.use_spark = True
            logger.info("[INFO] Spark session for Excel created successfully.")
        except Exception as e:
            logger.info(
                "[ERROR] Failed to create Spark session for Excel: %s", e
            )
            raise

    def get_session(self):
        """
        Get active session.
        """
        self._ensure_entered()
        return self.spark_session if self.use_spark else None

    def close(self):
        """
        Close Spark session if active.
        """
        if self.spark_session:
            self.spark_session.stop()
            logger.info("[INFO] Spark session for Excel stopped.")

    def fetch_pandas_all(self, sheet_name: str = 0) -> pd.DataFrame:
        """
        Read Excel file into Pandas DataFrame.
        """
        try:

            self._ensure_entered()
            self.convertors = {
                k: (
                    getattr(builtins, v)
                    if isinstance(v, str) and hasattr(builtins, v)
                    else v
                )
                for k, v in self.convertors.items()
            }
            df = pd.read_excel(
                self.filepath,
                sheet_name=sheet_name,
                dtype=self.convertors,
                engine="calamine",
            )
            logger.info(
                "[INFO] Loaded Excel data into Pandas DataFrame successfully."
            )
            return df
        except ValueError as e:
            raise FormatError(
                f"Format Error: Failed to convert Excel column(s) as per dtype mapping. "
                f"Details: {str(e)}\n"
                f"Check your dtype_convertors config vs actual sheet data."
            ) from e
        except Exception as e:
            logger.info("[ERROR] Failed to read Excel into Pandas: %s", e)
            raise

    def fetch_pyspark_all(
        self, sheet_name: str = 0, header: bool = True
    ) -> DataFrame:
        """
        Read Excel file into Spark DataFrame.
        """
        try:
            self.get_session()
            df = (
                self.spark_session.read.format("com.crealytics.spark.excel")
                .option("header", str(header).lower())
                .option("inferSchema", "true")
                .option("dataAddress", f"'{sheet_name}'!A1")
                .load(self.filepath)
            )
            logger.info(
                "[INFO] Loaded Excel data into Spark DataFrame successfully."
            )
            return df
        except Exception as e:
            logger.info("[ERROR] Failed to read Excel into Spark: %s", e)
            raise
