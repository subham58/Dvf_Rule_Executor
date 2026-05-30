"""
API connector
"""

import os
import glob
from typing import List, Dict
import pandas as pd
import requests
from dotenv import load_dotenv
from pyspark.sql import SparkSession, DataFrame
from dvf_comparator.database.base_conn import BaseConnectionManager
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.exceptions.dvf_exceptions import FormatError

# Load environment variables
load_dotenv()


class APIConnectionManager(BaseConnectionManager):
    """
    Class-based API connector for pulling data and loading into PySpark
    """

    def __init__(self, **kwargs):
        super().__init__()
        self._entered = False
        self.pyspark_session: SparkSession = None
        self.api_url: str = kwargs.get("api_url")
        self.headers: Dict = kwargs.get("headers", {})
        self.path_params: Dict = kwargs.get("path_params", {})
        self.payload: Dict = kwargs.get("payload", {})
        self.method: str = kwargs.get("method", "GET").upper()
        self.is_pagination: bool = kwargs.get("pagination", False)
        self.keys: str = kwargs.get("keys", "data")
        self.pagination_config: Dict = kwargs.get("pagination_config", {})
        self.page_param: str = self.pagination_config.get("page_param", "page")
        self.size_param: str = self.pagination_config.get("size_param", "size")
        self.size: int = self.pagination_config.get("size", 10000)
        self.page = self.pagination_config.get("start", 1)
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
                "APIConnectionManager must be used inside a 'with' block."
            )

    def create_pyspark(self):
        """
        Create PySpark session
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

            self.pyspark_session = (
                SparkSession.builder.appName("Read API Data")
                .config("spark.jars", ",".join(jar_files))
                .getOrCreate()
            )
            logger.info("[INFO] PySpark session for API created successfully.")
        except Exception as e:
            logger.info("[ERROR] Failed to create PySpark session: %s", e)
            raise

    def get_session(self):
        self._ensure_entered()
        return self.pyspark_session

    def is_using_pyspark(self):
        self._ensure_entered()
        return self.pyspark_session is not None

    def close(self):
        if self.pyspark_session:
            self.pyspark_session.stop()
            logger.info("[INFO] PySpark session stopped.")

    def get_by_path(self, obj, path: str, default=None):
        """
        Dynamically get a nested value from a dict using dot notation.
        """
        try:
            for key in path.split("."):
                if isinstance(obj, dict):
                    obj = obj.get(key, default)
                else:
                    return default
            return obj
        except KeyError:
            return default

    def fetch_api_data(self) -> List[Dict]:
        """
        Make the API request and extract 'api_data' from the response
        """
        try:
            url = self.api_url

            logger.info("[INFO] Calling API: %s", url)

            all_data = []
            size = self.size if self.is_pagination else None

            while True:
                req_params = {}

                if self.is_pagination:
                    req_params[self.page_param] = self.page
                    req_params[self.size_param] = size
                    self.page += 1

                response = requests.request(
                    method=self.method,
                    url=url,
                    headers=self.headers,
                    params=req_params,
                    json=(
                        self.payload
                        if self.method in ("POST", "PUT")
                        else None
                    ),
                    timeout=30,
                )

                response.raise_for_status()
                json_data = response.json()
                raw_data = self.get_by_path(json_data, self.keys)
                if not isinstance(raw_data, list):
                    raise ValueError(
                        f"Invalid response format: expected list at {self.keys}"
                    )
                all_data.extend(raw_data)
                if not self.is_pagination:
                    break
                if len(raw_data) < size:
                    break

            return all_data

        except Exception as e:
            logger.info("[ERROR] Failed to fetch API data: %s", e)
            raise

    def apply_dtype_converters(
        self, df: pd.DataFrame, dtype_map: dict
    ) -> pd.DataFrame:
        """Apply dtype conversions in a clean, optimized way."""

        # Separate datetime vs others
        datetime_cols = {
            col for col, dtype in dtype_map.items() if "datetime" in str(dtype)
        }
        other_dtypes = {
            col: dtype
            for col, dtype in dtype_map.items()
            if col not in datetime_cols
        }

        # Convert datetime columns vectorized
        for col in datetime_cols:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors="coerce")

        # Convert other dtypes in one shot
        df = df.astype(
            {
                col: dtype
                for col, dtype in other_dtypes.items()
                if col in df.columns
            }
        )

        return df

    def fetch_pyspark_all(self) -> DataFrame:
        """
        Fetch API data and load into PySpark DataFrame
        """
        try:
            self.get_session()
            data = self.fetch_api_data()
            return self.pyspark_session.createDataFrame(data)
        except Exception as e:
            logger.info("[ERROR] Failed to load API data into PySpark: %s", e)
            raise

    def fetch_pandas_all(self) -> pd.DataFrame:
        """
        Fetch API data and load into Pandas DataFrame
        """
        try:
            data = self.fetch_api_data()
            df = pd.DataFrame(data)
            if self.convertors:
                df = self.apply_dtype_converters(df, self.convertors)
            return df
        except ValueError as e:
            raise FormatError(
                f"Format Error: Failed to convert Excel column(s) as per dtype mapping. "
                f"Details: {str(e)}\n"
                f"Check your dtype_convertors config vs actual sheet data."
            ) from e
        except Exception as e:
            logger.info("[ERROR] Failed to load API data into Pandas: %s", e)
            raise
