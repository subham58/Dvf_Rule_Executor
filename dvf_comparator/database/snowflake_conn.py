"""
Snowflake connector
"""

import glob
import os
from typing import Optional, List, Union
import pandas as pd
import snowflake.connector
from dotenv import load_dotenv
from snowflake.snowpark import Session as SnowparkSession
from snowflake.snowpark import DataFrame as SnowparkDataFrame
from snowflake.connector.pandas_tools import write_pandas
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from dvf_comparator.database.base_conn import BaseConnectionManager
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.database.snapshot_saver import SnapshotSaver


# Load environment variables from .env file
load_dotenv()


class SnowflakeConnectionManager(BaseConnectionManager):
    """
    Class based snowflake connector
    """

    def __init__(self, **kwargs):
        super().__init__()
        self._entered = False
        self.snowpark_session = None
        self.pyspark_session = None
        self.use_pyspark = False
        self.snapshot_saver = None

        # Connection config
        self.config = {
            "user": kwargs.get("user") or os.getenv("SNOWFLAKE_USER"),
            "password": kwargs.get("password")
            or os.getenv("SNOWFLAKE_PASSWORD"),
            "account": kwargs.get("account") or os.getenv("SNOWFLAKE_ACCOUNT"),
            "warehouse": kwargs.get("warehouse")
            or os.getenv("SNOWFLAKE_WAREHOUSE"),
            "database": kwargs.get("database")
            or os.getenv("SNOWFLAKE_DATABASE"),
            "role": kwargs.get("role") or os.getenv("SNOWFLAKE_ROLE"),
        }

        self.connection_details = {
            "sfURL": f"{self.config['account']}.snowflakecomputing.com",
            "sfDatabase": self.config["database"],
            "sfWarehouse": self.config["warehouse"],
            "sfUser": self.config["user"],
            "sfPassword": self.config["password"],
            "sfRole": self.config.get("role", "PUBLIC"),
        }

    def __enter__(self):
        self._entered = True
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        self._entered = False

    def _ensure_entered(self):
        if not self._entered:
            raise RuntimeError(
                "OracleConnectionManager must be used inside a 'with' block."
            )

    def _save_pandas(self, df: pd.DataFrame, table_name: str):
        """
        Save a Pandas DataFrame to a Snowflake table.
        """
        success, _, _, _ = write_pandas(
            self.config, df, table_name, overwrite=True
        )
        return success

    def _save_snowpark(self, df: SnowparkDataFrame, table_name: str):
        df.write.mode("overwrite").save_as_table(table_name)
        return True

    def _save_spark(self, df: DataFrame, table_name: str):
        df.write.mode("overwrite").saveAsTable(table_name)
        return True

    def try_create_cursor(self) -> bool:
        """
        Create a cursor for executing queries.
        """
        self._ensure_entered()
        try:
            self.connection = snowflake.connector.connect(**self.config)
            self.cursor = self.connection.cursor()
            logger.info("Cursor created successfully.")
            return True
        except snowflake.connector.errors.Error as e:
            logger.info("[ERROR] Failed to create cursor: %s", e)
            raise

    def try_create_snowpark(self) -> bool:
        """
        Create snowpark session
        """
        self._ensure_entered()
        snowpark_available = False
        try:
            self.snowpark_session = SnowparkSession.builder.configs(
                self.config
            ).create()
            snowpark_available = True
        except snowflake.connector.errors.Error as e:
            logger.info("[WARNING] Failed to create Snowpark session: %s", e)
            raise
        return snowpark_available

    def create_pyspark(self):
        """
        Create pyspark session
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
                SparkSession.builder.appName("DVFRuleExecutor")
                .config("spark.jars", ",".join(jar_files))
                .config("spark.executor.instances", "1")  # Single executor
                .config(
                    "spark.executor.cores", "2"
                )  # 2 cores (if 4-8 core CPU)
                .config("spark.executor.memory", "6g")  # Keep room for OS
                .config("spark.driver.memory", "4g")  # Reasonable for driver
                .getOrCreate()
            )
            self.use_pyspark = True
            logger.info("PySpark session created successfully.")
        except Exception as e:
            logger.error("Failed to create PySpark session: %s", e)
            raise

    def get_session(self):
        """
        Get session
        """
        self._ensure_entered()
        return (
            self.pyspark_session if self.use_pyspark else self.snowpark_session
        )

    def is_using_pyspark(self):
        """
        Check if pyspark is being used
        """
        self._ensure_entered()
        return self.use_pyspark

    def close(self):
        """
        Close sessions
        """
        if self.snowpark_session:
            self.snowpark_session.close()
            logger.info("Snowpark session closed.")
        if self.pyspark_session:
            self.pyspark_session.stop()
            logger.info("PySpark session stopped.")

    def fetch_pyspark_all(self, query: str) -> DataFrame:
        """
        Fetch data using the Snowflake Spark Connector.
        """
        try:
            self.get_session()
            pyspark_df = (
                self.pyspark_session.read.format("snowflake")
                .options(**self.connection_details)
                .option("query", query)
                .load()
            )
            return pyspark_df
        except Exception as e:
            logger.error("Failed to fetch data using PySpark: %s", e)
            raise

    def fetch_pandas_all(
        self, query: str, params: Optional[List] = None
    ) -> pd.DataFrame:
        """
        Fetch data directly from Snowflake using the native connector into a Pandas DataFrame.
        """
        try:
            self._ensure_entered()
            conn = snowflake.connector.connect(
                user=self.config["user"],
                password=self.config["password"],
                account=self.config["account"],
                warehouse=self.config["warehouse"],
                database=self.config["database"],
                role=self.config.get("role", "PUBLIC"),
            )

            cursor = conn.cursor()
            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)
            df = cursor.fetch_pandas_all()
            cursor.close()
            conn.close()

            logger.info("Loaded data into Pandas DataFrame successfully.")
            return df

        except Exception as e:
            logger.info(
                "[ERROR] Failed to fetch Pandas dataframe from Snowflake: %s",
                e,
            )
            raise

    def insert_or_fetch_rows(
        self, query: str, rows: Optional[List[tuple]] = None
    ) -> Optional[tuple]:
        """
        Insert rows into a Snowflake table.
        """
        try:
            self.try_create_cursor()
            if rows is None:
                self.cursor.execute(query)
                generated_row = self.cursor.fetchall()
                return generated_row
            if isinstance(rows, tuple):
                self.cursor.execute(query, rows)
                generated_row = self.cursor.fetchall()
                return generated_row
            if isinstance(rows, list) and all(
                isinstance(row, tuple) for row in rows
            ):
                self.cursor.executemany(query, rows)
                return None
            raise TypeError(
                "Invalid data format: rows must be a tuple or a list of tuples or empty"
            )
        except Exception as e:
            logger.info(
                "[ERROR] Failed to insert rows into Snowflake: %s",
                e,
            )
            raise

    def create_relation(self, query: str, relation_name: str) -> None:
        """
        Create snowflake raltion
        """
        try:
            self.try_create_cursor()
            self.cursor.execute(query.format(table_name=relation_name))
        except Exception as e:
            logger.error(
                "Failed to insert rows into Snowflake: %s",
                e,
            )
            raise

    def create_diff_snapshot(
        self,
        df: Union[pd.DataFrame, SnowparkDataFrame, DataFrame],
        relation_name: str,
        global_run_id: str,
        rule_run_id: int,
        dvf_snf_creds: dict = None,
    ):
        """Save DF snapshot (delegates to SnapshotSaver)"""
        try:
            self._ensure_entered()
            self.connection = snowflake.connector.connect(**self.config)
            self.snapshot_saver = SnapshotSaver(
                self.connection, self.connection_details
            )
            self.snapshot_saver.create_diff_snapshot(
                df,
                table_name=relation_name,
                global_run_id=global_run_id,
                rule_run_id=rule_run_id,
                dvf_snf_creds=dvf_snf_creds,
            )
        except Exception as e:
            logger.error("Failed to create diff snapshot: %s", e)
            raise
