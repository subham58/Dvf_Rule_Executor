"""
Oracle connector
"""
from typing import Generator
import glob
import os
from venv import logger
from dotenv import load_dotenv
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from dvf_comparator.database.base_conn import BaseConnectionManager

# Load environment variables from .env file
load_dotenv()


class OracleConnectionManager(BaseConnectionManager):
    """
    Class based Oracle connector
    """

    def __init__(self, **kwargs):
        super().__init__()
        self._entered = False
        self.pyspark_session = None
        self.use_pyspark = False
        self.jdbc_url = kwargs.get("jdbc_url")

        # Connection config
        self.config = {
            "user": kwargs.get("user") or os.getenv("ORACLE_USER"),
            "password": kwargs.get("password") or os.getenv("ORACLE_PASSWORD"),
            "driver": kwargs.get("driver") or os.getenv("ORACLE_DRIVER"),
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

    def create_pyspark(self):
        """
        Create Pyspark session for using oracle JDBC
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
                SparkSession.builder.appName("Read Oracle RDS")
                .config("spark.jars", ",".join(jar_files))
                .getOrCreate()
            )
            self.use_pyspark = True
            logger.info(
                "[INFO] Fallback PySpark session created successfully."
            )
        except Exception as e:
            logger.info("[ERROR] Failed to create PySpark session: %s", e)
            raise

    def get_session(self):
        """
        Get Pyspark session
        """
        self._ensure_entered()
        return (
            self.pyspark_session if self.use_pyspark else None
        )

    def is_using_pyspark(self):
        """
        Check if we have pyspark session enabled
        """
        self._ensure_entered()
        return self.use_pyspark

    def close(self):
        """
        Close the current pyspark session
        """
        if self.pyspark_session:
            self.pyspark_session.stop()
            logger.info("[INFO] PySpark session stopped.")

    def fetch_pyspark_all(self, query: str) -> DataFrame:
        """
        Fetch data using the Snowflake Spark Connector.
        """
        try:
            self.get_session()
            pyspark_df = self.pyspark_session.read.jdbc(
                url=self.jdbc_url,
                table=f"({query}) subquery",
                properties=self.config,
                numPartitions=4
            )
            return pyspark_df
        except Exception as e:
            logger.info("[ERROR] %s", e)
            raise

    def fetch_pyspark_batches(
        self, query: str, batch_size=100000
    ) -> Generator[DataFrame, None, None]:
        """
        Fetch data using the PostgreSQL JDBC driver.
        """
        try:
            self.get_session()
            offset = 0
            while True:
                batch_query = f"""
                SELECT * FROM (
                    SELECT a.*, ROWNUM rnum FROM (
                        {query}
                    ) a WHERE ROWNUM <= {offset + batch_size}
                ) WHERE rnum > {offset}
                """

                pyspark_df = self.pyspark_session.read.jdbc(
                    url=self.jdbc_url,
                    table=f"({batch_query}) subquery",
                    properties=self.config,
                    numPartitions=4,
                )
                if pyspark_df.rdd.isEmpty():
                    logger.info("Table is empty")
                    break
                yield pyspark_df
                offset += batch_size
        except Exception as e:
            logger.info("[ERROR] %s", e)
            raise

    def insert_rows(self, query: str, rows: list) -> None:
        """
        Insert rows into oracle
        """
        self._ensure_entered()
        raise NotImplementedError(
            "Insert logic for Oracle with PySpark is not implemented."
        )
