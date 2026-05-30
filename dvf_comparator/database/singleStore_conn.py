"""
SingleStore connector
"""

import glob
import os
from dotenv import load_dotenv
from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from dvf_comparator.database.base_conn import BaseConnectionManager

load_dotenv()


class SingleStoreConnectionManager(BaseConnectionManager):
    """
    Class based SingleStore connector using PySpark
    """

    def __init__(self, **kwargs):
        super().__init__()
        self._entered = False
        self.pyspark_session = None

        self.config = {
            "user": kwargs.get("user") or os.getenv("SINGLESTORE_USER"),
            "password": kwargs.get("password")
            or os.getenv("SINGLESTORE_PASSWORD"),
            "host": kwargs.get("host") or os.getenv("SINGLESTORE_HOST"),
            "port": kwargs.get("port")
            or os.getenv("SINGLESTORE_PORT", "3306"),
            "database": kwargs.get("database")
            or os.getenv("SINGLESTORE_DATABASE"),
            "ssl_cert_path": kwargs.get("ssl_cert_path")
            or os.getenv(
                "SINGLESTORE_SSL_CERT_PATH",
                "dvf_comparator/ssl_cert/singlestore_bundle.pem",
            ),
        }

        self.jdbc_url = (
            f"jdbc:singlestore://{self.config['host']}:{self.config['port']}/"
            f"{self.config['database']}?user={self.config['user']}"
        )

        self.connection_properties = {
            "driver": "com.singlestore.jdbc.Driver",
            "password": self.config["password"],
            "ssl": "true",
            "sslMode": "VERIFY_CA",
            "sslCa": self.config["ssl_cert_path"],
        }

    def __enter__(self):
        self._entered = True
        self.create_pyspark()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        self._entered = False

    def _ensure_entered(self):
        if not self._entered:
            raise RuntimeError(
                "SingleStoreConnectionManager must be used inside a 'with' block."
            )

    def create_pyspark(self):
        """
        Create PySpark session with SingleStore JDBC driver
        """
        self._ensure_entered()
        try:
            jar_path = os.path.abspath(
                os.path.join(
                    os.path.dirname(__file__),
                    "../../../dvf_rule_executor/dvf_comparator/spark-jars",
                )
            )
            jar_files = glob.glob(os.path.join(jar_path, "*.jar"))

            self.pyspark_session = (
                SparkSession.builder.appName("SingleStoreConnector")
                .config("spark.jars", ",".join(jar_files))
                .getOrCreate()
            )
        except Exception as e:
            raise RuntimeError(f"Failed to create PySpark session: {e}") from e

    def get_session(self):
        self._ensure_entered()
        return self.pyspark_session

    def fetch_pyspark_all(self, query: str) -> DataFrame:
        """
        Fetch data using the Spark JDBC connector
        """
        self._ensure_entered()
        try:
            df = (
                self.pyspark_session.read.format("jdbc")
                .option("url", self.jdbc_url)
                .option("dbtable", f"({query}) AS subquery")
                .options(**self.connection_properties)
                .load()
            )
            return df
        except Exception as e:
            raise RuntimeError(f"Failed to fetch data from SingleStore: {e}") from e

    def close(self):
        if self.pyspark_session:
            self.pyspark_session.stop()
