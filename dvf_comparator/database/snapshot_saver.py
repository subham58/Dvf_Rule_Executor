"""
This file is part of the DVF Rule Executor which will create and insert relations into the database.
"""

from datetime import datetime, timezone
from functools import singledispatchmethod
from typing import Any
import pandas as pd
from snowflake.connector.pandas_tools import write_pandas
from snowflake.snowpark import DataFrame as SnowparkDF
from snowflake.snowpark.functions import lit as snowpark_lit, current_timestamp
from snowflake.snowpark import Session as SnowparkSession
from snowflake.snowpark.types import (
    StringType,
    IntegerType,
    DoubleType,
    DateType,
    TimestampType,
    BooleanType,
    DecimalType,
)

from pyspark.sql.functions import lit as spark_lit
from pyspark.sql import DataFrame as SparkDF
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.utils.validation_utils import (
    sanitize_pandas_for_snowflake,
)
from dvf_comparator.config.queries.snapshot import GET_TABLE_COLUMNS

class SnapshotSaver:
    """Generic DF snapshot saver for Snowflake (supports Pandas, Snowpark, Spark)."""

    def __init__(self, conn, sf_options, schema="DVF_WAM"):
        self.conn = conn  # Native Snowflake connection
        self.schema = schema
        self.sf_options = sf_options

        with self.conn.cursor() as cur:
            cur.execute(f"USE SCHEMA {self.schema}")

    def _uppercase_pandas(self, df: pd.DataFrame) -> pd.DataFrame:
        return df.rename(columns=str.upper)

    def _uppercase_snowpark(self, df: SnowparkDF) -> SnowparkDF:
        for col_name in df.columns:
            if col_name != col_name.upper():
                df = df.with_column_renamed(col_name, col_name.upper())
        return df

    def _uppercase_spark(self, df: SparkDF) -> SparkDF:
        for col_name in df.columns:
            if col_name != col_name.upper():
                df = df.withColumnRenamed(col_name, col_name.upper())
        return df

    def pandas_dtype_to_snowflake(self, dtype) -> str:
        """Map Pandas dtype to Snowflake SQL type."""
        if pd.api.types.is_integer_dtype(dtype):
            return "NUMBER"
        if pd.api.types.is_float_dtype(dtype):
            return "FLOAT"
        if pd.api.types.is_bool_dtype(dtype):
            return "BOOLEAN"
        if pd.api.types.is_datetime64_any_dtype(dtype):
            return "TIMESTAMP_NTZ"
        return "STRING"

    def get_snowflake_dtype(self, snowpark_type):
        """
        Get snowflake df to snowflake sql type mapping
        """
        if isinstance(snowpark_type, StringType):
            return "STRING"
        if isinstance(snowpark_type, IntegerType):
            return "NUMBER"
        if isinstance(snowpark_type, DoubleType):
            return "FLOAT"
        if isinstance(snowpark_type, DecimalType):
            return "NUMBER"
        if isinstance(snowpark_type, DateType):
            return "DATE"
        if isinstance(snowpark_type, TimestampType):
            return "TIMESTAMP_NTZ"
        if isinstance(snowpark_type, BooleanType):
            return "BOOLEAN"
        return "STRING"

    @singledispatchmethod
    def create_diff_snapshot(
        self,
        df: Any,
        table_name="DIFF_SNAPSHOT",
        dvf_snf_creds: dict = None,
        global_run_id=None,
        rule_run_id=None,
    ):
        """Fallback for unsupported DF types"""
        raise TypeError(f"Unsupported DataFrame type: {type(df)}")

    @create_diff_snapshot.register
    def _(
        self,
        df: pd.DataFrame,
        table_name="DIFF_SNAPSHOT",
        dvf_snf_creds: dict = None,
        global_run_id=None,
        rule_run_id=None,
    ):
        """Save Pandas DF to Snowflake"""
        df["GLOBAL_RUN_ID"] = global_run_id
        df["RULE_RUN_ID"] = rule_run_id
        df["ROW_INSERT_DATE"] = datetime.now(timezone.utc)
        df = df.reset_index(drop=True)
        df = sanitize_pandas_for_snowflake(df)
        with self.conn.cursor() as cur:
            cur.execute(
                GET_TABLE_COLUMNS.format(
                    schema=self.schema, table_name=table_name.upper()
                )
            )
            existing_cols = [row[0] for row in cur.fetchall()]
        if existing_cols:
            missing_cols = set(df.columns) - set(existing_cols)
            for col in missing_cols:
                dtype = self.pandas_dtype_to_snowflake(df[col].dtype)
                with self.conn.cursor() as cur:
                    cur.execute(
                        f"ALTER TABLE {self.schema}.{table_name} ADD COLUMN IF NOT EXISTS {col} {dtype}"
                    )
            for col in set(existing_cols) - set(df.columns):
                df[col] = None
            ordered_cols = [
                *existing_cols,
                *[c for c in df.columns if c not in existing_cols],
            ]
            df = df[ordered_cols]
        write_pandas(
            self.conn,
            df,
            table_name,
            auto_create_table=True,
            overwrite=False,
            use_logical_type=True,
        )
        logger.info("[INFO] Saved Pandas DF → %s", table_name)

    @create_diff_snapshot.register
    def _(
        self,
        df: SnowparkDF,
        table_name="DIFF_SNAPSHOT",
        dvf_snf_creds: dict = None,
        global_run_id=None,
        rule_run_id=None,
    ):
        """Save Snowpark DF to Snowflake"""
        df = (
            df.with_column("GLOBAL_RUN_ID", snowpark_lit(global_run_id))
            .with_column("RULE_RUN_ID", snowpark_lit(rule_run_id))
            .with_column("ROW_INSERT_DATE", current_timestamp())
        )
        snf_session = SnowparkSession.builder.configs(dvf_snf_creds).create()

        def table_exists(session, table_name: str) -> bool:
            """
            Check if a table exists in the current session's database/schema.
            """
            return session.sql(f"SHOW TABLES LIKE '{table_name}'").first() is not None

        existing_cols = []
        try:
            if table_exists(snf_session, table_name):
                existing_table = snf_session.table(f"{self.schema}.{table_name}")
                existing_cols = [c.name.upper() for c in existing_table.schema]
        except AttributeError:
            logger.warning("Table not found, will create new one")

        if existing_cols:
            schema_dict = {
                field.name.upper(): field.datatype
                for field in df.schema.fields
            }
            missing_cols = set(df.columns) - set(existing_cols)
            for col in missing_cols:
                dtype = self.get_snowflake_dtype(schema_dict[col])
                snf_session.sql(
                    f'ALTER TABLE {self.schema}.{table_name} ADD COLUMN IF NOT EXISTS "{col.upper()}" {dtype}'
                ).collect()

            for col in set(existing_cols) - set(df.columns):
                df = df.with_column(col, snowpark_lit(None))
            ordered_cols = [
                *existing_cols,
                *[c for c in df.columns if c not in existing_cols],
            ]
            df = df.select(ordered_cols)
        df.write.mode("append").save_as_table(
            f"{self.schema}.{table_name}"
        )
        logger.info("[INFO] Saved Snowpark DF → %s", table_name)

    @create_diff_snapshot.register
    def _(
        self,
        df: SparkDF,
        table_name="DIFF_SNAPSHOT",
        dvf_snf_creds: dict = None,
        global_run_id=None,
        rule_run_id=None,
    ):
        """Save Spark DF to Snowflake"""
        self.sf_options["schema"] = self.schema
        df = df.withColumn("GLOBAL_RUN_ID", spark_lit(global_run_id))
        df = df.withColumn("RULE_RUN_ID", spark_lit(rule_run_id))
        df = df.withColumn("ROW_INSERT_DATE", spark_lit(current_timestamp()))
        df.write.format("snowflake").options(**self.sf_options).option(
            "dbtable", f"{self.schema}.{table_name}"
        ).mode("append").save()
        logger.info("[INFO] Saved Spark DF → %s", table_name)
