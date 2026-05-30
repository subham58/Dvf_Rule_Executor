#!/usr/bin/env python3
from dataclasses import dataclass

@dataclass(frozen=True)
class RuleKeys:
    """
    Rule Keys
    """
    ALGORITHM: str = "algorithm"
    GLOBAL_THRESHOLD: str = "global_threshold"
    COLUMN_THRESHOLDS: str = "column_thresholds"

    class Miscellaneous:
        """
        Miscellaneous
        """
        SPARK: str = "spark"
        SNOWPARK: str = "snowpark"
        PANDAS: str = "pandas"
        XLSXWRITER: str = "xlsxwriter"
        SUMMARY: str = "summary"
        DUCKDB: str = "duckdb"
        API: str = "API"
        EXCEL: str = "EXCEL"
        ALGORITHM: str = "algorithm"
        PYTHON: str = "python"
        DATASET_SUMMARY: str = "dataset_summary"
        TOTAL_ROWS_SOURCE_ONE: str = "total_rows_source_one"
        TOTAL_ROWS_SOURCE_TWO: str = "total_rows_source_two"
        COMMON_ROWS: str = "common_rows"
        DIFF_ROWS: str = "diff_rows"
        ONLY_SRC1: str = "only_src1"
        ONLY_SRC2: str = "only_src2"
        EMAIL_STATUS: str = "email_status"
        COLUMNS: str = "columns"
        SNOWFLAKE: str = "SNOWFLAKE"
        RULE_EXECUTION: str = "rule_execution"
        ATTRIBUTION: str = "attribution"
        VAULT_ADDRESS: str = "VAULT_ADDR"
        VAULT_NAMESPACE: str = "VAULT_NAMESPACE"
        VAULT_ROLE_ID: str = "ROLE_ID"
        VAULT_SECRET_ID: str = "SECRET_ID"
        AUTH: str = "auth"
        APPROLE: str = "approle"
        LOGIN: str = "login"
        X_VAULT_NAMESPACE: str = "X-Vault-Namespace"
        X_VAULT_TOKEN: str = "X-Vault-Token"
        COLUMN_MAPPINGS: str = "col_mappings"
        SECURITY_REPORTS: str = "sec_reports"
        SECURITY_TYPE: str = "sec_type"

    class SourceOne:
        """
        SourceOne
        """
        DATA: str = "source_one"
        CHECK_COLUMNS: str = "compare_cols"
        KEY_COLUMNS: str = "primary_key"
        ADDITIONAL_COLUMNS: str = "additional_cols"
        SQL: str = "sql"
        CONNECTION: str = "connection"
        DB_TYPE: str = "type"
        VALUES: str = "values"

    class SourceTwo:
        """
        SourceTwo
        """
        DATA: str = "source_two"
        CHECK_COLUMNS: str = "compare_cols"
        KEY_COLUMNS: str = "primary_key"
        ADDITIONAL_COLUMNS: str = "additional_cols"
        SQL: str = "sql"
        CONNECTION: str = "connection"
        DB_TYPE: str = "type"
        VALUES: str = "values"

    class Notification:
        """
        Notification
        """
        DETAILS: str = "notification_details"
        RECIPIENTS: str = "recipients"

    class Email:
        """
        Email
        """
        CONFIG: str = "email_configuration"
        SMTP_SERVER: str = "smtp_server"
        SMTP_PORT: str = "smtp_port"
        FROM_ADDRESS: str = "from"
