"""
a design pattern that returns the appropriate class based on input (db_type).
"""
from dvf_comparator.database.snowflake_conn import SnowflakeConnectionManager
from dvf_comparator.database.oracle_conn import OracleConnectionManager
from dvf_comparator.database.api_conn import APIConnectionManager
from dvf_comparator.database.singleStore_conn import SingleStoreConnectionManager
from dvf_comparator.database.excel_conn import ExcelConnectionManager

def get_connection_manager_class(db_type: str):
    """
    Get the approriate connection class
    """
    db_type = db_type.upper()
    mapping = {
        "SNOWFLAKE": SnowflakeConnectionManager,
        "ORACLE": OracleConnectionManager,
        "API": APIConnectionManager,
        "SINGLESTORE": SingleStoreConnectionManager,
        "EXCEL": ExcelConnectionManager,
    }
    if db_type not in mapping:
        raise ValueError(f"Unsupported db_type: {db_type}")
    return mapping[db_type]
