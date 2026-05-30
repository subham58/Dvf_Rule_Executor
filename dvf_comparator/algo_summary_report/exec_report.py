"""
Executive Summary Report for Algorithmic Trading Strategies
"""
import platform
from datetime import datetime

_SPARK_EXECUTION_REPORT = None
_SNOWPARK_EXECUTION_REPORT = None
_PANDAS_EXECUTION_REPORT = None
def exec_report():
    """
    Generates an executive summary report for the algorithmic trading strategies execution. 
    """
    global _SPARK_EXECUTION_REPORT, _SNOWPARK_EXECUTION_REPORT, _PANDAS_EXECUTION_REPORT
    if _SPARK_EXECUTION_REPORT is None:
        _SPARK_EXECUTION_REPORT = {
            "date": datetime.now().strftime("%d %B %Y"),
            "objective": "Validate large-scale data comparison between two sources using PySpark with column-level and row-level diff generation.",
            "environment": {
                "machine": platform.node(),
                "cpu_cores": "4–8 (2 assigned to Spark executor)",
                "ram": "16 GB (6 GB to executor, 4 GB to driver)",
                "disk": "512 GB SSD",
                "spark_configs": {
                    "spark.executor.instances": "1",
                    "spark.executor.cores": "2",
                    "spark.executor.memory": "6g",
                    "spark.driver.memory": "4g",
                },
            },
            "stages": [],
            "Dataset summary": {
                "total_rows_per_source": None,
                "common_rows": None,
                "diff_rows": None,
                "only_src1": None,
                "only_src2": None,
                "excel_sheets": "4 (Summary, Diff, OnlySource1, OnlySource2)",
                "email_status": None,
            },
        }

    if _SNOWPARK_EXECUTION_REPORT is None:
        _SNOWPARK_EXECUTION_REPORT = {
            "date": datetime.now().strftime("%d %B %Y"),
            "objective": "Validate large-scale data comparison between two sources using Snowpark with column-level and row-level diff generation.",
            "environment": {
                "machine": platform.node(),
                "cpu_cores": "4–8 (2 assigned to Spark executor)",
                "ram": "16 GB (6 GB to executor, 4 GB to driver)",
                "disk": "512 GB SSD",
            },
            "stages": [],
            "dataset_summary": {
                "total_rows_source_one": None,
                "total_rows_source_two": None,
                "common_rows": None,
                "diff_rows": None,
                "only_src1": None,
                "only_src2": None,
                "excel_sheets": "4 (Summary, Diff, OnlySourceOne, OnlySourceTwo)",
                "email_status": None,
            },
        }

    if _PANDAS_EXECUTION_REPORT is None:
        _PANDAS_EXECUTION_REPORT = {
            "date": datetime.now().strftime("%d %B %Y"),
            "objective": "Validate large-scale data comparison between two sources using Pandas with column-level and row-level diff generation.",
            "environment": {
                "machine": platform.node(),
                "cpu_cores": "4–8 (2 assigned to Spark executor)",
                "ram": "16 GB (6 GB to executor, 4 GB to driver)",
                "disk": "512 GB SSD",
            },
            "stages": [],
            "dataset_summary": {
                "total_rows_source_one": None,
                "total_rows_source_two": None,
                "common_rows": None,
                "diff_rows": None,
                "only_src1": None,
                "only_src2": None,
                "excel_sheets": "4 (Summary, Diff, OnlySourceOne, OnlySourceTwo)",
                "email_status": None,
            },
        }

    return {
        "spark": _SNOWPARK_EXECUTION_REPORT,
        "snowpark": _SNOWPARK_EXECUTION_REPORT,
        "pandas": _PANDAS_EXECUTION_REPORT
    }
