"""
Logging stage information for the algorithmic trading strategies execution.
"""
from dvf_comparator.algo_summary_report.exec_report import exec_report

report = exec_report()
spark_execution_report = report["spark"]
snowpark_execution_report = report["snowpark"]
pandas_execution_report = report["pandas"]

def log_and_record_stage(stage: str, duration: float, engine: str, analytical_engine: str) -> None:
    """
    Log and record the execution stage with its duration.
    """

    if engine == "spark":
        spark_execution_report["stages"].append(
            {
                "stage": stage,
                "time_taken": f"{duration} s",
                "analytical_engine": analytical_engine
            }
        )
    elif engine == "snowpark":
        snowpark_execution_report["stages"].append(
            {
                "stage": stage,
                "time_taken": f"{duration} s",
                "analytical_engine": analytical_engine
            }
        )
    elif engine == "pandas":
        pandas_execution_report["stages"].append(
            {
                "stage": stage,
                "time_taken": f"{duration} s",
                "analytical_engine": analytical_engine,
            }
        )
