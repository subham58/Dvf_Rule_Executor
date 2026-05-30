# dvf_comparator/runner.py

from dvf_comparator.app import run_from_library


def run_comparator(
    engine: str,
    rule_config_file: str,
    rule_config_id: str,
    output_dir: str,
    override: list = None,
    verbose: str = None,
    log_format: str = None,
    log_datefmt: str = None,
):
    """
    Public function to run the DVF comparator.

    Parameters:
        engine (str): The execution engine ('spark', 'snowpark', etc.)
        rule_config_file (str): Path to the YAML configuration file
        override (list, optional): A list of override strings in dot notation
    """
    return run_from_library(
        engine,
        rule_config_file,
        rule_config_id,
        output_dir,
        override,
        verbose,
        log_format,
        log_datefmt,
    )
