#!/usr/bin/env python3
"""
Rule Executor
"""
import importlib
import os
from typing import Dict, Any, List
from dvf_comparator.server.internals.logger import log


def str_to_class(class_name_str):
    """
    Converts str to class
    """
    components = class_name_str.split(".")
    module_name = ".".join(components[0:-1])
    class_name = components[-1]
    return getattr(importlib.import_module(module_name), class_name)


def assert_engine_prequisites(engine: str):
    """
    Assert engine prequisites
    """
    if engine == "spark":
        java_home = os.environ.get("JAVA_HOME")
        if java_home is None:
            error_msg = "JAVA_HOME is not set. engine=spark cannot work."
            log.error(error_msg)
            raise EnvironmentError(error_msg)
        log.info("spark prerequisites are satisfied.")


def execute_rule(
    rule_config: Dict[str, Any],
    engine: str,
    output_dir: str,
    rule_config_name: str,
    attribution: bool,
    attribution_mode: str,
    enable_map_columns: bool,
    rule_config_file: str,
    env: str,
    timeframe: str,
    topological_order: List,
    dep_metadata: Dict,
    global_run_id: str,
    rule_run_id: str,
):
    """
    Execute rule
    """
    assert_engine_prequisites(engine)
    rule_name = rule_config["algorithm"]
    module_name = f"dvf_comparator.server.rules.{rule_name}.rule_execution"
    try:
        module = str_to_class(module_name)
    except Exception as e:
        error_msg = f"Failed to import rule_name {rule_name}: {e}"
        log.error(error_msg)
        raise ImportError(error_msg) from e
    return module(
        rule_config,
        engine,
        output_dir,
        rule_config_name,
        attribution,
        attribution_mode,
        enable_map_columns,
        rule_config_file,
        env,
        timeframe,
        topological_order,
        dep_metadata,
        global_run_id,
        rule_run_id,
    )
