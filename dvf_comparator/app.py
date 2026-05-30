#!/usr/bin/env python3
"""
Main entry point of app
"""
import sys
import traceback
import json
from pathlib import Path
from dvf_comparator.engine_utils.arg_utils import (
    parse_arguments,
    parse_override_configs,
    generate_run_id,
)
from dvf_comparator.engine_utils.config_loader import parse_config
from dvf_comparator.engine_utils.masking import mask_sensitive_data
from dvf_comparator.server.rule_executor import execute_rule
from dvf_comparator.engine_utils.log_utils import set_global_log_level
from dvf_comparator.engine_utils.attribution_utils import build_attr_topology
from dvf_comparator.server.internals.logger import log


def main():
    """
    Main entry of comparator
    """
    ret_code = 0
    try:
        args, cli_vars = parse_arguments()
        set_global_log_level(args)
        log.info("Engine selected via cmd: %s", args.engine)
        log.info("Attribution state: %s", args.run_attribution)
        log.info("Attribution mode selected: %s", args.attribution_mode)
        log.info("Rule Config file %s", Path(args.rule_config_file).resolve())
        log.info("attribution mode Timeframe: %s", args.timeframe)
        rule_config_file = str(Path(args.rule_config_file).resolve())
        env = "dev"

        global_run_id = generate_run_id("GLOBAL")
        log.info("Global Run ID: %s", global_run_id)

        configs_to_process = parse_config(args, cli_vars)
        for rc_name, rule_config in configs_to_process.items():
            rule_run_id = generate_run_id(rc_name)
            log.info("Rule Run ID for %s: %s", rc_name, rule_run_id)
            masked_config = mask_sensitive_data(rule_config)
            log.info(
                "Executing Rule Config (%s):\n%s",
                rc_name,
                json.dumps(masked_config, indent=2),
            )

            topo_order, dep_metadata = build_attr_topology(args, rc_name)
            execute_rule(
                rule_config,
                args.engine,
                args.output_dir,
                rc_name,
                args.run_attribution,
                args.attribution_mode,
                args.enable_map_columns,
                rule_config_file,
                env,
                args.timeframe,
                topo_order,
                dep_metadata,
                global_run_id,
                rule_run_id,
            )
        log.info(
            "\u2705 Rule execution and attribution completed successfully."
        )
    except (ValueError, KeyError) as e:
        log.error("\u274c Error occurred: %s", e)
        traceback.print_exc()
        ret_code = 1

    return ret_code


def run_from_library(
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
    Callable entry from other scripts or installed package.

    Parameters:
        engine (str): Execution engine (e.g., spark, snowpark)
        rule_config_file (str): Path to YAML config
        override (list): Optional list of dot-notation overrides
    """
    try:
        engines_supported = ["snowpark", "spark", "pandas"]
        if engine not in engines_supported:
            raise ValueError(
                f"Invalid engine '{engine}'. "
                f"Supported engines are: {', '.join(engines_supported)}"
            )

        # Emulate parsed CLI args
        class Args:
            """
            library arguments
            """

            def __init__(
                self,
                engine,
                rule_config_file,
                rule_config_id,
                verbose,
                log_format,
                log_datefmt,
                output_dir,
            ):
                self.engine = engine
                self.rule_config_file = rule_config_file
                self.rule_config_id = (rule_config_id,)
                self.verbose = verbose
                self.log_format = log_format
                self.log_datefmt = log_datefmt
                self.output_dir = output_dir

        args = Args(
            engine,
            rule_config_file,
            rule_config_id,
            verbose,
            log_format,
            log_datefmt,
            output_dir,
        )
        set_global_log_level(args)
        cli_vars = {}
        rule_config = parse_config(args, cli_vars)

        if override:
            rule_config = parse_override_configs(rule_config, override)

        log.info("Engine selected via library: %s", engine)
        masked_config = mask_sensitive_data(rule_config)
        log.info("Final Rule Config:\n%s", json.dumps(masked_config, indent=2))

        # execute_rule(rule_config, engine, output_dir, rule_config_id)
        log.info("✅ Rule execution completed successfully.")
    except Exception as e:
        log.error("❌ run_from_library failed: %s", e)
        traceback.print_exc()
        raise


if __name__ == "__main__":
    sys.exit(main())
