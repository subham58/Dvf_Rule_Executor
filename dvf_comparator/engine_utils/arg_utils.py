"""
Args utils from app
"""

import uuid
import re
import argparse
import json
from datetime import datetime
from typing import Tuple, Dict
from dvf_comparator.engine_utils.config_loader import apply_override


def str2bool_or_mode(value):
    """
    Use flag --attribution to accept "strict mode", "flexible mode", or "False"
    """
    value_lower = value.lower()
    if value_lower in ("true", "t", "yes", "1"):
        return True
    if value_lower in ("false", "f", "no", "0"):
        return False
    raise argparse.ArgumentTypeError(
        "Expected True/true or False/false for --run-attribution"
    )


def parse_arguments() -> Tuple[argparse.Namespace, Dict[str, any]]:
    """
    Arguments parser
    """
    parser = argparse.ArgumentParser(
        description="Run DVF rule engine (Strict mode)"
    )
    parser = argparse.ArgumentParser(
        description="Run DVF rule engine (strict mode)",
        allow_abbrev=False,
    )

    parser.add_argument(
        "--engine",
        type=str,
        required=True,
        choices=["snowpark", "spark", "pandas"],
        help="Execution engine",
    )
    parser.add_argument(
        "--rule-config-file",
        required=True,
        type=str,
        help="Path to YAML config file",
    )
    parser.add_argument(
        "--rule-config-name",
        type=str,
        help="The specific top-level config key to run (e.g., RuleConfig2)",
    )
    parser.add_argument(
        "--output-dir",
        required=True,
        type=str,
        help="Path to output directory",
    )
    parser.add_argument(
        "--run-attribution",
        type=str2bool_or_mode,
        required=True,
        help="Enable or disable attribution logic (default: True). Use --attribution False to disable.",
    )
    parser.add_argument(
        "--timeframe",
        type=str,
        help="Time window for strict mode attribution (e.g., 2h, 30m, 1d)",
    )
    parser.add_argument(
        "--attribution-mode",
        choices=["strict", "flexible"],
        help="Attribution mode (required if attribution is True or true)",
    )
    parser.add_argument(
        "--override",
        nargs="*",
        help="Override config values. Usage: --override key=value key2.subkey=value2",
    )
    parser.add_argument(
        "--verbose",
        type=str,
        default="info",
        choices=["debug", "info", "warning", "error"],
        help="Enable logging at the specified level",
    )
    parser.add_argument(
        "--log-format",
        type=str,
        default="ts:%(asctime)s.%(msecs)03d, sev:%(levelname)s, file:%(pathname)s, line:%(lineno)d, msg: %(message)s",
        help="Custom log format string ('ts:%%(asctime)s.%%(msecs)03d, sev:%%(levelname)s, file:%%(pathname)s, line:%%(lineno)d, msg: %%(message)s')",
    )
    parser.add_argument(
        "--log-datefmt",
        type=str,
        help="Custom log date format (default: ISO8601-like, eg %%Y-%%m-%%dT%%H:%%M:%%S%%z)",
    )
    parser.add_argument(
        "--enable-map-columns",
        type=lambda x: x.lower() in ["true", "1", "yes"],
        default=False,
        help="Comma-separated list of column mappings (e.g., col1:col2,col3:col4)",
    )

    args = parser.parse_args()

    if args.override is not None and len(args.override) == 0:
        parser.error(
            "❌ '--override' flag requires at least one key=value pair."
        )

    if args.run_attribution:
        if args.attribution_mode is None:
            parser.error(
                "❌ Error: --attribution-mode is required when "
                "--attribution is True (or not passed, default is True)."
            )
        if args.attribution_mode == "strict":
            if args.timeframe is None:
                parser.error(
                    "Error: --timeframe is required in strict attribution mode."
                )
            if not re.match(r"^\d+(h|m|d)$", args.timeframe):
                parser.error(
                    "Error: Invalid --timeframe format. Use formats like 2h, 30m, 1d."
                )

    cli_vars = {}
    if args.override:
        for item in args.override:
            if "=" in item:
                key, val = item.split("=", 1)
                try:
                    cli_vars[key] = json.loads(val)
                except json.JSONDecodeError:
                    cli_vars[key] = val
            else:
                parser.error(
                    f"Invalid override format: '{item}' (expected key=value)"
                )

    return args, cli_vars


def parse_override_configs(config: dict, overrides: list[str]):
    """
    Apply multiple dot-notation overrides to the config dict.

    Parameters:
        config (dict): The original loaded rule config
        overrides (list[str]): List of 'dot.key.path=value' strings
    """
    for override in overrides:
        if "=" not in override:
            raise ValueError(
                f"Invalid override format: {override}. Use key=value"
            )

        key, val = override.split("=", 1)

        # Optional: try to auto-convert value types
        if val.lower() == "true":
            val = True
        elif val.lower() == "false":
            val = False
        elif val.lower() == "null":
            val = None
        else:
            try:
                # Try to convert to int or float if applicable
                if val.isdigit():
                    val = int(val)
                else:
                    try:
                        val = float(val)
                    except ValueError:
                        pass
            except ValueError:
                pass

        apply_override(config, key.strip(), val)
    return config


def generate_run_id(prefix: str) -> str:
    """
    Generate unique global/rule run id
    """
    ts = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    rand = uuid.uuid4().hex[:6].upper()
    return f"{prefix}_{ts}_{rand}"
