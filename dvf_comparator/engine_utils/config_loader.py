"""
Load config yml
"""
from typing import Dict, Any
import yaml


def apply_override(config: dict, dotted_key: str, value: Any):
    """
    Apply override
    """
    keys = dotted_key.split(".")
    d = config
    for k in keys[:-1]:
        if k not in d or not isinstance(d[k], dict):
            raise KeyError(f"Invalid override path: {dotted_key}")
        d = d[k]
    if keys[-1] not in d:
        raise KeyError(
            f"❌ Invalid override: '{dotted_key}' — key '{keys[-1]}' not found"
        )
    d[keys[-1]] = value
    _ = "****" if "password" in dotted_key.lower() else value


def parse_config(args, cli_vars) -> Dict[str, Any]:
    """
    Parse the config
    """
    if not args.rule_config_file:
        raise ValueError("Must provide --rule-config-file")

    try:
        with open(args.rule_config_file, "r", encoding="utf-8") as f:
            config_text = f.read()
            full_configs = yaml.safe_load(config_text)

            if args.rule_config_name:
                if args.rule_config_name not in full_configs:
                    raise KeyError(
                        f"RuleConfig ID '{args.rule_config_name}' not found in YAML. "
                        f"Available keys: {list(full_configs.keys())}"
                    )
                configs_to_process = {
                    args.rule_config_name: full_configs[args.rule_config_name]
                }
            else:
                # Backward compat: assume YAML is already just one config
                configs_to_process = full_configs

    except Exception as e:
        raise ValueError(f"Failed to read rule config file: {e}") from e

    # Validate engine
    for rc_id, rule_config in configs_to_process.items():
        strategy = rule_config.get("strategy", "unknown")
        supported_engines_raw = rule_config.get("engine_supported", "")
        supported_engines = [
            e.strip().lower()
            for e in supported_engines_raw.split(",")
            if e.strip()
        ]
        if not supported_engines:
            raise ValueError(f"Missing or empty 'engine_supported' in rule config '{rc_id}'.")

        if args.engine:
            engine = args.engine.strip().lower()
            if engine not in supported_engines:
                raise ValueError(
                    f"Engine '{args.engine}' is not supported for {strategy} strategy in '{rc_id}'. "
                    f"Supported engines: {', '.join(supported_engines)}"
                )
            args.engine = engine  # Normalize

        for key, val in cli_vars.items():
            apply_override(rule_config, key, val)

    # Return single or all configs
    return configs_to_process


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
