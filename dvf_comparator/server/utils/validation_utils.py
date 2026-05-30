"""
Reusable validation function
"""

from typing import Dict, Any
import pandas as pd
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.server.exceptions.dvf_exceptions import (
    KeyValidationError,
    CheckValidationError,
    ConfigError,
    ConsistencyError,
)


def validate_rule_config_columns(
    source_key_columns: list,
    source_check_columns: list,
    target_key_columns: list,
    target_check_columns: list,
    source_additional_columns: list,
    target_additional_columns: list,
):
    """
    Validate rule config columns
    """
    # 1. Mandatory Key/Check columns check
    if (
        not source_key_columns
        or not isinstance(source_key_columns, list)
        or len(source_key_columns) == 0
    ):
        raise KeyValidationError(
            "Missing or empty `source_key_columns`. "
            "At least one key column must be provided for Source."
        )
    if (
        not source_check_columns
        or not isinstance(source_check_columns, list)
        or len(source_check_columns) == 0
    ):
        raise CheckValidationError(
            "Missing or empty `source_check_columns`. "
            "At least one check column must be provided for Source."
        )
    if (
        not target_key_columns
        or not isinstance(target_key_columns, list)
        or len(target_key_columns) == 0
    ):
        raise KeyValidationError(
            "Missing or empty `target_key_columns`. "
            "At least one key column must be provided for Target."
        )
    if (
        not target_check_columns
        or not isinstance(target_check_columns, list)
        or len(target_check_columns) == 0
    ):
        raise CheckValidationError(
            "Missing or empty `target_check_columns`. "
            "At least one check column must be provided for Target."
        )

    # 2. More than one key column disallowed
    if len(source_key_columns) > 1:
        raise ConfigError(
            f"Multiple source key columns provided: {source_key_columns}. "
            "Only ONE key column is allowed for Source."
        )
    if len(target_key_columns) > 1:
        raise ConfigError(
            f"Multiple target key columns provided: {target_key_columns}. "
            "Only ONE key column is allowed for Target."
        )

    # 3. Mismatch in number of check columns
    if len(source_check_columns) != len(target_check_columns):
        raise ConsistencyError(
            f"Mismatch in number of check columns: "
            f"Source has {len(source_check_columns)} columns ({source_check_columns}), "
            f"but Target has {len(target_check_columns)} columns ({target_check_columns}). "
            f"Both must have the same count."
        )
    if len(source_additional_columns) != len(target_additional_columns):
        raise ConsistencyError(
            f"Mismatch in number of additional columns: "
            f"Source has {len(source_additional_columns)} columns ({source_additional_columns}), "
            f"but Target has {len(target_additional_columns)} columns ({target_additional_columns}). "
            f"Both must have the same count."
        )


    # If all validations pass
    logger.info("Rule config validation passed successfully!")


def is_df_empty(df):
    """
    Check if a DataFrame is empty.
    """
    if df is None:
        return True

    # Pandas DataFrame
    if hasattr(df, "empty"):
        return df.empty

    # Spark/Snowpark DataFrame → count() returns an int, safe to compare
    if hasattr(df, "count") and callable(getattr(df, "count")):
        try:
            return df.count() == 0
        except (ValueError, AttributeError):
            pass

    # Fallback to len() if available
    if hasattr(df, "__len__"):
        return len(df) == 0

    return False


def validation_yml_configs(full_configs: Dict[str, Any], root_rc: str) -> None:
    """
    Validate Yml configs
    """
    if root_rc not in full_configs:
        raise ConfigError(
            f"Root RuleConfig '{root_rc}' not found in YAML. "
            f"Available keys: {list(full_configs.keys())}"
        )

    # Validate attribution_mapping for all RCs
    for rc, cfg in full_configs.items():
        if "attribution_mapping" not in cfg:
            raise ConfigError(
                f"Missing 'attribution_mapping' in RuleConfig '{rc}'. "
                "Even leaf nodes must define: attribution_mapping: {RC_NAME: ['Dependent RC']}"
            )
        if not isinstance(cfg["attribution_mapping"], dict):
            raise ConfigError(
                f"'attribution_mapping' for '{rc}' must be a dict, "
                f"got {type(cfg['attribution_mapping'])}"
            )
        if rc not in cfg["attribution_mapping"]:
            raise ConfigError(
                f"Invalid 'attribution_mapping' structure for '{rc}'. "
                f"Expected key '{rc}' inside, got {list(cfg['attribution_mapping'].keys())}"
            )
        deps = cfg["attribution_mapping"][rc]
        if not isinstance(deps, list):
            raise ConfigError(
                f"attribution_mapping[{rc}] must be a list of dependencies, "
                f"got {type(deps)}"
            )


# utils/pandas_utils.py
def sanitize_pandas_for_snowflake(
    df: pd.DataFrame
) -> pd.DataFrame:
    """
    Ensure all object columns are consistent strings before Arrow write.
    """
    for col in df.select_dtypes(include=["object"]).columns:
        unique_types = df[col].map(type).dropna().unique()
        if len(unique_types) > 1 or (
            len(unique_types) == 1 and unique_types[0] is not str
        ):
            if logger:
                logger.warning(
                    "Converting column %s with mixed types %s → string",
                    col,
                    unique_types,
                )
            df[col] = df[col].fillna("").astype(str)
    return df
