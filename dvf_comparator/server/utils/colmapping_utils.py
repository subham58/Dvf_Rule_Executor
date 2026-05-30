"""
Column mapping utilities
"""

from typing import Type, Optional
from dvf_comparator.config.queries.rule_config import (
    FETCH_VALUE_EQUIVALENCE_MAP,
)
from dvf_comparator.database.factory_conn import get_connection_manager_class
from dvf_comparator.database.snowflake_conn import SnowflakeConnectionManager
from dvf_comparator.server.internals.constants import RuleKeys as K


def fetch_value_equivalence_mappings(
    dvf_snf_creds: dict, col_mappings: list[list[list[str]]]
) -> Optional[list[dict]]:
    """
    Fetch all value equivalence mappings for the given mapping IDs from Snowflake.

    Args:
        snowflake_creds: Dict containing Snowflake connection parameters.
        mapping_ids: List of mapping_id strings to fetch.

    Returns:
        List[dict]: Rows from VALUE_EQUIVALENCE_MAP as dictionaries.
    """
    mapping_ids = {
        m for mapping in col_mappings for m in mapping["mapping_ids"]
    }
    mapping_ids = list(mapping_ids)

    if not mapping_ids:
        return None

    placeholders = ",".join(["%s"] * len(mapping_ids))
    val_equivalence_query = FETCH_VALUE_EQUIVALENCE_MAP.format(
        placeholders=placeholders
    )

    snowflake_cls: Type[SnowflakeConnectionManager] = (
        get_connection_manager_class(K.Miscellaneous.SNOWFLAKE)
    )

    with snowflake_cls(**dvf_snf_creds) as snowflake_conn:
        mapped_rows = snowflake_conn.insert_or_fetch_rows(
            val_equivalence_query, tuple(mapping_ids)
        )
        if mapped_rows:
            columns = [desc[0] for desc in snowflake_conn.cursor.description]
            mapped_rows = [dict(zip(columns, row)) for row in mapped_rows]
            return mapped_rows
    return None


def normalize_col(col_name: str) -> str:
    """
    Normalize col
    """
    col_upper = col_name.upper()
    if col_upper.endswith("_SRC1") or col_upper.endswith("_SRC2"):
        return col_upper.rsplit("_", 1)[0]
    return col_upper


def cast_value(val: str, typ: str):
    """
    Cast values to proper dtypes
    """
    if typ.upper() == "INT":
        try:
            return int(val)
        except ValueError:
            return val
    elif typ.upper() == "FLOAT":
        try:
            return float(val)
        except ValueError:
            return val
    return val


def build_canonical_map(
    col_mappings: Optional[list[list[list[str]]]],
    value_equivalence_mappings: Optional[list[dict]],
) -> tuple[dict[tuple[str, str], list[str]], dict[str, tuple]]:
    """
    Build canonical mapping structures.

    Returns:
        col_to_mapping_ids: dict mapping (src_col, trg_col) -> list of mapping IDs
        mapping_lookup: dict mapping mapping_id -> (src_val, trg_val)
    """
    mapping_lookup = {}
    if value_equivalence_mappings:
        for m in value_equivalence_mappings:
            mapping_lookup[m["MAPPING_ID"]] = (
                cast_value(m["SRC1_VALUE"], m["SRC1_TYPE"]),
                cast_value(m["SRC2_VALUE"], m["SRC2_TYPE"]),
            )

    col_to_mapping_ids = {}
    if col_mappings:
        for mapping_entry in col_mappings:
            cols, mapping_ids = mapping_entry
            base_src = normalize_col(cols[0])
            base_trg = normalize_col(cols[1])
            col_to_mapping_ids[(base_src, base_trg)] = mapping_ids

    return col_to_mapping_ids, mapping_lookup
