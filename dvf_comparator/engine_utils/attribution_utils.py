"""
Attribution Util
"""
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, List, Tuple
import sqlparse
import yaml
from dvf_comparator.server.exceptions.dvf_exceptions import (
    KeyValidationError,
    MissingColumnError,
)
from dvf_comparator.server.utils.validation_utils import validation_yml_configs
from dvf_comparator.server.internals.constants import RuleKeys as K
from dvf_comparator.server.internals.logger import log as logger


def detect_cycle(dep_metadata: Dict[str, Dict]) -> bool:
    """
    Detect if dependencies for attribution engine
    has cyclic dependency
    """
    visited = set()
    recursion_stack = set()

    def dfs(node):
        if node in recursion_stack:
            return True
        if node in visited:
            return False

        visited.add(node)
        recursion_stack.add(node)

        depends_on = dep_metadata.get(node, {}).get("depends_on", [])
        if not isinstance(depends_on, list):
            raise ValueError(
                f"'depends_on' for '{node}' must be a list, got {type(depends_on).__name__}"
            )

        for parent in depends_on:
            if parent not in dep_metadata:
                raise ValueError(
                    f"Invalid dependency: '{node}' depends on unknown rule '{parent}'"
                )
            if dfs(parent):
                return True

        recursion_stack.remove(node)
        return False

    for rule in dep_metadata:
        if not isinstance(rule, str):
            raise ValueError(
                f"RuleConfig name must be a string, got {type(rule).__name__}"
            )
        if dfs(rule):
            return True

    return False


def resolve_attribution_dependencies(
    full_configs: Dict[str, Any], root_rc: str
) -> List[str]:
    """
    Given the full YAML configs and a starting RuleConfig (root_rc),
    return the full list of dependencies in topological order.
    """
    validation_yml_configs(full_configs, root_rc)

    # Step 1: build adjacency list (graph)
    graph = {
        rc: cfg.get("attribution_mapping", {}).get(rc, [])
        for rc, cfg in full_configs.items()
    }

    visited = set()
    topo_order = []

    def dfs(node: str):
        if node in visited:
            return
        visited.add(node)
        if node not in graph:
            raise KeyValidationError(
                f"Node '{node}' not found in dependency graph!"
            )
        for dep in graph[node]:
            if dep not in full_configs:
                raise KeyValidationError(
                    f"Dependency '{dep}' (required by {node}) is not defined in YAML!"
                )
            dfs(dep)
        topo_order.append(node)

    dfs(root_rc)
    return topo_order


def build_dependency_metadata(
    full_configs: Dict[str, Any], topo_order: List[str]
) -> Dict[str, Any]:
    """
    Build dependency metadata
    """

    def _extract_table_identifier(
        source_cfg: Dict[str, Any], rc: str, is_final_rc: bool
    ) -> str:
        """
        Extract table identifier
        """
        # conn = source_cfg[K.SourceOne.CONNECTION]
        # conn_type = conn["type"].lower()
        logger.debug(source_cfg)
        logger.debug(is_final_rc)

        return f"SNAPSHOT_{rc.upper()}"

        # values = conn.get("values", {})
        # return {
        #     "snowflake": _extract_table_from_sql(conn.get("sql", "")),
        #     "excel": values.get("file_path", "UNKNOWN_FILE"),
        #     "api": values.get("api_url", "UNKNOWN_API_URL"),
        # }.get(conn_type, f"UNKNOWN_SOURCE_TYPE_{conn_type.upper()}")

    def _extract_table_from_sql(sql: str) -> str:
        """Assumes SQL contains a FROM clause like: FROM schema.table"""
        parsed = sqlparse.parse(sql)
        for statement in parsed:
            for token in statement.tokens:
                if token.ttype is None and token.get_real_name():
                    return token.get_real_name()
        return "UNKNOWN_SQL_TABLE"

    dep_metadata = {}
    for rc in topo_order:
        is_final_rc = rc == topo_order[-1]
        cfg = full_configs[rc]

        try:
            key_columns = cfg[K.SourceOne.DATA][K.Miscellaneous.COLUMNS][
                K.SourceOne.KEY_COLUMNS
            ].split(",")
            src_one_compare_cols = cfg[K.SourceOne.DATA][K.Miscellaneous.COLUMNS][
                K.SourceOne.CHECK_COLUMNS
            ].split(",")
            src_two_compare_cols = cfg[K.SourceTwo.DATA][K.Miscellaneous.COLUMNS][
                K.SourceTwo.CHECK_COLUMNS
            ].split(",")
        except KeyError as e:
            raise MissingColumnError(
                f"Missing required column info in RuleConfig '{rc}': {e}"
            ) from e
        source_one_cfg = cfg[K.SourceOne.DATA]
        source_two_cfg = cfg[K.SourceTwo.DATA]

        dep_metadata[rc] = {
            "depends_on": cfg.get("attribution_mapping", {}).get(rc, []),
            "global_threshold": cfg.get("global_threshold", ""),
            "column_thresholds": cfg.get("column_thresholds"),
            "key_columns": [c.strip() for c in key_columns],
            "source_one_check_columns": [c.strip() for c in src_one_compare_cols],
            "source_two_check_columns": [c.strip() for c in src_two_compare_cols],
            "source_one_type": (
                "Precomputed Snowflake Snapshot"
            ),
            "source_two_type": (
                "Precomputed Snowflake Snapshot"
            ),
            "source_one_table": _extract_table_identifier(
                source_one_cfg, rc, is_final_rc
            ),
            "source_two_table": _extract_table_identifier(
                source_two_cfg, rc, is_final_rc
            ),
        }
    return dep_metadata


def build_attr_topology(args, rc_id) -> Tuple[List[str], Dict[str, Any]]:
    """
    Build attribution topology
    """
    try:
        with open(args.rule_config_file, "r", encoding="utf-8") as f:
            full_configs = yaml.safe_load(f)
        if not isinstance(full_configs, dict):
            raise ValueError(
                f"Invalid YAML structure. Expected dict of RuleConfigs, got {type(full_configs)}"
            )
        topo_order = resolve_attribution_dependencies(full_configs, rc_id)
        dep_metadata = build_dependency_metadata(full_configs, topo_order)
        if detect_cycle(dep_metadata=dep_metadata):
            raise ValueError(
                "Cycle detected in RuleConfig dependencies. Attribution cannot proceed."
            )
        return topo_order, dep_metadata
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"Rule config file not found: {args.rule_config_file}"
        ) from exc
    except yaml.YAMLError as e:
        raise ValueError(f"Failed to parse YAML: {e}") from e
    except Exception as e:
        raise RuntimeError(f"Error building attribution topology: {e}") from e


def compute_start_time(timeframe_str: str) -> datetime:
    """
    Converts a timeframe string like '24h', '30m', or '7d' into a UTC datetime cutoff.
    """
    units = {"h": "hours", "m": "minutes", "d": "days"}
    try:
        value, unit = int(timeframe_str[:-1]), timeframe_str[-1]
        delta_kwargs = {units[unit]: value}
        return datetime.now(timezone.utc) - timedelta(**delta_kwargs)
    except (KeyError, ValueError) as exc:
        raise ValueError(
            "Invalid timeframe format. Use like '24h', '30m', '7d'."
        ) from exc
