"""
SQL Queries for rule configuration in DVF Comparator.
"""

INSERT_RULE_RUN_TEMPLATE = """
CALL dvf_wam.insert_rule_run(
    '{global_run_id}',
    '{rule_run_id}',
    '{algorithm}',
    '{rule_exec_name}',
    '{status}',
    '{diff_snapshot}',
    '{matched_snapshot}',
    '{row_insert_by}'
)
"""


FETCH_VALUE_EQUIVALENCE_MAP = """
SELECT *
FROM dvf_wam.VALUE_EQUIVALENCE_MAP
WHERE mapping_id IN ({placeholders})
"""
