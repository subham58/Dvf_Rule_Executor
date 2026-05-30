"""
SQL Queries for rule configuration in DVF Comparator.
"""

CREATE_SNAPSHOT_TABLE = """
    CREATE TABLE IF NOT EXISTS dvf_wam.{table_name} (
        diff_id     NUMBER AUTOINCREMENT START 1 INCREMENT 1,
        rule_run_id NUMBER NOT NULL,
        created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        CONSTRAINT fk_rule_run FOREIGN KEY (rule_run_id) REFERENCES dvf_wam.rule_run_stats(rule_run_id)
    )
"""


GET_TABLE_COLUMNS = """
SELECT COLUMN_NAME
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = '{schema}'
  AND TABLE_NAME = '{table_name}'
"""
