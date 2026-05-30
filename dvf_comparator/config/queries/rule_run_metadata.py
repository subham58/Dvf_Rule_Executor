"""
Queries to insert metadata of rule run
"""

INSERT_RULE_RUN_METADATA = """
INSERT INTO dvf_wam.rule_run_metadata (
    global_run_id, rule_run_id, rule_name, global_threshold, date_of_report_generation,
    total_record_compared, exact_matches, total_mismatches,
    missing_in_source_one, missing_in_source_two,
    records_with_threshold_breach, pct_record_with_threshold_breach,
    acceptable_pct_threshold_breach, validation_check, row_insert_by
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
);
"""


INSERT_COL_THRESHOLD_METADATA = """
INSERT INTO dvf_wam.col_threshold_metadata (
    global_run_id, rule_run_id, column_name, threshold, row_insert_by
)
VALUES (%s, %s, %s, %s, %s);
"""
