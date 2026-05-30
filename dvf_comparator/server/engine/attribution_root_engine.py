"""
Attribution Engine Module
"""

from typing import List, Dict, Optional
from snowflake.snowpark.functions import (
    current_timestamp,
)
from dvf_comparator.server.internals.logger import log as logger
from dvf_comparator.database.factory_conn import get_connection_manager_class
from dvf_comparator.server.internals.constants import RuleKeys as K
from dvf_comparator.server.engine.snowpark_engine import (
    snowpark_store_attr_in_parquet,
)
from dvf_comparator.server.engine.pandas_engine import (
    pandas_store_attr_in_parquet,
)
from dvf_comparator.server.engine.duckdb_engine import (
    generate_attribution_excel,
)
from dvf_comparator.server.engine.snowpark_attribution_engine import (
    get_sp_latest_run_ids,
    load_sp_latest_snapshots,
    track_sp_snapshots_timestamps,
    build_sp_attribution_output,
    generate_revised_summary,
)
from dvf_comparator.server.engine.pandas_attribution_engine import (
    get_pd_latest_run_ids,
    load_pd_latest_snapshots,
    track_pd_snapshots_timestamps,
    build_pd_attribution_output,
)


def run_attribution_engine(
    topological_order: List,
    dep_metadata: Dict,
    uid: str,
    output_dir: str,
    attribution_mode: str,
    engine: str,
    attribution_rule_config: str,
    yml_source: str,
    env: str,
    dvf_snf_creds: dict[str, str],
    global_run_id: str,
    rule_run_id: str,
    summary_data: list[tuple],
    timeframe: Optional[str] = None,
):
    """
    Run the attribution engine with the given configuration.
    """
    try:
        if engine == "snowpark":
            snf_cls = get_connection_manager_class(K.Miscellaneous.SNOWFLAKE)
            with snf_cls(**dvf_snf_creds) as snf_conn:
                if engine == K.Miscellaneous.SNOWPARK:
                    snf_ok = (
                        hasattr(snf_conn, "try_create_snowpark")
                        and snf_conn.try_create_snowpark()
                    )
                    if not snf_ok:
                        raise RuntimeError(
                            "Failed to create Snowpark session!"
                        )
                    snf_session = snf_conn.get_session()
                    snf_session.use_schema("DVF_WAM")
                    latest_run_df = get_sp_latest_run_ids(
                        snf_session=snf_session,
                        rc_list=topological_order,
                        attribution_mode=attribution_mode,
                        timeframe=timeframe,
                    )
                    if latest_run_df is None:
                        return None
                    diff_snapshots, matched_snapshots = (
                        load_sp_latest_snapshots(
                            snf_session=snf_session,
                            latest_run_df=latest_run_df,
                            rc_list=topological_order,
                        )
                    )

                    if not diff_snapshots:
                        logger.info(
                            "Aborting attribution: one or more "
                            "dependent diff snapshot tables not found."
                        )
                        return None
                    updated_dep_metadata = track_sp_snapshots_timestamps(
                        dep_metadata=dep_metadata,
                        latest_run_df=latest_run_df,
                    )
                    attr_df = build_sp_attribution_output(
                        diff_snapshots=diff_snapshots,
                        matched_snapshots=matched_snapshots,
                        topological_order=topological_order,
                        dep_metadata=updated_dep_metadata,
                        global_run_id=global_run_id,
                        rule_run_id=rule_run_id,
                        row_insert_date=current_timestamp(),
                        dvf_snf_creds=dvf_snf_creds,
                        row_insert_by="system",
                        target_table=f"SNAPSHOT_ATTRIBUTION_{attribution_rule_config.upper()}",
                    )
                    attr_dir = snowpark_store_attr_in_parquet(
                        attribution_df=attr_df,
                        uid=uid,
                        output_dir=output_dir,
                    )
                    updated_summary_data = generate_revised_summary(
                        topological_order=topological_order,
                        dep_metadata=dep_metadata,
                        summary_data=summary_data,
                    )
                    attr_excel_data = generate_attribution_excel(
                        attr_dir=attr_dir,
                        dep_metadata=updated_dep_metadata,
                        topological_order=topological_order,
                        attribution_rule_config=attribution_rule_config,
                        yml_source=yml_source,
                        attribution_mode=attribution_mode,
                        timeframe=timeframe,
                        env=env,
                        summary_data=updated_summary_data,
                    )
                    return attr_excel_data
        elif engine == "pandas":
            snf_cls = get_connection_manager_class(K.Miscellaneous.SNOWFLAKE)
            with snf_cls(**dvf_snf_creds) as snf_conn:
                latest_run_df = get_pd_latest_run_ids(
                    snf_conn=snf_conn,
                    rc_list=topological_order,
                    attribution_mode=attribution_mode,
                    timeframe=timeframe,
                )
                if latest_run_df is None or latest_run_df.empty:
                    return None
                diff_snapshots, matched_snapshots = load_pd_latest_snapshots(
                    snf_conn=snf_conn,
                    latest_run_df=latest_run_df,
                    rc_list=topological_order,
                )
                if not diff_snapshots or any(
                    df.empty for df in diff_snapshots.values()
                ):
                    logger.info(
                        "Aborting attribution: one or more dependent diff snapshot tables are empty."
                    )
                    return None
                updated_dep_metadata = track_pd_snapshots_timestamps(
                    dep_metadata=dep_metadata,
                    latest_run_df=latest_run_df,
                )
                attr_df = build_pd_attribution_output(
                    diff_snapshots=diff_snapshots,
                    matched_snapshots=matched_snapshots,
                    topological_order=topological_order,
                    dep_metadata=updated_dep_metadata,
                    global_run_id=global_run_id,
                    rule_run_id=rule_run_id,
                    row_insert_by="system",
                    target_table=f"SNAPSHOT_ATTRIBUTION_{attribution_rule_config.upper()}",
                    snf_conn=snf_conn,
                )
                attr_dir = pandas_store_attr_in_parquet(
                    attribution_df=attr_df,
                    uid=uid,
                    output_dir=output_dir,
                )
                updated_summary_data = generate_revised_summary(
                    topological_order=topological_order,
                    dep_metadata=dep_metadata,
                    summary_data=summary_data,
                )
                attr_excel_data = generate_attribution_excel(
                    attr_dir=attr_dir,
                    dep_metadata=updated_dep_metadata,
                    topological_order=topological_order,
                    attribution_rule_config=attribution_rule_config,
                    yml_source=yml_source,
                    attribution_mode=attribution_mode,
                    timeframe=timeframe,
                    env=env,
                    summary_data=updated_summary_data,
                )
                return attr_excel_data
        elif engine == "spark":
            logger.warning("Spark engine not supported yet!")
        logger.warning("Engine %s not supported yet!", engine)
    except Exception as e:
        logger.exception("Attribution engine failed with error: %s", str(e))
        raise
