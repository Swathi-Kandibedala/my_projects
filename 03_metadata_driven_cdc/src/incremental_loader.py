"""
Metadata-Driven Incremental Loader
Author: Swathi Kandibedala (Azure Data Engineer)

Description:
Reads pipeline_config control table from Azure SQL to determine which source tables
to load, what watermark to apply, and which load type to use (FULL / INCREMENTAL / CDC).
Dynamically builds and executes queries, copies data to ADLS Gen2, and updates
the watermark after a successful run. Logs all execution stats to pipeline_audit_log.
"""

import pyodbc
import json
import logging
from datetime import datetime
from typing import Optional

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger("IncrementalLoader")

# ---------------------------------------------------------------------------
# Connection helpers (credentials would be injected from Azure Key Vault)
# ---------------------------------------------------------------------------

def get_control_db_connection(server: str, database: str, username: str, password: str):
    conn_str = (
        f"DRIVER={{ODBC Driver 18 for SQL Server}};"
        f"SERVER={server};DATABASE={database};"
        f"UID={username};PWD={password};Encrypt=yes;TrustServerCertificate=no;"
    )
    return pyodbc.connect(conn_str, autocommit=False)


def get_source_db_connection(server: str, database: str, username: str, password: str):
    conn_str = (
        f"DRIVER={{ODBC Driver 18 for SQL Server}};"
        f"SERVER={server};DATABASE={database};"
        f"UID={username};PWD={password};Encrypt=yes;TrustServerCertificate=no;"
    )
    return pyodbc.connect(conn_str, autocommit=True)

# ---------------------------------------------------------------------------
# Core loader logic
# ---------------------------------------------------------------------------

def fetch_active_configs(ctrl_conn) -> list[dict]:
    """Calls the control DB stored procedure to get all active pipeline configs."""
    cursor = ctrl_conn.cursor()
    cursor.execute("EXEC dbo.usp_GetActivePipelineConfigs")
    columns = [col[0] for col in cursor.description]
    rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
    logger.info(f"Fetched {len(rows)} active pipeline configuration(s).")
    return rows


def log_run_start(ctrl_conn, config_id: int, pipeline_run_id: str, watermark_applied: str) -> int:
    """Inserts an audit log entry at run start and returns the log_id."""
    cursor = ctrl_conn.cursor()
    cursor.execute("""
        INSERT INTO dbo.pipeline_audit_log
            (config_id, pipeline_run_id, run_start_time, status, watermark_applied)
        OUTPUT INSERTED.log_id
        VALUES (?, ?, ?, 'RUNNING', ?)
    """, config_id, pipeline_run_id, datetime.utcnow(), watermark_applied)
    log_id = cursor.fetchone()[0]
    ctrl_conn.commit()
    return log_id


def log_run_end(ctrl_conn, log_id: int, status: str, rows_read: int,
                rows_written: int, new_watermark: Optional[str], error: Optional[str] = None):
    """Updates the audit log row when a run finishes."""
    cursor = ctrl_conn.cursor()
    cursor.execute("""
        UPDATE dbo.pipeline_audit_log
        SET run_end_time   = ?,
            status         = ?,
            rows_read      = ?,
            rows_written   = ?,
            new_watermark  = ?,
            error_message  = ?
        WHERE log_id = ?
    """, datetime.utcnow(), status, rows_read, rows_written, new_watermark, error, log_id)
    ctrl_conn.commit()


def update_watermark(ctrl_conn, config_id: int, new_watermark: str):
    """Advances the watermark in pipeline_config after a successful load."""
    cursor = ctrl_conn.cursor()
    cursor.execute("EXEC dbo.usp_UpdateWatermark @config_id=?, @new_watermark=?",
                   config_id, new_watermark)
    ctrl_conn.commit()


def build_extract_query(config: dict) -> str:
    """
    Dynamically builds the SQL SELECT query based on load type.
    - FULL        → no filter, full table extract
    - INCREMENTAL → filter WHERE watermark_column > last_watermark
    - CDC         → same high-watermark approach; real CDC would use fn_cdc_get_all_changes
    """
    base = (f"SELECT * FROM [{config['source_schema']}].[{config['source_table']}]")

    if config["load_type"] in ("INCREMENTAL", "CDC") and config["watermark_column"]:
        base += (
            f" WHERE [{config['watermark_column']}] > '{config['last_watermark']}'"
            f" ORDER BY [{config['watermark_column']}] ASC"
        )
    return base


def extract_data(src_conn, query: str) -> tuple[list[dict], list[str]]:
    """Runs the extract query and returns rows as dicts plus column names."""
    cursor = src_conn.cursor()
    logger.info(f"Executing extract query:\n  {query}")
    cursor.execute(query)
    columns = [col[0] for col in cursor.description]
    rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
    return rows, columns


def simulate_adls_write(rows: list[dict], config: dict) -> tuple[int, str]:
    """
    In production this would use the Azure Storage SDK / ADLS Gen2 REST API
    to write the extracted rows as Parquet/CSV to the target container/folder.

    For demo purposes, we write to a local JSON file simulating the ADLS path.
    Returns (rows_written, new_watermark).
    """
    import os
    target_dir = f"/tmp/adls_sim/{config['target_container']}/{config['target_folder']}"
    os.makedirs(target_dir, exist_ok=True)

    timestamp_str = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    file_path = f"{target_dir}/load_{timestamp_str}.json"

    with open(file_path, "w") as f:
        json.dump(rows, f, default=str, indent=2)

    logger.info(f"Written {len(rows)} rows to simulated ADLS path: {file_path}")

    # Derive new watermark from max value of the watermark column
    new_watermark = None
    wm_col = config.get("watermark_column")
    if wm_col and rows:
        try:
            new_watermark = str(max(str(r.get(wm_col, "")) for r in rows))
        except Exception:
            new_watermark = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

    return len(rows), new_watermark


def process_config(ctrl_conn, src_conn, config: dict, pipeline_run_id: str):
    """Processes a single pipeline_config entry end-to-end."""
    config_id   = config["config_id"]
    table_label = f"{config['source_schema']}.{config['source_table']}"
    wm_applied  = config["last_watermark"]

    logger.info(f"[{table_label}] Starting load (type={config['load_type']}, watermark='{wm_applied}')")

    log_id = log_run_start(ctrl_conn, config_id, pipeline_run_id, wm_applied)

    try:
        query = build_extract_query(config)
        rows, _ = extract_data(src_conn, query)

        rows_read = len(rows)
        if rows_read == 0:
            logger.info(f"[{table_label}] No new rows since last watermark. Skipping write.")
            log_run_end(ctrl_conn, log_id, "SUCCESS", 0, 0, wm_applied)
            return

        rows_written, new_watermark = simulate_adls_write(rows, config)

        # Update watermark only for incremental/CDC loads
        if config["load_type"] in ("INCREMENTAL", "CDC") and new_watermark:
            update_watermark(ctrl_conn, config_id, new_watermark)
            logger.info(f"[{table_label}] Watermark advanced to '{new_watermark}'")

        log_run_end(ctrl_conn, log_id, "SUCCESS", rows_read, rows_written, new_watermark)
        logger.info(f"[{table_label}] Load complete: {rows_written} rows written.")

    except Exception as exc:
        logger.error(f"[{table_label}] Load failed: {exc}")
        log_run_end(ctrl_conn, log_id, "FAILED", 0, 0, None, str(exc))
        raise


def main():
    # Connection parameters (injected from Key Vault in production)
    CTRL_SERVER   = "ctrl-sql-server.database.windows.net"
    CTRL_DB       = "ControlDB"
    CTRL_USER     = "ctrl_user"
    CTRL_PASSWORD = "{{AKV_CTRL_PASSWORD}}"

    SRC_SERVER    = "onprem-sql-server"
    SRC_DB        = "SalesDB"
    SRC_USER      = "etl_reader"
    SRC_PASSWORD  = "{{AKV_SRC_PASSWORD}}"

    pipeline_run_id = f"LOCAL_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"

    logger.info(f"Pipeline run started: {pipeline_run_id}")

    ctrl_conn = get_control_db_connection(CTRL_SERVER, CTRL_DB, CTRL_USER, CTRL_PASSWORD)
    src_conn  = get_source_db_connection(SRC_SERVER, SRC_DB, SRC_USER, SRC_PASSWORD)

    configs = fetch_active_configs(ctrl_conn)

    for config in configs:
        try:
            process_config(ctrl_conn, src_conn, config, pipeline_run_id)
        except Exception:
            logger.warning(f"Skipping config_id={config['config_id']} due to error. Continuing next table.")

    ctrl_conn.close()
    src_conn.close()
    logger.info("Pipeline run finished.")


if __name__ == "__main__":
    main()
