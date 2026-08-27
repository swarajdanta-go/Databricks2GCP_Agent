"""Databricks Delta Sharing Data Sync Pipeline for BigQuery."""
import base64
import json
import logging
import os
from typing import Any, Dict, List, Tuple

import delta_sharing
import functions_framework
from google.cloud import bigquery, secretmanager
import pandas as pd

from utils import get_config, publish_status_message, generate_run_id, log_event

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger(__name__)

def sync_full_load(run_id: str, bq_client: bigquery.Client, config_path: str, schema: str, table_name: str) -> Dict[str, Any]:
    """Syncs a single table from Databricks to BigQuery using Full Truncate & Load."""
    config = get_config()
    share_name = config["SHARE_NAME"]
    bq_project_id = config["BQ_PROJECT_ID"]

    dbx_schema = config.get("SCHEMA_MAPPING", {}).get(schema, schema)
    table_url: str = f"{config_path}#{share_name}.{dbx_schema}.{table_name}"
    bq_target_id: str = f"{bq_project_id}.{schema}.{table_name}"

    log_event(run_id, "DATABRICKS_READ_STARTED", schema=schema, table=table_name, load_type="FULL_LOAD")
    df: pd.DataFrame = delta_sharing.load_as_pandas(table_url)
    row_count: int = len(df)
    log_event(run_id, "DATABRICKS_READ_SUCCESS", schema=schema, table=table_name, rows_read=row_count)
    
    if row_count > 0:
        df["last_commit_version"] = 0
        df["gcp_loaded_at"] = pd.Timestamp.utcnow()
        df["gcp_updated_at"] = pd.Timestamp.utcnow()
        df["gcp_operation_type"] = "full_snapshot_load"

        log_event(run_id, "BQ_LOAD_STARTED", schema=schema, table=table_name, rows_read=row_count)
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
        bq_client.load_table_from_dataframe(df, bq_target_id, job_config=job_config).result()
        log_event(run_id, "BQ_LOAD_SUCCESS", schema=schema, table=table_name, rows_loaded=row_count)
        
        return {"schema": schema, "table": table_name, "status": "SUCCESS", "mode": "full_snapshot_load", "rows_loaded": row_count}
    else:
        return {"schema": schema, "table": table_name, "status": "SUCCESS", "mode": "full_snapshot_load", "rows_loaded": 0, "details": "Empty table"}

def get_starting_version(bq_client: bigquery.Client, bq_target_id: str, config_path: str, share_name: str, schema: str, table_name: str) -> int:
    query = f"SELECT MAX(last_commit_version) as max_version FROM `{bq_target_id}`"
    try:
        query_job = bq_client.query(query)
        result = list(query_job.result())
        max_version = result[0].max_version if result and result[0].max_version is not None else 0
        if max_version > 0:
            return max_version + 1
    except Exception as e:
        logger.warning(f"Failed to fetch max_version from {bq_target_id}. Error: {e}")

    table_url: str = f"{config_path}#{share_name}.{schema}.{table_name}"
    try:
        return delta_sharing.get_table_version(table_url)
    except Exception as e:
        logger.warning(f"Failed to fetch Databricks version: {e}. Defaulting to 0.")
        return 0

def sync_cdf(run_id: str, bq_client: bigquery.Client, config_path: str, schema: str, table_name: str, primary_keys: List[str]) -> Dict[str, Any]:
    """Syncs a single table using Delta Sharing Change Data Feed (CDF)."""
    config = get_config()
    share_name = config["SHARE_NAME"]
    bq_project_id = config["BQ_PROJECT_ID"]
    
    dbx_schema = config.get("SCHEMA_MAPPING", {}).get(schema, schema)
    table_url: str = f"{config_path}#{share_name}.{dbx_schema}.{table_name}"
    bq_target_id: str = f"{bq_project_id}.{schema}.{table_name}"

    starting_version = get_starting_version(bq_client, bq_target_id, config_path, share_name, dbx_schema, table_name)
    log_event(run_id, "DATABRICKS_READ_STARTED", schema=schema, table=table_name, load_type="CDF", starting_version=starting_version)
    
    df_changes: pd.DataFrame = delta_sharing.load_table_changes_as_pandas(table_url, starting_version=starting_version)
    if df_changes.empty:
        log_event(run_id, "DATABRICKS_READ_SUCCESS", schema=schema, table=table_name, rows_read=0)
        return {"schema": schema, "table": table_name, "status": "SUCCESS", "mode": "incremental_cdf", "version_read": starting_version, "rows_loaded": 0}
        
    df = df_changes[df_changes['_change_type'] != 'update_preimage'].copy()
    df.rename(columns={'_commit_version': 'last_commit_version'}, inplace=True)
    df = df.sort_values(by=['last_commit_version', '_commit_timestamp'], ascending=[True, True])
    df = df.drop_duplicates(subset=primary_keys, keep='last')

    df["gcp_loaded_at"] = pd.Timestamp.utcnow()
    df["gcp_updated_at"] = pd.Timestamp.utcnow()
    df["gcp_operation_type"] = df['_change_type']
    df = df.drop(columns=['_change_type', '_commit_timestamp'], errors='ignore')

    log_event(run_id, "BQ_LOAD_STARTED", schema=schema, table=table_name, rows_to_merge=len(df))
    temp_table_id = f"{bq_project_id}.{schema}.{table_name}_temp_cdf"
    target_bq_table = bq_client.get_table(bq_target_id)

    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE", schema=target_bq_table.schema)
    bq_client.load_table_from_dataframe(df, temp_table_id, job_config=job_config).result()

    match_conditions = " AND ".join([f"t.`{pk}` = s.`{pk}`" for pk in primary_keys])
    columns_str = ", ".join([f"`{col}`" for col in df.columns])
    insert_values_str = ", ".join([f"s.`{col}`" for col in df.columns])
    update_set_str = ", ".join([f"t.`{col}` = s.`{col}`" for col in df.columns if col not in primary_keys])
    update_clause = f"UPDATE SET {update_set_str}" if update_set_str else "UPDATE SET gcp_updated_at = s.gcp_updated_at"

    merge_query = f"""
        MERGE `{bq_target_id}` t
        USING `{temp_table_id}` s
        ON {match_conditions}
        WHEN MATCHED AND s.gcp_operation_type = 'delete' THEN DELETE
        WHEN MATCHED AND s.gcp_operation_type IN ('update_postimage', 'insert') THEN {update_clause}
        WHEN NOT MATCHED AND s.gcp_operation_type IN ('update_postimage', 'insert') THEN INSERT ({columns_str}) VALUES ({insert_values_str})
    """
    try:
        bq_client.query(merge_query).result()
        bq_client.delete_table(temp_table_id, not_found_ok=True)
        log_event(run_id, "BQ_LOAD_SUCCESS", schema=schema, table=table_name, rows_loaded=len(df))
    except Exception as e:
        logger.error(f"MERGE failed for {table_name}: {e}")
        bq_client.delete_table(temp_table_id, not_found_ok=True)
        raise e

    return {"schema": schema, "table": table_name, "status": "SUCCESS", "mode": "incremental_cdf", "version_read": starting_version, "rows_loaded": len(df)}

@functions_framework.http
def trigger_pipeline(request: Any) -> Tuple[str, int]:
    run_id = generate_run_id()
    log_event(run_id, "PIPELINE_STARTED")
    temp_share_file: str = "/tmp/config.share"
    
    try:
        payload_json = request.get_json(silent=True) or {}
        
        # Check if Pub/Sub envelope
        if "message" in payload_json and "data" in payload_json["message"]:
            decoded_str = base64.b64decode(payload_json["message"]["data"]).decode("utf-8")
            payload_json = json.loads(decoded_str)

        target_schema = payload_json.get("schema", "")
        target_tables = payload_json.get("tables", [])
        load_type = payload_json.get("load_type", "FULL_LOAD").upper()

        if not target_schema or not target_tables:
            raise ValueError("Payload must contain a valid 'schema' string and 'tables' list.")

        config = get_config()
        project_number = config["PROJECT_NUMBER"]
        secret_name = config["SECRET_NAME"]
        bq_project_id = config["BQ_PROJECT_ID"]
        tables_config = config["TABLES_CONFIG"]

        sm_client = secretmanager.SecretManagerServiceClient()
        secret_path = f"projects/{project_number}/secrets/{secret_name}/versions/latest"
        response = sm_client.access_secret_version(request={"name": secret_path})
        with open(temp_share_file, "w") as f:
            f.write(response.payload.data.decode("UTF-8"))

        bq_client = bigquery.Client(project=bq_project_id)
        results = []

        if target_schema not in tables_config:
            raise ValueError(f"Schema '{target_schema}' is not configured.")

        for table_name in target_tables:
            if table_name not in tables_config[target_schema]:
                results.append({"schema": target_schema, "table": table_name, "status": "ERROR", "error_message": "Not mapped in config"})
                continue
            
            primary_keys = tables_config[target_schema].get(table_name, [])
            try:
                if load_type == "CDF":
                    if not primary_keys:
                        raise ValueError("Primary keys required for CDF mode.")
                    res = sync_cdf(run_id, bq_client, temp_share_file, target_schema, table_name, primary_keys)
                else:
                    res = sync_full_load(run_id, bq_client, temp_share_file, target_schema, table_name)
                results.append(res)
            except Exception as e:
                results.append({"schema": target_schema, "table": table_name, "status": "ERROR", "error_message": str(e)})

        log_event(run_id, "PIPELINE_COMPLETED", tables_processed=len(results), summary=results)
        publish_status_message({"run_id": run_id, "pipeline_status": "COMPLETED", "summary": results})
        return "", 200
    except Exception as e:
        log_event(run_id, "PIPELINE_FAILED", error=str(e), is_error=True)
        publish_status_message({"run_id": run_id, "pipeline_status": "FAILED", "fatal_error": str(e)})
        return str(e), 500
    finally:
        if os.path.exists(temp_share_file):
            os.remove(temp_share_file)
