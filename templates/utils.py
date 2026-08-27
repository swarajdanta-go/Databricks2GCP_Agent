import sys
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Dict

from google.cloud import pubsub_v1, storage

logger = logging.getLogger(__name__)

# Environment variables for the GCS configuration file location
GCS_BUCKET_NAME: str = os.environ.get("GCS_BUCKET_NAME", "financial-planning-prod-b389")
GCS_CONFIG_FILE_NAME: str = os.environ.get("GCS_CONFIG_FILE_NAME", "config.json")

_CONFIG: Dict[str, Any] = None

def load_config_from_gcs(bucket_name: str, file_name: str) -> Dict[str, Any]:
    """Downloads the configuration JSON from GCS and returns it as a dictionary."""
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(file_name)
    config_bytes = blob.download_as_bytes()
    return json.loads(config_bytes.decode("utf-8"))

def get_config() -> Dict[str, Any]:
    """Retrieves config, initializing it from GCS or local file if not already loaded."""
    global _CONFIG
    if _CONFIG is None:
        try:
            _CONFIG = load_config_from_gcs(GCS_BUCKET_NAME, GCS_CONFIG_FILE_NAME)
        except Exception as e:
            logger.warning("Failed to load config from GCS (%s). Trying local config.json fallback...", e)
            try:
                with open("config.json", "r") as f:
                    _CONFIG = json.load(f)
            except Exception as local_err:
                logger.error("Failed to load local config fallback: %s", local_err)
                raise e
    return _CONFIG

def generate_run_id() -> str:
    """Generates a sortable, predictable ID for the current pipeline run."""
    timestamp_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    short_uuid = uuid.uuid4().hex[:6]
    return f"run_{timestamp_str}_{short_uuid}"

def log_event(run_id: str, state: str, **kwargs) -> None:
    """Logs a structured JSON event to Cloud Logging."""
    event = {
        "run_id": run_id,
        "state": state,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **kwargs
    }
    
    is_error = kwargs.get("is_error", False)
    if "is_error" in event:
        del event["is_error"]
        
    # Print raw JSON to stdout/stderr so Cloud Logging parses it as structured jsonPayload
    log_msg = json.dumps(event)
    if is_error:
        print(log_msg, file=sys.stderr, flush=True)
    else:
        print(log_msg, flush=True)

def publish_status_message(status_payload: Dict[str, Any]) -> None:
    """Publishes completion or failure metrics to the status Pub/Sub topic."""
    try:
        config = get_config()
        bq_project_id = config["BQ_PROJECT_ID"]
        status_topic_id = config.get("STATUS_TOPIC_ID")
        
        if not status_topic_id:
            logger.warning("No STATUS_TOPIC_ID configured, skipping status publish.")
            return

        payload = status_payload.copy()
        payload["timestamp"] = datetime.now(timezone.utc).isoformat()
        
        publisher = pubsub_v1.PublisherClient()
        topic_path: str = publisher.topic_path(bq_project_id, status_topic_id)
        message_bytes: bytes = json.dumps(payload, default=str).encode("utf-8")
        future = publisher.publish(topic_path, message_bytes)
        logger.info("Status published to %s. Message ID: %s", status_topic_id, future.result())
    except Exception as e:
        logger.error("Failed to publish status message to Pub/Sub: %s", e)
