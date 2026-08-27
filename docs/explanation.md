# Agentic Databricks to GCP Pipeline Automation

## Overview
This project provides a "Human-in-the-Loop" low-code/no-code UI to seamlessly discover data in Databricks and automatically deploy a serverless data synchronization pipeline into Google Cloud (BigQuery) using Google Cloud Run. It avoids Terraform entirely, relying instead on native GCP Python SDKs and the `gcloud` CLI for deployments.

## Architecture & Flow

The system is split into two distinct parts:
1. **The Control Plane (Streamlit UI & Agents):** Runs locally or in a control environment. It guides the user through configuration, discovers Databricks tables, and orchestrates the deployment.
2. **The Data Plane (Cloud Run Pipeline):** The actual Python code deployed to Google Cloud that executes the data movement.

### 1. The Streamlit Application (`app.py`)
The Streamlit app acts as the user interface and orchestrator. It uses `st.session_state` to persist configurations across a 4-step wizard:
* **Step 1: GCP Setup:** Collects Google Cloud credentials (Project ID, Region, Service Account, BigQuery dataset) and the Databricks Delta Sharing Profile JSON.
* **Step 2: Discovery & Config:** Authenticates with Databricks, discovers all available schemas and tables using the Delta Sharing protocol, and allows the user to select which tables to synchronize.
* **Step 3: Compute & Triggers:** Configures the Cloud Run pipeline settings (memory, CPU, concurrency) and schedules (Cloud Scheduler triggers). It then generates a configuration payload.
* **Step 4: Review & Deploy:** Displays the generated configuration for human review. Once approved, it uses the SDK Deployment Agent to push the code to Google Cloud Run. It also contains a trigger button to execute the initial data load and verify it via BigQuery's metadata.

### 2. The Agents (`agents.py`)
The application logic is encapsulated into modular agents:
* **Discovery Agent:** Uses the `delta_sharing` Python library and the user's provided `.share` profile to connect to the remote Databricks metastore. It dynamically queries and returns the available schemas and tables.
* **Template Generation Agent:** Takes the user's selections from the UI and compiles them into a structured `config.json` file. This config acts as the blueprint for the deployment.
* **SDK Deployment Agent:** Orchestrates the physical deployment to Google Cloud. It uses `subprocess` to execute `gcloud run deploy`, pushing the code located in the `templates/` directory to a serverless Cloud Run instance. It includes specific flags (like `--clear-base-image`) to ensure stable buildpack deployments.

### 3. The Cloud Run Pipeline (`templates/`)
This folder contains the actual data movement logic that gets deployed to Google Cloud.
* **`main.py`:** A serverless HTTP function (built using `functions-framework`) that serves as the entry point. When triggered, it:
  1. Parses the request payload to know which schema/table to load.
  2. Uses `delta_sharing.load_as_pandas()` to stream the data from Databricks into memory.
  3. Uses the BigQuery Python Client (`to_gbq`) to write the DataFrame directly into the target BigQuery table.
  4. Supports full snapshot loads and incremental loads (Change Data Feed).
* **`utils.py`:** Contains helper functions for the pipeline, such as `publish_status`, which sends execution logs and statuses to a Google Cloud Pub/Sub topic.
* **`.python-version`:** A critical configuration file that forces Google Cloud Buildpacks to use Python 3.13. This prevents the deployment from crashing due to experimental features in newer Python runtimes (e.g., Protobuf crashes in Python 3.14).
* **`requirements.txt`:** Defines the runtime dependencies for the pipeline in Cloud Run (e.g., `google-cloud-bigquery`, `delta-sharing`, `pandas`).

## How it works end-to-end
1. User provides Databricks credentials.
2. The **Discovery Agent** fetches available tables.
3. User selects tables and pipeline settings.
4. The **Template Generation Agent** creates a deployment config.
5. The **SDK Deployment Agent** deploys the `templates/` folder to Cloud Run as a web service.
6. The user clicks "Trigger", which sends an HTTP POST request to the newly deployed Cloud Run URL.
7. The Cloud Run container pulls the data from Databricks and pushes it to BigQuery.
8. The UI queries BigQuery's internal metadata (`bq show`) to verify the exact timestamp and row count of the successful data load.
