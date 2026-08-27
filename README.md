# 🚀 Databricks to GCP Agentic Data Pipeline Automation

An intelligent, low-code/no-code control plane designed to automate the discovery, configuration, and serverless deployment of data pipelines from **Databricks Delta Sharing** to **Google Cloud BigQuery** without requiring manual Terraform scripting.

---

## 🌟 Key Features

- **Databricks Delta Sharing Discovery:** Uses autonomous agents to inspect Databricks metastores via Delta Sharing protocols and list schemas/tables in real-time.
- **Human-in-the-Loop Orchestration:** Streamlit-powered multi-step wizard allowing operators to select schemas, tables, CDC/snapshot modes, compute sizing, and schedules.
- **Serverless Cloud Run Deployment:** Native Google Cloud Python SDK & CLI deployment of containerized Cloud Run Functions.
- **Zero Terraform Dependency:** Completely declarative agentic deployments managing BigQuery datasets, tables, and ingestion microservices.
- **Automated Verification:** Instant post-deployment execution and live verification of row counts and update timestamps directly against BigQuery metadata.

---

## 🏗️ Architecture Overview

```mermaid
graph TD
    A[Streamlit UI / Control Plane] -->|Discovery Agent| B(Databricks Delta Sharing Metastore)
    A -->|Template Generation Agent| C[config.json Blueprint]
    A -->|SDK Deployment Agent| D[Google Cloud Run Function]
    D -->|Stream Data via delta-sharing| B
    D -->|Load & Deduplicate| E[(Google Cloud BigQuery)]
    D -->|Status Telemetry| F[Google Cloud Pub/Sub]
    A -->|Verify via bq CLI| E
```

### Components

1. **Control Plane (`app.py` & `agents.py`):**
   - **Step 1: GCP Setup:** Configures GCP Project, Region, GCS Config Bucket, and Databricks `.share` credentials.
   - **Step 2: Discovery & Config:** Authenticates with Databricks metastore and surfaces available schemas and tables.
   - **Step 3: Compute & Triggers:** Configures Cloud Run memory, CPU, and Cloud Scheduler triggers.
   - **Step 4: Review & Deploy:** Renders configuration for approval, deploys the pipeline, and triggers live execution.

2. **Data Plane (`templates/`):**
   - `main.py`: HTTP-triggered Cloud Run Function executing data extraction from Databricks and direct loading/merging into BigQuery.
   - `utils.py`: Status reporting and telemetry publishing to Cloud Pub/Sub.
   - `.python-version`: Locks buildpack environment to stable Python 3.13.

---

## 🚀 Getting Started

### Prerequisites

- Python 3.11+
- [Google Cloud SDK (`gcloud`)](https://cloud.google.com/sdk/docs/install) installed and authenticated:
  ```bash
  gcloud auth login
  gcloud auth application-default login
  ```
- Access to a Databricks workspace with Delta Sharing enabled.

### Installation

1. **Clone the repository:**
   ```bash
   git clone https://github.com/swarajdanta-go/Databricks2GCP_Agent.git
   cd Databricks2GCP_Agent
   ```

2. **Create and activate a virtual environment:**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

### Running the Application

Launch the Streamlit control plane:

```bash
streamlit run app.py --server.port=8080
```

Open your browser at `http://localhost:8080` to access the Deployment Wizard.

---

## 🛡️ Security & Best Practices

- Credentials and bearer tokens are never hardcoded and are securely passed in-memory or stored in Google Cloud Secret Manager.
- Cloud Run functions are deployed with `--no-allow-unauthenticated` by default.
- Service-to-service communication is secured via GCP Identity Tokens (`gcloud auth print-identity-token`).

---

## 📄 License

This project is licensed under the Apache 2.0 License.
