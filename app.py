import streamlit as st
import json
import os
from agents import build_graph, AgentState

st.set_page_config(page_title="Agentic Data Pipeline Builder", layout="wide")

st.title("🚀 Agentic Low-Code Data Pipeline Automation")
st.markdown("Deploy serverless Databricks to BigQuery pipelines natively via GCP Python SDKs (No Terraform).")

# Initialize session state for LangGraph
if "state" not in st.session_state:
    st.session_state.state = AgentState(
        project_id="", region="us-east4", config_bucket="", secret_name="", dbx_token_payload="",
        discovered_schemas={}, selected_schema="", selected_tables=[], load_type="FULL_LOAD",
        primary_keys={}, memory_gb=4, cpu_count=2, timeout_seconds=300, cron_schedule="0 * * * *", config_json="", deployment_status=""
    )

st.sidebar.header("Agentic Control Plane")
step = st.sidebar.radio("Deployment Wizard", ["1. GCP Setup", "2. Discovery & Config", "3. Compute & Triggers", "4. Review & Deploy"])

if step == "1. GCP Setup":
    st.header("Step 1: Environment Configuration")
    st.markdown("Provide your GCP and Databricks details here. When you click **Run Discovery Agent**, the AI agent will take your Databricks `.share` JSON, securely connect to the external Databricks Delta Sharing server, and automatically discover all available schemas and tables you have access to. It essentially maps out your data automatically so you don't have to type it manually!")
    
    default_project = os.environ.get("GOOGLE_CLOUD_PROJECT", os.environ.get("GCP_PROJECT_ID", ""))
    default_region = os.environ.get("GCP_REGION", "us-east4")
    default_bucket = os.environ.get("GCS_CONFIG_BUCKET", "")
    default_secret = os.environ.get("SECRET_NAME", "")

    st.session_state.state["project_id"] = st.text_input("GCP Project ID", value=st.session_state.state.get("project_id") or default_project)
    st.session_state.state["region"] = st.text_input("GCP Region", value=st.session_state.state.get("region") or default_region)
    st.session_state.state["config_bucket"] = st.text_input("Config GCS Bucket", value=st.session_state.state.get("config_bucket") or default_bucket)
    st.session_state.state["secret_name"] = st.text_input("Secret Manager Name", value=st.session_state.state.get("secret_name") or default_secret)
    st.session_state.state["dbx_token_payload"] = st.text_area("Databricks Delta Sharing Profile JSON (.share content)", value=st.session_state.state.get("dbx_token_payload", ""))
    
    if st.button("Run Discovery Agent"):
        if not st.session_state.state["dbx_token_payload"]:
            st.error("Please provide the Databricks Delta Share token payload.")
        else:
            with st.spinner("Discovery Agent connecting to Databricks..."):
                from agents import discovery_agent
                st.session_state.state = discovery_agent(st.session_state.state)
                st.success(f"Discovery Complete! Discovered {len(st.session_state.state.get('discovered_schemas', {}))} schemas. Proceed to Step 2.")

elif step == "2. Discovery & Config":
    st.header("Step 2: Table Discovery & Mode Selection")
    
    schemas = st.session_state.state.get("discovered_schemas", {})
    if not schemas:
        st.warning("No schemas discovered. Run Discovery Agent in Step 1.")
    else:
        schema_list = list(schemas.keys())
        # Safe index fallback
        try:
            default_schema_idx = schema_list.index(st.session_state.state["selected_schema"])
        except ValueError:
            default_schema_idx = 0
            
        st.session_state.state["selected_schema"] = st.selectbox("Select Schema", schema_list, index=default_schema_idx)
        tables = schemas.get(st.session_state.state["selected_schema"], [])
        
        # Safe default tables
        valid_defaults = [t for t in st.session_state.state.get("selected_tables", []) if t in tables]
        st.session_state.state["selected_tables"] = st.multiselect("Select Tables to Sync", tables, default=valid_defaults)
        
        load_types = ["FULL_LOAD", "CDF"]
        try:
            default_load_idx = load_types.index(st.session_state.state.get("load_type", "FULL_LOAD"))
        except ValueError:
            default_load_idx = 0
            
        st.session_state.state["load_type"] = st.radio("Ingestion Mode", load_types, index=default_load_idx)
        
        if st.session_state.state["load_type"] == "CDF":
            st.info("CDF Selected: Please provide Primary Keys for Last-Writer-Wins deduplication.")
            pks = st.session_state.state.get("primary_keys", {})
            for table in st.session_state.state["selected_tables"]:
                default_pk = ",".join(pks.get(table, []))
                pk_input = st.text_input(f"Primary Keys for '{table}' (comma separated)", value=default_pk)
                if pk_input:
                    pks[table] = [x.strip() for x in pk_input.split(",")]
            st.session_state.state["primary_keys"] = pks

elif step == "3. Compute & Triggers":
    st.header("Step 3: Compute Sizing & Orchestration")
    
    st.subheader("Cloud Run Configuration")
    st.session_state.state["cpu_count"] = st.slider("CPU Cores", 1, 8, st.session_state.state.get("cpu_count", 2))
    st.session_state.state["memory_gb"] = st.slider("Memory (GB)", 1, 32, st.session_state.state.get("memory_gb", 4))
    st.session_state.state["timeout_seconds"] = st.slider("Timeout (Seconds)", 60, 3600, st.session_state.state.get("timeout_seconds", 300))
    
    st.subheader("Trigger Configuration")
    if st.session_state.state["load_type"] == "FULL_LOAD":
        st.markdown("**Cloud Scheduler Cron Trigger** (Direct HTTP POST)")
        st.session_state.state["cron_schedule"] = st.text_input("Cron Schedule", value=st.session_state.state.get("cron_schedule", "0 * * * *"))
    else:
        st.markdown("**Pub/Sub Push Trigger**")
        st.info("The Deployer Agent will automatically provision a Pub/Sub topic and Push Subscription pointed to Cloud Run.")
        
    if st.button("Generate Templates"):
        from agents import template_agent
        st.session_state.state = template_agent(st.session_state.state)
        st.success("Templates generated successfully! Here is a preview of the dynamic configuration:")
        st.code(st.session_state.state["config_json"], language="json")

elif step == "4. Review & Deploy":
    st.header("Step 4: Human-in-the-Loop Review")
    
    if st.session_state.state.get("config_json"):
        st.subheader("Generated config.json")
        st.code(st.session_state.state["config_json"], language="json")
        
        if st.button("Approve & Deploy via SDK Agent"):
            with st.spinner("SDK Deployment Agent provisioning GCP Resources..."):
                from agents import sdk_deployment_agent
                st.session_state.state = sdk_deployment_agent(st.session_state.state)
                if "Failed" in st.session_state.state["deployment_status"]:
                    st.error(st.session_state.state["deployment_status"])
                else:
                    st.success(st.session_state.state["deployment_status"])
                    
        if "Success" in st.session_state.state.get("deployment_status", ""):
            if st.button("🚀 Trigger Initial Data Load"):
                with st.spinner("Invoking Cloud Run to load data into BigQuery..."):
                    import subprocess
                    import json
                    

                    # 1. Get the URL
                    url_cmd = ["gcloud", "run", "services", "describe", "databricks-sync", "--region", st.session_state.state["region"], "--project", st.session_state.state["project_id"], "--format", "value(status.url)"]
                    url_process = subprocess.run(url_cmd, capture_output=True, text=True)
                    service_url = url_process.stdout.strip()
                    
                    # 2. Get Identity Token
                    token_cmd = ["gcloud", "auth", "print-identity-token"]
                    token_process = subprocess.run(token_cmd, capture_output=True, text=True)
                    token = token_process.stdout.strip()
                    
                    # 3. Invoke via curl
                    curl_cmd = [
                        "curl", "-X", "POST", service_url,
                        "-H", f"Authorization: Bearer {token}",
                        "-H", "Content-Type: application/json",
                        "-d", json.dumps({"schema": st.session_state.state["selected_schema"], "tables": st.session_state.state["selected_tables"], "load_type": st.session_state.state["load_type"]})
                    ]
                    process = subprocess.run(curl_cmd, capture_output=True, text=True)
                    if process.returncode == 0:
                        st.success("Pipeline triggered successfully! Data is loading into BigQuery.")
                        
                        import datetime
                        import time
                        
                        # Wait a few seconds for BQ metadata to update
                        time.sleep(3)
                        
                        schema = st.session_state.state["selected_schema"]
                        table = st.session_state.state["selected_tables"][0] # Assuming single table for now
                        project = st.session_state.state.get('bq_project_id', st.session_state.state.get('project_id', ''))
                        
                        try:
                            bq_cmd = ["bq", "show", "--format=prettyjson", f"{project}:{schema}.{table}"]
                            bq_process = subprocess.run(bq_cmd, capture_output=True, text=True)
                            if bq_process.returncode == 0:
                                bq_data = json.loads(bq_process.stdout)
                                num_rows = bq_data.get("numRows", "0")
                                last_modified_ms = int(bq_data.get("lastModifiedTime", "0"))
                                last_modified = datetime.datetime.fromtimestamp(last_modified_ms / 1000.0, tz=datetime.timezone.utc)
                                st.success(f"""✅ **Data verified in BigQuery!** 

**Table:** `{schema}.{table}`
**Total Rows:** `{num_rows}`
**Last Updated:** `{last_modified.strftime('%Y-%m-%d %H:%M:%S %Z')}`""")
                            else:
                                st.warning(f"Data loaded, but couldn't verify BigQuery timestamp. Error: {bq_process.stderr}")
                        except Exception as e:
                            st.warning(f"Data loaded, but couldn't verify BigQuery timestamp: {e}")
                            
                        st.code(process.stdout)
                    else:
                        st.error(f"Failed to trigger pipeline: {process.stderr}")
    else:
        st.warning("Please generate templates in Step 3 first.")
