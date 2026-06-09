# Databricks pipeline counts

`databricks_pipeline_counts.py` reports how many Databricks pipeline (Delta Live
Tables) runs **succeeded** and **failed** across **every Azure Databricks
workspace in a subscription**.

## How it works

1. Lists all Databricks workspaces in the subscription via Azure Resource Manager.
2. Exchanges your Azure credential for a Databricks-scoped AAD token.
3. Calls each workspace's REST API to enumerate pipelines and their recent
   updates, bucketing each update into succeeded / failed / other.
4. Prints per-workspace counts plus a subscription-wide total.

## Setup

```bash
pip install -r requirements.txt
az login   # or set AZURE_CLIENT_ID / AZURE_TENANT_ID / AZURE_CLIENT_SECRET
```

The identity you authenticate with needs:
- **Reader** (or higher) on the subscription to list workspaces.
- Workspace access (e.g. **CAN VIEW** on the pipelines) in each Databricks workspace.

## Usage

```bash
# All available pipeline updates
python databricks_pipeline_counts.py --subscription-id <SUB_ID>

# Only the last 24 hours, as JSON
python databricks_pipeline_counts.py --subscription-id <SUB_ID> --since-hours 24 --json
```

## Notes

- "Pipelines" here means Delta Live Tables pipelines. Success = `COMPLETED`;
  failed = `FAILED` or `CANCELED`. Any other state is reported under "Other".
- Workspaces that error (e.g. no access) are listed individually and do not stop
  the rest of the scan.
