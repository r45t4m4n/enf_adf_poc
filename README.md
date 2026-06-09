# Databricks job run counts

`databricks_pipeline_counts.py` reports how many Databricks **job runs**
**succeeded** and **failed** across **every Azure Databricks workspace in a
subscription**, optionally scoped to a single calendar month.

## How it works

1. Lists all Databricks workspaces in the subscription via Azure Resource Manager.
2. Exchanges your Azure credential for a Databricks-scoped AAD token.
3. Calls each workspace's Jobs REST API (`/api/2.1/jobs/runs/list`) to enumerate
   completed runs, bucketing each into succeeded / failed / other.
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
# All available runs
python databricks_pipeline_counts.py --subscription-id <SUB_ID>

# A specific calendar month (UTC)
python databricks_pipeline_counts.py --subscription-id <SUB_ID> --month 2026-05

# The last 24 hours, as JSON
python databricks_pipeline_counts.py --subscription-id <SUB_ID> --since-hours 24 --json
```

`--month` and `--since-hours` are mutually exclusive; omit both to count all
available runs.

## Notes

- Success = result state `SUCCESS`; failed = `FAILED`, `TIMEDOUT`, `ERROR`,
  `CANCELED`, or `MAXIMUM_CONCURRENT_RUNS_REACHED`. Any other state is reported
  under "Other".
- `--month` filters by run **start time** (UTC), server-side via the Jobs API's
  `start_time_from` / `start_time_to` parameters.
- Workspaces that error (e.g. no access) are listed individually and do not stop
  the rest of the scan.
