#!/usr/bin/env python3
"""Count successful and failed Databricks pipeline runs across an Azure subscription.

This script discovers every Azure Databricks workspace in a given subscription,
connects to each workspace's REST API, and tallies the outcomes of recent
Delta Live Tables (DLT) "pipeline" updates. Results are aggregated per workspace
and as a subscription-wide total.

Authentication uses azure-identity's DefaultAzureCredential, so it works with an
Azure CLI login (`az login`), a managed identity, or a service principal supplied
via the standard AZURE_* environment variables. The same credential is exchanged
for a Databricks-scoped AAD token to call each workspace's data-plane API, so no
per-workspace personal access tokens are required.

Usage:
    python databricks_pipeline_counts.py --subscription-id <SUB_ID>
    python databricks_pipeline_counts.py --subscription-id <SUB_ID> --since-hours 24 --json

Required packages (see requirements.txt):
    azure-identity
    azure-mgmt-databricks
    azure-mgmt-resource
    requests
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Iterable

import requests
from azure.core.exceptions import HttpResponseError
from azure.identity import DefaultAzureCredential
from azure.mgmt.databricks import AzureDatabricksManagementClient

# The well-known programmatic application ID for the Azure Databricks login
# application. Tokens scoped to this resource authenticate against any workspace's
# data-plane REST API.
DATABRICKS_LOGIN_APP_ID = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"
DATABRICKS_SCOPE = f"{DATABRICKS_LOGIN_APP_ID}/.default"

# DLT pipeline update states, grouped into the buckets we report on.
# See https://docs.databricks.com/api/azure/workspace/pipelines/listupdates
SUCCESS_STATES = {"COMPLETED"}
FAILED_STATES = {"FAILED", "CANCELED"}

LOG = logging.getLogger("databricks_pipeline_counts")


@dataclass
class WorkspaceResult:
    """Aggregated pipeline outcome counts for a single workspace."""

    name: str
    url: str
    succeeded: int = 0
    failed: int = 0
    pipelines: int = 0
    other_states: Counter = field(default_factory=Counter)
    error: str | None = None

    @property
    def total(self) -> int:
        return self.succeeded + self.failed


class DatabricksWorkspaceClient:
    """Thin REST client for a single Azure Databricks workspace."""

    def __init__(self, workspace_url: str, token: str, timeout: int = 30) -> None:
        self.base_url = workspace_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            }
        )

    def _get(self, path: str, params: dict | None = None) -> dict:
        resp = self.session.get(
            f"{self.base_url}{path}", params=params, timeout=self.timeout
        )
        resp.raise_for_status()
        return resp.json()

    def list_pipelines(self) -> Iterable[dict]:
        """Yield every pipeline in the workspace, following pagination."""
        page_token: str | None = None
        while True:
            params = {"max_results": 100}
            if page_token:
                params["page_token"] = page_token
            payload = self._get("/api/2.0/pipelines", params=params)
            yield from payload.get("statuses", [])
            page_token = payload.get("next_page_token")
            if not page_token:
                break

    def list_updates(self, pipeline_id: str, max_results: int = 25) -> list[dict]:
        """Return recent updates for a pipeline, newest first."""
        payload = self._get(
            f"/api/2.0/pipelines/{pipeline_id}/updates",
            params={"max_results": max_results},
        )
        return payload.get("updates", [])


def discover_workspaces(
    credential: DefaultAzureCredential, subscription_id: str
) -> list[tuple[str, str]]:
    """Return (name, https_url) for every Databricks workspace in the subscription."""
    client = AzureDatabricksManagementClient(credential, subscription_id)
    workspaces: list[tuple[str, str]] = []
    for ws in client.workspaces.list_by_subscription():
        url = ws.workspace_url
        if url and not url.startswith("http"):
            url = f"https://{url}"
        if not url:
            LOG.warning("Workspace %s has no workspace_url; skipping", ws.name)
            continue
        workspaces.append((ws.name, url))
    return workspaces


def _update_timestamp(update: dict) -> datetime | None:
    """Best-effort extraction of an update's creation time as an aware datetime."""
    raw = update.get("creation_time")
    if raw is None:
        return None
    # The API returns epoch milliseconds.
    try:
        return datetime.fromtimestamp(int(raw) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None


def count_workspace(
    name: str, url: str, token: str, cutoff: datetime | None
) -> WorkspaceResult:
    """Tally pipeline update outcomes for one workspace."""
    result = WorkspaceResult(name=name, url=url)
    client = DatabricksWorkspaceClient(url, token)
    try:
        for pipeline in client.list_pipelines():
            result.pipelines += 1
            pipeline_id = pipeline.get("pipeline_id")
            if not pipeline_id:
                continue
            for update in client.list_updates(pipeline_id):
                when = _update_timestamp(update)
                if cutoff and when and when < cutoff:
                    continue
                state = (update.get("state") or "UNKNOWN").upper()
                if state in SUCCESS_STATES:
                    result.succeeded += 1
                elif state in FAILED_STATES:
                    result.failed += 1
                else:
                    result.other_states[state] += 1
    except requests.HTTPError as exc:
        result.error = f"HTTP error: {exc}"
        LOG.error("Workspace %s: %s", name, result.error)
    except requests.RequestException as exc:
        result.error = f"Request failed: {exc}"
        LOG.error("Workspace %s: %s", name, result.error)
    return result


def render_text(results: list[WorkspaceResult], cutoff: datetime | None) -> str:
    lines: list[str] = []
    window = (
        f"updates since {cutoff.isoformat()}" if cutoff else "all available updates"
    )
    lines.append(f"Databricks pipeline run counts ({window})")
    lines.append("=" * 60)

    total_success = total_failed = total_pipelines = 0
    for r in sorted(results, key=lambda x: x.name.lower()):
        lines.append(f"\nWorkspace: {r.name}")
        lines.append(f"  URL:       {r.url}")
        if r.error:
            lines.append(f"  ERROR:     {r.error}")
            continue
        lines.append(f"  Pipelines: {r.pipelines}")
        lines.append(f"  Succeeded: {r.succeeded}")
        lines.append(f"  Failed:    {r.failed}")
        if r.other_states:
            other = ", ".join(f"{k}={v}" for k, v in sorted(r.other_states.items()))
            lines.append(f"  Other:     {other}")
        total_success += r.succeeded
        total_failed += r.failed
        total_pipelines += r.pipelines

    lines.append("\n" + "=" * 60)
    lines.append("SUBSCRIPTION TOTAL")
    lines.append(f"  Workspaces: {len(results)}")
    lines.append(f"  Pipelines:  {total_pipelines}")
    lines.append(f"  Succeeded:  {total_success}")
    lines.append(f"  Failed:     {total_failed}")
    return "\n".join(lines)


def render_json(results: list[WorkspaceResult], cutoff: datetime | None) -> str:
    payload = {
        "since": cutoff.isoformat() if cutoff else None,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "totals": {
            "workspaces": len(results),
            "pipelines": sum(r.pipelines for r in results),
            "succeeded": sum(r.succeeded for r in results),
            "failed": sum(r.failed for r in results),
        },
        "workspaces": [
            {
                "name": r.name,
                "url": r.url,
                "pipelines": r.pipelines,
                "succeeded": r.succeeded,
                "failed": r.failed,
                "other_states": dict(r.other_states),
                "error": r.error,
            }
            for r in sorted(results, key=lambda x: x.name.lower())
        ],
    }
    return json.dumps(payload, indent=2)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Count successful and failed Databricks pipeline (Delta Live Tables) "
            "runs across all workspaces in an Azure subscription."
        )
    )
    parser.add_argument(
        "--subscription-id",
        required=True,
        help="Azure subscription ID to scan for Databricks workspaces.",
    )
    parser.add_argument(
        "--since-hours",
        type=float,
        default=None,
        help=(
            "Only count pipeline updates from the last N hours. "
            "Defaults to all available updates."
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit results as JSON instead of a text summary.",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Enable verbose (DEBUG) logging.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(message)s",
    )

    cutoff: datetime | None = None
    if args.since_hours is not None:
        cutoff = datetime.now(timezone.utc) - timedelta(hours=args.since_hours)

    credential = DefaultAzureCredential()

    LOG.info("Discovering Databricks workspaces in subscription %s", args.subscription_id)
    try:
        workspaces = discover_workspaces(credential, args.subscription_id)
    except HttpResponseError as exc:
        LOG.error("Failed to list workspaces: %s", exc.message or exc)
        return 1

    if not workspaces:
        LOG.warning("No Databricks workspaces found in the subscription.")
        print(render_text([], cutoff) if not args.json else render_json([], cutoff))
        return 0

    LOG.info("Found %d workspace(s)", len(workspaces))

    # One Databricks-scoped AAD token works against every workspace in the tenant.
    token = credential.get_token(DATABRICKS_SCOPE).token

    results: list[WorkspaceResult] = []
    for name, url in workspaces:
        LOG.info("Scanning workspace %s (%s)", name, url)
        results.append(count_workspace(name, url, token, cutoff))

    output = render_json(results, cutoff) if args.json else render_text(results, cutoff)
    print(output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
