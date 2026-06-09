#!/usr/bin/env python3
"""Count successful and failed Databricks job runs across an Azure subscription.

This script discovers every Azure Databricks workspace in a given subscription,
connects to each workspace's REST API, and tallies the outcomes of recent
Databricks Jobs runs (i.e. job/pipeline executions). Results are aggregated per
workspace and as a subscription-wide total.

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

# Job run terminal result states, grouped into the buckets we report on.
# See https://docs.databricks.com/api/azure/workspace/jobs/listruns
SUCCESS_STATES = {"SUCCESS"}
FAILED_STATES = {"FAILED", "TIMEDOUT", "ERROR", "CANCELED", "MAXIMUM_CONCURRENT_RUNS_REACHED"}

LOG = logging.getLogger("databricks_job_run_counts")


@dataclass
class WorkspaceResult:
    """Aggregated job-run outcome counts for a single workspace."""

    name: str
    url: str
    succeeded: int = 0
    failed: int = 0
    runs: int = 0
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

    def list_runs(
        self,
        start_time_from_ms: int | None = None,
        start_time_to_ms: int | None = None,
        completed_only: bool = True,
    ) -> Iterable[dict]:
        """Yield job runs in the workspace, following pagination.

        Args:
            start_time_from_ms: If set, only runs that started at or after this
                epoch-millisecond timestamp are returned (server-side filter).
            start_time_to_ms: If set, only runs that started at or before this
                epoch-millisecond timestamp are returned (server-side filter).
            completed_only: If True, ask the API for terminated/completed runs only.
        """
        page_token: str | None = None
        while True:
            params: dict = {
                "limit": 25,
                "expand_tasks": "false",
                "completed_only": "true" if completed_only else "false",
            }
            if start_time_from_ms is not None:
                params["start_time_from"] = start_time_from_ms
            if start_time_to_ms is not None:
                params["start_time_to"] = start_time_to_ms
            if page_token:
                params["page_token"] = page_token
            payload = self._get("/api/2.1/jobs/runs/list", params=params)
            yield from payload.get("runs", [])
            page_token = payload.get("next_page_token")
            if not page_token:
                break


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


def _run_result_state(run: dict) -> str:
    """Extract a run's terminal result state across API response shapes.

    Newer responses expose `status.termination_details.code`; older ones expose
    `state.result_state`. Falls back to the lifecycle state when neither is set.
    """
    status = run.get("status") or {}
    termination = status.get("termination_details") or {}
    if termination.get("code"):
        return str(termination["code"]).upper()

    state = run.get("state") or {}
    if state.get("result_state"):
        return str(state["result_state"]).upper()
    if state.get("life_cycle_state"):
        return str(state["life_cycle_state"]).upper()
    return "UNKNOWN"


def count_workspace(
    name: str,
    url: str,
    token: str,
    start_time_from_ms: int | None,
    start_time_to_ms: int | None,
) -> WorkspaceResult:
    """Tally job-run outcomes for one workspace."""
    result = WorkspaceResult(name=name, url=url)
    client = DatabricksWorkspaceClient(url, token)
    try:
        for run in client.list_runs(
            start_time_from_ms=start_time_from_ms,
            start_time_to_ms=start_time_to_ms,
        ):
            result.runs += 1
            state = _run_result_state(run)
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


@dataclass
class TimeWindow:
    """An optional [start, end) time filter for job runs."""

    start: datetime | None = None
    end: datetime | None = None
    label: str = "all available runs"

    @property
    def start_ms(self) -> int | None:
        return int(self.start.timestamp() * 1000) if self.start else None

    @property
    def end_ms(self) -> int | None:
        return int(self.end.timestamp() * 1000) if self.end else None


def month_window(month: str) -> TimeWindow:
    """Build a TimeWindow spanning a calendar month given as 'YYYY-MM' (UTC)."""
    try:
        start = datetime.strptime(month, "%Y-%m").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ValueError(
            f"Invalid --month {month!r}; expected format YYYY-MM (e.g. 2026-05)."
        ) from exc
    # First day of the following month.
    if start.month == 12:
        end = start.replace(year=start.year + 1, month=1)
    else:
        end = start.replace(month=start.month + 1)
    return TimeWindow(start=start, end=end, label=f"runs in {start.strftime('%Y-%m')}")


def render_text(results: list[WorkspaceResult], window: TimeWindow) -> str:
    lines: list[str] = []
    lines.append(f"Databricks job run counts ({window.label})")
    lines.append("=" * 60)

    total_success = total_failed = total_runs = 0
    for r in sorted(results, key=lambda x: x.name.lower()):
        lines.append(f"\nWorkspace: {r.name}")
        lines.append(f"  URL:       {r.url}")
        if r.error:
            lines.append(f"  ERROR:     {r.error}")
            continue
        lines.append(f"  Runs:      {r.runs}")
        lines.append(f"  Succeeded: {r.succeeded}")
        lines.append(f"  Failed:    {r.failed}")
        if r.other_states:
            other = ", ".join(f"{k}={v}" for k, v in sorted(r.other_states.items()))
            lines.append(f"  Other:     {other}")
        total_success += r.succeeded
        total_failed += r.failed
        total_runs += r.runs

    lines.append("\n" + "=" * 60)
    lines.append("SUBSCRIPTION TOTAL")
    lines.append(f"  Workspaces: {len(results)}")
    lines.append(f"  Runs:       {total_runs}")
    lines.append(f"  Succeeded:  {total_success}")
    lines.append(f"  Failed:     {total_failed}")
    return "\n".join(lines)


def render_json(results: list[WorkspaceResult], window: TimeWindow) -> str:
    payload = {
        "window": {
            "label": window.label,
            "start": window.start.isoformat() if window.start else None,
            "end": window.end.isoformat() if window.end else None,
        },
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "totals": {
            "workspaces": len(results),
            "runs": sum(r.runs for r in results),
            "succeeded": sum(r.succeeded for r in results),
            "failed": sum(r.failed for r in results),
        },
        "workspaces": [
            {
                "name": r.name,
                "url": r.url,
                "runs": r.runs,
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
            "Count successful and failed Databricks job runs across all "
            "workspaces in an Azure subscription."
        )
    )
    parser.add_argument(
        "--subscription-id",
        required=True,
        help="Azure subscription ID to scan for Databricks workspaces.",
    )
    window = parser.add_mutually_exclusive_group()
    window.add_argument(
        "--month",
        default=None,
        metavar="YYYY-MM",
        help="Report on job runs started in this calendar month (UTC), e.g. 2026-05.",
    )
    window.add_argument(
        "--since-hours",
        type=float,
        default=None,
        help=(
            "Only count job runs started in the last N hours. "
            "Defaults to all available runs."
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

    if args.month is not None:
        try:
            window = month_window(args.month)
        except ValueError as exc:
            LOG.error("%s", exc)
            return 2
    elif args.since_hours is not None:
        start = datetime.now(timezone.utc) - timedelta(hours=args.since_hours)
        window = TimeWindow(start=start, label=f"runs since {start.isoformat()}")
    else:
        window = TimeWindow()

    credential = DefaultAzureCredential()

    LOG.info("Discovering Databricks workspaces in subscription %s", args.subscription_id)
    try:
        workspaces = discover_workspaces(credential, args.subscription_id)
    except HttpResponseError as exc:
        LOG.error("Failed to list workspaces: %s", exc.message or exc)
        return 1

    if not workspaces:
        LOG.warning("No Databricks workspaces found in the subscription.")
        print(render_json([], window) if args.json else render_text([], window))
        return 0

    LOG.info("Found %d workspace(s)", len(workspaces))

    # One Databricks-scoped AAD token works against every workspace in the tenant.
    token = credential.get_token(DATABRICKS_SCOPE).token

    results: list[WorkspaceResult] = []
    for name, url in workspaces:
        LOG.info("Scanning workspace %s (%s)", name, url)
        results.append(
            count_workspace(name, url, token, window.start_ms, window.end_ms)
        )

    output = render_json(results, window) if args.json else render_text(results, window)
    print(output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
