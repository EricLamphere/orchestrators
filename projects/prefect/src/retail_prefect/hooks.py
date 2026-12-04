"""State-change hooks: Prefect calls these when a flow run fails."""

from __future__ import annotations

from datetime import UTC, datetime

from prefect import Flow
from prefect.client.schemas.objects import FlowRun, State
from prefect.logging import get_logger

from retail_prefect.common import settings

ALERTS_FILE = "alerts.log"


def write_failure_alert(flow: Flow, flow_run: FlowRun, state: State) -> None:
    """Stand-in for a Slack/PagerDuty notification: append to data/alerts.log."""
    line = f"{datetime.now(UTC).isoformat()} flow={flow.name} run={flow_run.name} state={state.name} message={' '.join((state.message or '').split())}\n"
    with (settings().data_dir / ALERTS_FILE).open("a") as fh:
        fh.write(line)
    get_logger("retail_prefect.hooks").error("Flow run failed, alert written: %s", line.strip())
