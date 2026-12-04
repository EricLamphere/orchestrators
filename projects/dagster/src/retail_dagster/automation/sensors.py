"""Event-based automation: react to things happening, not to the clock."""


from datetime import UTC, datetime

import dagster as dg
from retail_pipeline.config import Settings

ALERTS_FILE = "alerts.log"


def _one_line(text: str | None) -> str:
    return " ".join((text or "").split())


@dg.run_failure_sensor(default_status=dg.DefaultSensorStatus.RUNNING)
def alert_on_run_failure(context: dg.RunFailureSensorContext) -> None:
    """Stand-in for a Slack/PagerDuty alert: append failures to data/alerts.log."""
    settings = Settings.from_env().ensure_dirs()
    message = (
        f"{datetime.now(UTC).isoformat()} job={context.dagster_run.job_name} "
        f"run_id={context.dagster_run.run_id} error={_one_line(context.failure_event.message)}\n"
    )
    with (settings.data_dir / ALERTS_FILE).open("a") as fh:
        fh.write(message)
    context.log.error("Run failed, alert written: %s", message.strip())



# Evaluates every asset's `automation_condition` (e.g. eager() on the dbt
# models) every 30s and launches runs for whatever needs updating. Dagster
# creates a default one of these, but it starts STOPPED; declaring our own lets
# it start RUNNING so the demo "just works".
automation_sensor = dg.AutomationConditionSensorDefinition(
    name="retail_automation",
    target=dg.AssetSelection.all(),
    default_status=dg.DefaultSensorStatus.RUNNING,
    minimum_interval_seconds=30,
)
