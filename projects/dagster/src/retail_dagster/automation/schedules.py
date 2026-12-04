"""Time-based automation: kick off ingestion once a day.

Only ingestion is scheduled. dbt models and the KPI report react to new data
through declarative automation (`AutomationCondition.eager()`), so there is no
second schedule to keep in sync. That is a very Dagster way to think.
"""


import dagster as dg

from retail_dagster.assets.ingestion import INGESTION_GROUP

daily_ingestion_job = dg.define_asset_job(
    name="daily_ingestion",
    selection=dg.AssetSelection.groups(INGESTION_GROUP),
    description="Extract + load every raw dataset for one business day (partitioning is inferred from the assets).",
)

# Runs at 02:00 for the partition that just ended (yesterday).
daily_ingestion_schedule = dg.build_schedule_from_partitioned_job(daily_ingestion_job, hour_of_day=2)
