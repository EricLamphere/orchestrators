"""One partition per business day, starting at RETAIL_START_DATE."""


import dagster as dg
from retail_pipeline.config import Settings

START_DATE = Settings.from_env().start_date

daily_partitions = dg.DailyPartitionsDefinition(start_date=START_DATE.isoformat())
