# Orchestration concepts (tool-agnostic)

An **orchestrator** decides *when* work runs, *in what order*, *what happens when
it fails*, and *keeps a record* of all of it. It does not do the work itself:
the work is your Python, SQL or dbt. In this repo, the work lives in
`shared/` and is identical for all three tools. Only the orchestration differs.

If you could replace the orchestrator with `cron` + a bash script, you'd lose:

| Capability | Cron + script | Orchestrator |
|---|---|---|
| Dependencies ("B after A succeeds") | manual `&&` chains | declared graph |
| Retries with backoff | hand-rolled | one setting |
| History: what ran, when, how long, logs | log files, maybe | searchable UI |
| Re-running a past day (backfill) | edit dates, run by hand | built in |
| Running when *data arrives*, not at a time | polling scripts | sensors / triggers |
| Alerts on failure | maybe an email | hooks / sensors |
| Parallelism + limits on shared resources | painful | pools / concurrency limits |

## Vocabulary

**DAG (directed acyclic graph).** Steps plus arrows meaning "runs before",
with no cycles. Every orchestrator builds one. Airflow calls the whole pipeline
a *DAG*; Prefect calls it a *flow*; Dagster builds the graph from *assets*.

**Task / op / step.** One unit of work in the graph. Prefect and Airflow say
*task*. Dagster's units are *assets* (computed by *ops* underneath).

**Run.** One execution of the pipeline (Airflow: *DAG run*; Prefect: *flow run*;
Dagster: *run*). Each step within it has its own state (success, failed,
retrying, skipped…).

**Task-centric vs asset-centric.** A task-centric tool (Airflow, Prefect) models
*actions*: "extract, then load, then transform". An asset-centric tool (Dagster)
models *things that should exist*: "this table, derived from that table". Both
build the same graph. The difference is what the UI and APIs put first, and
that shapes how you think about freshness, lineage and re-materialization.

**Schedule.** Run on a clock (cron). **Sensor / trigger.** Run when something
happens: a file lands, another pipeline finishes, an asset updates.
**Event-driven** and **data-aware** scheduling are variations on sensors.

**Idempotency.** Running a step twice with the same inputs leaves the same
result as running it once. This is *the* property that makes retries and
backfills safe. Here, the generator is deterministic per date and the loader
deletes a day's rows before inserting them (see
`shared/src/retail_pipeline/warehouse.py`), so re-running any day is harmless.

**Partition.** A slice of an asset or pipeline, usually by time ("the
2026-11-15 slice of `raw_sales`"). Partitioning lets you process, re-process
and track each slice independently.

**Backfill.** Running the pipeline for past partitions: new pipeline, missed
days, or a bug fix that needs re-processing. Airflow's `catchup` does this
automatically; Dagster and Prefect have explicit backfill features.

**Logical date / data interval.** The period a run is *about*, which differs
from when it *actually runs*. A daily run for 2026-11-15 typically starts
just after midnight on 11-16, once the day's data is complete. Mixing these up
is the #1 Airflow beginner bug (see [airflow.md](airflow.md#logical-dates-and-data-intervals)).

**Retries & backoff.** Automatically re-attempt a failed step, waiting longer
each time (exponential backoff), sometimes with random jitter so many retries
don't all fire at once.

**Concurrency limits.** Cap how many things touch a shared resource at once.
DuckDB allows one writer process, so each project uses a 1-slot limit:
Airflow *pools*, Prefect *global concurrency limits*, Dagster *pools*.

**Lineage.** Which data came from which. Asset-centric tools show it natively;
task-centric tools approximate it (Airflow assets, Prefect assets/events,
OpenLineage).

**Data quality checks.** Assertions about data (no null keys, row counts > 0).
They can *block* downstream steps (Dagster blocking asset checks, raising in a
task) or just warn.

**Control plane vs data plane.** The *control plane* (scheduler, UI, metadata
DB) decides and records. The *data plane* (workers/executors) runs your code.
Paid offerings (Dagster+, Prefect Cloud, Astronomer/MWAA/Composer) host the
control plane for you; your code can still run on your own machines.

**Executor / worker / work pool.** The machinery that actually runs your code:
in-process, in subprocesses, on Kubernetes, etc. Locally, all three projects
run code as subprocesses on your laptop.

## How the three tools frame the same problem

> "Load yesterday's sales, transform them with dbt, and email a report."

- **Airflow:** "a DAG scheduled `@daily` with tasks `load >> dbt >> report`;
  each run processes one data interval."
- **Prefect:** "a Python function decorated with `@flow` that calls `@task`
  functions; a deployment runs it on a cron or when an event fires."
- **Dagster:** "assets `raw_sales → dbt models → kpi_report`; ingest daily
  partitions on a schedule and let downstream assets update automatically when
  their inputs change."

Keep these three framings in mind as you read the tool guides.
