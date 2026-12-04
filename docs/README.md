# Docs

## Suggested reading order

1. **[concepts.md](concepts.md)**: what an orchestrator is, plus the vocabulary all three
   tools share (DAGs, idempotency, partitions, backfills, sensors…). Read this first
   if any of those words are fuzzy.
2. **[architecture.md](architecture.md)**: what the shared pipeline does, where data
   lives, and why each project has its own DuckDB file.
3. One tool guide, then its project. Recommended order:
   - **[dagster.md](dagster.md)**: fits dbt most naturally and has the richest UI for data assets.
   - **[prefect.md](prefect.md)**: the least ceremony; mostly plain Python.
   - **[airflow.md](airflow.md)**: the industry standard, with the most concepts and setup.
4. **[comparison.md](comparison.md)**: the same pipeline mapped across the three tools,
   concept by concept, plus guidance on choosing one.
5. **[exercises.md](exercises.md)**: graded tinkering ideas for each project.
6. **[troubleshooting.md](troubleshooting.md)**: ports, DuckDB locks, macOS quirks, resets.

## Each tool guide covers

- What the tool is and the mental model behind it
- What it's best at compared with the other two, and where it's weaker
- Core concepts, with pointers into this repo's code
- How setup works here (`task start` / `task stop`, venvs, env vars)
- A guided tour: running, backfilling and debugging the pipeline
- How to extend it: new datasets, new steps, schedules, sensors, alerts
- Testing
- Free vs paid offerings, and where to learn more
