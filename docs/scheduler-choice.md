# Which scheduler and transformation layer should a small team pick?

**My answer: dbt for the transformations, Dagster to run them.** The stream consumer stays outside both.

## What the job looks like

Building this repository showed me what the scheduler has to deal with:

1. **Old days reopen.** Events arrive after the day has closed. The scheduler has to know which hours and days are complete, provisional or damaged.
2. **Backfills are normal work.** A fixed bug means rebuilding a range of days without touching the rest.
3. **A failed check has to stop the numbers.** If the hourly table disagrees with the raw events, customers should keep seeing the last good version.
4. **The consumer never finishes.** It is a service. It belongs next to the other services, with their deploys and alerts.

## Why these two

| | Old days and backfills | Checks that block | Cost to a small team |
|---|---|---|---|
| **Dagster + dbt** | Days are partitions. Status and backfills are built in and visible. | Asset checks can block what depends on them. dbt tests load as checks. | One more service to run, and Python to learn. |
| **Airflow + dbt** | Backfills are by run date. Which data is complete is yours to track. | Possible, wired by hand. | The most known by new hires. The most to operate. |
| **SQLMesh** | The best interval tracking of the group. | Audits block by default. | It replaces dbt too. Smaller community, and it only schedules its own models. |
| **Temporal** | Yours to build. | Yours to build. | Excellent for long workflows. It has no idea what a table is. |
| **A few hundred lines of Go** | Yours to build. | Yours to build. | Cheap in month one. By month six it needs run history, retries, backfills and a screen. |

dbt stays because the logic is SQL that analytics and account teams can read, test and change. That matters more than which tool starts it.

## What would change my mind

- **Fewer than about five jobs:** a Kubernetes CronJob running `dbt build` is enough. Start there and add Dagster at the first painful backfill.
- **Airflow already runs well somewhere in the company:** use it. A second scheduler costs more than its better backfills save.
- **Reports must be seconds old:** no scheduler helps. That part belongs in ClickHouse, on tables that stay correct when an event repeats.

## What this repository does

`src/transform.py` runs dbt directly, the CronJob version. The models already take a day range (`backfill_from`, `backfill_to`), which is what a Dagster daily partition would pass in.
