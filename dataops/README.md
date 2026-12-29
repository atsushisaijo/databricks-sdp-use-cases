# Run the source simulator

## Local generation

Python 3.10+; no packages or Databricks credentials required. Run from the repository root:

```shell
python -m dataops.generate_order_events
python -m dataops.generate_order_events --output-dir sample_data
python -m dataops.generate_order_events --mode volume --num-orders 1000 --seed 42 --duplicate-ratio 0.05 --out-of-order-ratio 0.10 --wave-size 500 --output-dir volume_preview
python -m unittest discover -s tests -v
```

Preview prints every event as CSV without contacting Databricks. `--output-dir`
writes both events and expected results locally. Checked-in fixtures are the demo:
34 deliveries, 33 distinct business events, 8 orders and 8 waves. All market names
and prices are synthetic. Demo values are fixed; the random seed controls volume mode.

## Manual serverless Job

The existing bundle includes `resources/order_events_dataops.job.yml`. After
reviewing it, deploy and trigger it from the repository root:

```shell
databricks bundle validate --strict --target dev --profile free-edition
databricks bundle deploy --target dev --profile free-edition
databricks bundle run order_events_dataops --target dev --profile free-edition
```

Alternatively open **Jobs & Pipelines**, find `energy_trading_dataops` (development
mode adds a user prefix), and click **Run now**. Default operation `append_next`
initializes missing schema/table and appends exactly one pending wave. Repeated
manual runs advance waves 1–8; further runs report completion without appending.
No downstream pipeline is run automatically.

The daily **09:00 UTC** schedule is **PAUSED**, so deployment cannot start timed
ingestion. To enable timed runs later, deliberately change its cron and pause
status and redeploy. Development mode also pauses triggers by default; configure
that mode deliberately before enabling automatic runs. The paused schedule does
not prevent manual runs.

Use **Run now with different parameters** to select:

| Parameter | Default | Purpose |
|---|---|---|
| operation | append_next | preview, initialize, append_next, append_wave, replay, inspect |
| catalog / schema | workspace / energy_trading | Existing catalog and synthetic schema |
| mode | demo | demo or volume |
| arrival_batch_id | 1 | Selected wave for append_wave |
| num_orders / seed | 1000 / 42 | Volume generation |
| duplicate_ratio / out_of_order_ratio | 0.05 / 0.10 | Volume anomaly ratios |
| wave_size | 500 | Maximum volume deliveries per wave |

`repo_root` is supplied automatically as `${workspace.file_path}` by the bundle.
Job catalog/schema defaults can be changed through bundle variables, for example
`--var catalog=workspace,schema=energy_demo`. The Job uses Serverless, one task,
one concurrent run, no automatic task retries, and a 30-minute task timeout.
Do not run a separate notebook writer against the same table concurrently.
Runs are not exactly-once requests: after a commit, retry/repair or another Run now
can advance another wave (`append_next`) or redeliver (`append_wave` / `replay`).
Inspect run output before retrying an ambiguous failure. Reset is not exposed as a
Job parameter. Deployment and execution require your deliberate action; no remote
deployment or data write is performed by editing these files.

## Interactive serverless notebook

1. Import/clone this repository into your personal Free Edition workspace, keeping
   `dataops/` together. Open `dataops/order_events_demo.py` as a Databricks notebook
   and select **Serverless**. The first line identifies the `.py` file as a notebook.
2. Set the `repo_root` widget to the absolute workspace repository path
   (for example `/Workspace/Users/you@example.com/databricks-sdp-use-cases`).
   This avoids reliance on the serverless current working directory.
3. Keep `operation=preview` and **Run all** to preview without writes. Use the
   `catalog` and `schema` widgets to configure the destination. An alternate catalog
   must already exist. Widgets and bundle variables use the defaults in `dataops/config.py`.
4. Set `operation=initialize` and **Run all**. This executes the schema DDL below and creates
   an explicit-schema Unity Catalog managed Delta table, without `LOCATION`.
5. Set `operation=append_next` and **Run all**, then use `operation=inspect` to inspect.
   Repeat manually as needed.
   Each wave is a separate append transaction. `append_wave(spark, events, 4, CATALOG,
   SCHEMA)` explicitly selects wave 4. Nothing runs continuously.

```sql
CREATE SCHEMA IF NOT EXISTS workspace.energy_trading
COMMENT 'Synthetic energy trading datasets for data engineering demonstrations';
```

`initialize()` is safe to repeat and verifies existing table types and the dataset
marker. It does not repair or adopt an unrelated existing table. All table access
uses three-level names. No catalog, Silver table, Gold table, cluster, volume,
mount, broker or pipeline is created. The caller needs `USE CATALOG`, `CREATE SCHEMA`
(initially), `USE SCHEMA`, `CREATE TABLE`, and applicable table read/write privileges.
The approved remote demonstration is recorded in the
[validation report](../docs/remote_validation_2026_12_27.md).

`append_next_wave()` resumes after the maximum stored arrival ID. Use a single
writer, append waves in order, and keep the mode/seed/configuration unchanged for
the entire demonstration. If you skip waves using `append_wave()`, append the missing
ones explicitly; the resume helper does not fill earlier gaps. Repeated explicit
appends and `replay()` deliberately redeliver data, so they are not idempotent.
Changing generator configurations requires an explicitly reset source and separately
reset downstream state, or an isolated schema and a fresh downstream checkpoint.

Optional finite replay (occupies foreground compute for the whole interval):

```python
from dataops.seed_order_events import replay
replay(spark, events, interval_seconds=0, catalog=CATALOG, schema=SCHEMA)
```

Prefer manual waves and interval zero to minimize compute. Preview timestamps are
fixed UTC simulator timestamps. Appends replace `ingestion_timestamp` with actual
UTC write time; other business fields remain unchanged.

Inspect (replace catalog/schema together if configured differently):

```sql
SELECT * FROM workspace.energy_trading.bronze_order_events
ORDER BY arrival_batch_id, ingestion_timestamp, order_id, event_sequence;
```

## Silver streaming demonstration

The triggered Silver pipeline is now implemented. Follow the
[previous-status demo guide](../docs/order_transitions_demo.md) for deployment,
normal updates and comparison with accepted fixture records. This DataOps utility
continues to create and append only the Bronze source.

The append-only source supports:

```python
source_table = f"{CATALOG}.{SCHEMA}.bronze_order_events"
df = spark.readStream.table(source_table)
```

After appending wave 1, run one **triggered** downstream pipeline update. Append
wave 2 and run another update, retaining the same pipeline identity, checkpoints
and state stores. Repeat through wave 8. Do not full-refresh between updates.
An ingestion wave is simulator metadata: one Delta commit need not become one
Spark micro-batch, and the engine does not preserve row order within a wave.
The expected-results fixture defines its own per-wave business-sequence ordering;
the future state processor must specify equivalent ordering to reproduce every
intermediate result. Different waves can coalesce in one micro-batch if appended
before the same update, changing which events are considered stale. See the Silver
guide for the controlled one-wave/one-update procedure and boundary limitations.

## Explicit reset

Open [`reset_bronze_order_events.py`](reset_bronze_order_events.py) as a Databricks
notebook on Serverless. It resets **Bronze only** using the existing guarded utility.
Run the setup cell, set `repo_root` to your absolute repository/bundle `files` path,
and set `catalog` / `schema` if needed. Enter
`RESET workspace.energy_trading.bronze_order_events` in the `confirmation` widget
(adjusting the table name for your configuration), then run the reset cell.
An empty confirmation stops the notebook without deleting data. The notebook
verifies that the source contains zero rows afterward. No reset Job is created.

The notebook is uploaded by bundle deployment, but deployment does not execute it.
Keep DataOps and Pipeline idle while resetting. Silver output and downstream state
are intentionally unchanged; separately full-refresh the Pipeline before restarting
the complete demonstration.

Run only when deliberately starting over:

```python
from dataops.seed_order_events import reset
reset(spark, confirmation=f"RESET {SOURCE_TABLE}", catalog=CATALOG, schema=SCHEMA)
```

This verifies the managed Delta table contract and synthetic marker and deletes
rows only from the configured `bronze_order_events`. It never drops a schema or
table. No reset happens during initialization, append or replay. It **does not reset
downstream checkpoints or state stores**. Delete commits also break the normal
append-only streaming contract; plan a separate explicit downstream reset/full
refresh before restarting the demo. Do not use `skipChangeCommits` to simulate a reset.

## Free Edition compatibility and limits

Documentation checked on 2026-12-27. Demo-mode workspace execution was verified on
the same date; see the remote validation report. Volume mode remains locally tested.
The utility uses standard Python, Spark Connect-compatible DataFrames and SQL,
UTC sessions, and native managed Delta writes. No external dependencies or network
access are needed at execution time.

- Free Edition offers only serverless compute, with limited size/usage and a fair-use
  quota that can pause compute until it resets. Manual small waves keep this demo light.
- Outbound internet is restricted; external storage configurations and classic
  compute are unnecessary here. Free Edition is restricted to non-commercial use.
- Free Edition limits active pipelines per type. The source utility runs independently
  of the Silver pipeline. The row-based `transformWithState()` runtime requirements
  and remaining remote checks are documented in the Silver demonstration guide.
- Serverless notebooks/jobs support `AvailableNow` and deprecated `Once` streaming
  triggers, but not processing-time or continuous triggers. Any later notebook
  streaming writer must explicitly select a supported trigger. Lakeflow pipeline
  processing modes have separate rules; prefer triggered updates for this demo.
- Volume mode is an in-memory local generator, not a distributed benchmark. The
  default 1,000 orders is small; avoid very large order counts on limited compute.
- Local unit tests validate generation and ingestion orchestration, not Databricks
  authorization, Spark execution, Delta commits or managed-storage availability.

References:

- [Databricks Agent Skills](https://github.com/databricks/databricks-agent-skills):
  `databricks-core`, `databricks-pipelines`, `databricks-synthetic-data-gen`,
  `databricks-jobs` and `databricks-dabs` consulted.
- [Serverless Jobs](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs)
- [Bundle task configuration](https://docs.databricks.com/aws/en/dev-tools/bundles/job-task-types)
- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Serverless compute limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations)
- [Unity Catalog managed tables](https://docs.databricks.com/aws/en/tables/managed)
