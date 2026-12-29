# Synthetic energy trading order events

A small, entirely synthetic Delta source for a future stateful Lakeflow demo.
DataOps creates `workspace.energy_trading.bronze_order_events`. A triggered Lakeflow
pipeline derives `workspace.energy_trading.silver_order_transitions` with the
previous accepted order status. Gold remains reserved for later work.

See the [stateful pipeline demonstration](docs/order_transitions_demo.md) for the
single-file `transformWithState()` implementation and manual pipeline updates.
The approved Free Edition execution is recorded in the
[remote validation report](docs/remote_validation_2026_12_27.md).

See [execution instructions](dataops/README.md), the
[event contract](docs/order_events_contract.md), and the
[Databricks source notebook](dataops/order_events_demo.py).

Local preview and checks (Python standard library only):

```shell
python -m dataops.generate_order_events
python -m unittest discover -s tests -v
```

Deploy the notebook and supporting files to the Free Edition workspace:

```shell
databricks bundle validate --strict --target dev --profile free-edition
databricks bundle deploy --target dev --profile free-edition
```

The bundle creates the existing `order_events_dataops` Serverless Job, the triggered
`order_transitions` Pipeline, and uploads their Python sources. The DataOps Job's
daily 09:00 UTC schedule is **paused**; use **Run now** to
initialize if needed and append one wave. Deployment does not execute the Job or create tables.

```shell
databricks bundle run order_events_dataops --target dev --profile free-edition
```

See [Job parameters and scheduling](dataops/README.md#manual-serverless-job).
