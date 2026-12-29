# Previous order status with transformWithState

The single pipeline file is
[`src/transformations/silver_order_transitions.py`](../src/transformations/silver_order_transitions.py).
It reads the existing Bronze Delta table and publishes only
`workspace.energy_trading.silver_order_transitions`. Bronze generation, fixtures,
and the existing DataOps Job are unchanged. No new Job or Gold processing is added.

## Processing contract

`OrderStatusProcessor` uses one Spark `ValueState` per `order_id`, containing
`last_status STRING` and `last_event_sequence LONG`. In each call it reads that
state, sorts the key's rows by sequence, skips sequences at or below the last
accepted one, emits each new event with its previous status, and updates state.
The first previous status is SQL NULL. All 13 output fields have an explicit
schema; timestamp, long and decimal types match Bronze. Output mode is Append.

`previous_status` means the previous **accepted operational** status, not an
event-time historical predecessor. Repeated partial fills are valid distinct
transitions. Sequence gaps are allowed: an Accepted order can be observed next
as Filled if its partial fill is delayed. A later old event cannot regress it.
This assumes unique, increasing business sequences within each order; conflicting
payloads with the same sequence are outside this demo's contract. This is not a
complete lifecycle validation engine or event-ID deduplication implementation.

Terminal states remain stored, so late/duplicate events cannot recreate an order.
State retention is deliberately unbounded for the small demo. There are no timers,
TTL, watermarks, event-time buffers, corrections, custom checkpoints or Pandas
conversions. Per-key sorting materializes that key's current micro-batch rows in
Python memory; this is suitable for the small educational dataset, not a hot-key
production design.

## Compatibility

Checked against official documentation on 2026-12-27:

- [Databricks stateful applications](https://docs.databricks.com/aws/en/stateful-applications/)
  documents the row-based Python API and use within Lakeflow pipelines. Serverless
  requires environment version 4 or above. The implementation uses
  `StatefulProcessor`, `StatefulProcessorHandle`, `getValueState`, and tuple-based
  `exists`/`get`/`update` without an in-memory substitute for the Spark state store.
- [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations):
  only serverless compute, fair-use quotas and a limit on active pipelines per type.
- Pipeline runtimes are managed by Databricks. The bundle chooses PREVIEW for this
  feature demonstration, not a notebook environment version or classic runtime.
  Schema validation does not establish that the account's actual pipeline runtime
  exposes the row-based API. Check the first pipeline validation/update before
  recording; an unsupported runtime must be reported, not silently switched to Pandas.
  The row-based API and cross-update state persistence were successfully verified in
  this Free Edition workspace on 2026-12-27; see the
  [remote validation report](remote_validation_2026_12_27.md). Recheck compatibility
  if the managed runtime or channel changes. Recovery after an injected executor
  failure is outside the verified demonstration.

The pipeline uses `pyspark.pipelines`, Serverless, triggered execution, UTC and
Unity Catalog managed storage. Databricks manages checkpoints and the state-store
provider. No cluster, external location, DBFS path or checkpoint configuration is
introduced. Agent Skills consulted: `databricks-core`, `databricks-pipelines`,
`databricks-spark-structured-streaming`, and `databricks-dabs` from
[Databricks Agent Skills](https://github.com/databricks/databricks-agent-skills).

## Deployment and demonstration

Commands below change the remote workspace when executed. The initial deployment
and demonstration were executed with explicit approval; results and run links are
recorded in the [remote validation report](remote_validation_2026_12_27.md).

```shell
databricks bundle validate --strict --target dev --profile free-edition
databricks bundle deploy --target dev --profile free-edition
```

The existing bundle now includes `resources/order_transitions.pipeline.yml`.
Catalog/schema reuse `${var.catalog}` and `${var.schema}`; use the same overrides
for DataOps and Silver. The catalog and Bronze table must already exist before
running Silver. The run identity needs SELECT on Bronze, USE CATALOG/SCHEMA and
CREATE TABLE in the destination. Deployment adds the pipeline to the existing
bundle; it does not append or reset Bronze.

For the fixture-matching recording, start with a fresh demo source and a fresh
pipeline state, arranged separately and explicitly if needed. If all waves have
already been ingested, do not reset them automatically: the old arrival history
cannot reliably be recreated by reading the backlog. Append and update in this
order using the existing DataOps utility or its existing Run now action:

1. Append wave 1 (`append_next`), then run one normal pipeline update:

   ```shell
   databricks bundle run order_transitions --target dev --profile free-edition
   ```

   In the UI, open **Jobs & Pipelines**, select `energy_trading_order_transitions`
   (development mode adds a user prefix), and start **Update**, not Full refresh.
   Every emitted first event should have NULL previous status.
2. Wait for successful completion. Append wave 2, then update the **same pipeline**.
   ORD-001 sequences 2 and 3 must emit Submitted→Accepted→PartiallyFilled even
   though the source wave physically lists sequence 3 first.
3. Repeat one wave then one completed update through wave 8. ORD-002 sequence 4
   arrives in wave 3 and has previous status Accepted. Its sequence 3 in wave 6
   produces no new ORD-002 row. ORD-003's duplicate sequence 3 in wave 7 also
   produces no new ORD-003 row. Other orders in those waves still emit transitions.
4. Inspect the Silver output after each update. ORD-004 cancellation retains
   filled 40 MWh with remaining 60 and open 0. Final output has **32 accepted rows**
   for the controlled demo (34 deliveries minus one stale and one duplicate).

Do not full-refresh, change pipeline identity, reset Bronze, or delete checkpoints
between updates. Bronze's explicit reset uses DELETE, but it is not normal
retention or ingestion. This pipeline deliberately does not use `skipChangeCommits`.
A separately planned reset must address both source and downstream state.

A Delta commit/wave is not a Spark micro-batch boundary. Sorting is only within
each key's current micro-batch; it cannot reorder rows across micro-batches. Waiting
for each update to finish keeps different waves out of the same micro-batch, but
a wave can still split across micro-batches. If same-key wave events split in
reverse sequence order, the lower one is ignored by design. If several waves are
queued before an update, delayed sequence 3 can be sorted before sequence 4 in
the same micro-batch and accepted. Thus fixture matching is conditional on the
controlled input boundaries, not guaranteed for every Spark execution partitioning.
Historical replay/correction and global ordering are separate requirements.

## Inspect and validate

```sql
SELECT
    order_id,
    event_sequence,
    previous_status,
    current_status,
    filled_quantity_mwh,
    open_quantity_mwh
FROM workspace.energy_trading.silver_order_transitions
ORDER BY order_id, event_sequence;
```

Compare only `processing_decision = 'ACCEPTED'` rows in
`sample_data/expected_results.csv`. Match `(order_id, event_sequence, event_id)`;
map `previous_accepted_status` (empty CSV value → NULL) to `previous_status`,
`current_accepted_status` to `current_status`, and
`cumulative_filled_quantity_mwh` to `filled_quantity_mwh`. Also compare
`arrival_batch_id` and `open_quantity_mwh`. Ignored deliveries have no Silver row.
Actual ingestion timestamps differ from local fixture timestamps by design.

Local validation:

```shell
python -m unittest discover -s tests -v
```

Tests execute the actual processor methods using lightweight test doubles for the
Spark API and ValueState. They compare controlled per-wave output with the existing
accepted-results fixture and simulate processor re-creation with retained state.
They also check alternative batch boundaries. They do **not** run a Spark state store
or prove exactly-once behavior. Source schema resolution, output table creation,
API availability, cross-update persistence, and late/duplicate suppression were
separately checked in the remote demonstration. Exactly-once recovery under an
injected failure remains outside this validation.
