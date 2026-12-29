# Free Edition remote validation — 2026-12-27

Deployment and execution were explicitly authorized. The existing `dev` bundle was
deployed to the configured `free-edition` workspace using Databricks CLI v1.33.0.
DataOps and the triggered Serverless pipeline completed successfully. No application
errors occurred, so no generator, ingestion or processor code changes were needed.

- [DataOps Job](https://dbc-986b37c5-b610.cloud.databricks.com/jobs/42753233052569)
- [Silver Pipeline](https://dbc-986b37c5-b610.cloud.databricks.com/pipelines/42af388b-473a-4cad-81c9-7452f7de0b60)
- [Deployment](https://dbc-986b37c5-b610.cloud.databricks.com/deployments/1990263167592969?version=2)

## Execution evidence

The source schema did not exist before the first run. DataOps initialized the
managed Delta source and appended wave 1. Subsequently each DataOps run appended
one next wave, followed by one completed normal pipeline update. All eight Job
runs returned `SUCCESS`; all eight pipeline updates returned `COMPLETED` with
`full_refresh=false`. The same pipeline identity and its managed checkpoints were
retained throughout. No reset, DELETE, table drop or checkpoint removal was used.

| Wave | DataOps run ID | Pipeline update ID | Cumulative Bronze rows | Cumulative Silver rows |
|---|---|---|---|---|
| 1 | 7720776104908 | 7f0f89cc-f489-49af-8a43-b19259c312b0 | 8 | 8 |
| 2 | 688186115332445 | 5be4c459-ccef-4582-884e-71e68cc414ba | 15 | 15 |
| 3 | 528985678717595 | 7ba07a0c-8c03-4c95-af6f-e0ad86e5eb43 | 20 | 20 |
| 4 | 370361827165021 | 2ee55c25-0273-4cd5-a57a-dbaae55e7954 | 24 | 24 |
| 5 | 145613385928674 | b77cd5c6-60c0-4ce8-82b3-3fa32b1d1d5e | 27 | 27 |
| 6 | 563100778736872 | 58144a9a-eb1f-4461-ab41-dfef184ae88f | 30 | 29 |
| 7 | 586694434173883 | e4cfcc6f-1066-4747-ad23-9eab870d7d23 | 32 | 30 |
| 8 | 981747075117134 | 70f99ff4-ef2e-4f10-a8fd-2d3d54d53308 | 34 | 32 |

After every update, SQL results were compared against the `ACCEPTED` rows of the
existing `sample_data/expected_results.csv` logic, including event identity, wave,
sequence, previous/current statuses and quantities. Source business timestamps,
side and quantities were checked against the unchanged deterministic demo data.
Decimal and timestamp values were normalized only in the verification client.
The comparison passed at all eight stages.

## Verified behavior

- `workspace.energy_trading.bronze_order_events`: 34 deliveries for 8 orders.
  Delta history contains one CREATE TABLE and eight separate Append WRITE commits.
- `workspace.energy_trading.silver_order_transitions`: 32 accepted transitions for
  8 orders, with no repeated accepted event identities.
- All 8 first transitions have actual SQL NULL `previous_status`, not empty text.
- Row-based Python `transformWithState()` works in this account's PREVIEW Serverless
  pipeline runtime. No Pandas fallback or classic compute was required.
- Wave 2's reversed same-key events were processed in sequence order. Later updates
  reused the previous accepted operational state.
- ORD-002 sequence 4 has previous status `Accepted`; late sequence 3 in wave 6
  produces no Silver row and does not undo `Filled`.
- ORD-003 sequence 3 exists exactly once in Silver despite its duplicate delivery
  in wave 7.
- ORD-004 cancellation has previous status `PartiallyFilled`, filled 40.000 MWh,
  remaining 60.000 MWh, and open 0.000 MWh.
- Unity Catalog column metadata matches the 17-field Bronze and 13-field Silver
  contracts, including BIGINT sequences/waves, TIMESTAMP values and DECIMAL(18,3)
  quantities. Bronze price remains DECIMAL(18,2).
- A Bronze/Silver join found zero missing source matches or altered business/
  ingestion timestamps in accepted output.

The CLI SQL renderer represents SQL NULL as an empty string in its JSON output.
An initial verification-client assertion was corrected to use an explicit
`previous_status IS NULL` predicate; the pipeline correctly emitted NULL throughout.
This required no application change.

## Current state and limits

All eight demo waves are now consumed. Another default `append_next` run should
report completion without writing another wave. Explicit `append_wave` or `replay`
still redelivers data by design. The DataOps daily schedule remains PAUSED and the
pipeline remains triggered, with no automatic continuous ingestion configured.
Gold was not created.

This confirms normal incremental execution and state persistence across eight
updates in the current account/runtime. It does not test injected-failure recovery,
volume-mode execution on remote compute, arbitrary alternative micro-batch
boundaries, or future managed-runtime versions. Those limits and the controlled
demo procedure remain documented in [the demonstration guide](order_transitions_demo.md).
