# Order event contract

The source is `workspace.energy_trading.bronze_order_events` by default. Configuration
is shared in `dataops/config.py`; public utility functions accept catalog/schema
overrides. Identifiers must be lowercase snake_case. `samples`, `system`,
`hive_metastore`, and any `default` schema are rejected destinations. Catalogs
must already exist. Schema and table creation never specify external locations.

All 17 fields are explicitly typed and non-null in the source DDL:

| Column | Delta type | Meaning |
|---|---|---|
| event_id | STRING | Stable business event ID, reused on duplicate delivery |
| order_id | STRING | Independent order/state grouping key |
| event_sequence | LONG | Increasing business sequence per order |
| event_timestamp | TIMESTAMP | UTC business time |
| ingestion_timestamp | TIMESTAMP | UTC ingestion time; fixed in local fixtures, actual at write |
| market | STRING | Entirely synthetic electricity zone |
| delivery_start | TIMESTAMP | UTC delivery start |
| delivery_end | TIMESTAMP | UTC delivery end, exclusive |
| side | STRING | BUY or SELL |
| status | STRING | Lifecycle status |
| order_quantity_mwh | DECIMAL(18,3) | Fixed original quantity |
| filled_quantity_mwh | DECIMAL(18,3) | Cumulative executed quantity |
| remaining_quantity_mwh | DECIMAL(18,3) | Original minus executed quantity |
| open_quantity_mwh | DECIMAL(18,3) | Remaining executable quantity; zero in terminal states |
| limit_price_eur_mwh | DECIMAL(18,2) | Fixed synthetic order limit price |
| scenario_id | STRING | Scenario identifier; F/G also appear across other scenarios |
| arrival_batch_id | LONG | Simulator wave, not a Spark micro-batch ID |

```mermaid
stateDiagram-v2
    Submitted --> Accepted
    Submitted --> Rejected
    Accepted --> PartiallyFilled
    Accepted --> Cancelled
    Accepted --> Filled
    PartiallyFilled --> PartiallyFilled
    PartiallyFilled --> Filled
    PartiallyFilled --> Cancelled
```

`Filled`, `Cancelled`, `Rejected` are terminal. Filled means complete order execution,
not delivery or settlement. Quantities use `Decimal`, never binary floating point.
Fills are cumulative in business sequence. Cancellation retains previous fills;
ORD-004 ends with filled 40, remaining 60 and open 0 MWh. Duplicate deliveries
preserve every field except ingestion timestamp and arrival wave. Event timestamps
precede delivery; no data refers to real participants or markets.

## Deterministic demo

| Order | Scenario | Sequence-to-wave mapping |
|---|---|---|
| ORD-001 | A: fills 0, 0, 30, 60, 100; G: same key within wave | 1→1, 2→2, 3→2, 4→4, 5→5 |
| ORD-002 | B: late partial after complete fill | 1→1, 2→2, 3→6, 4→3 |
| ORD-003 | C: duplicate partial event | 1→1, 2→2, 3→3 and 7, 4→4, 5→5 |
| ORD-004 | D: partial fill then cancellation | 1→1, 2→2, 3→4, 4→6 |
| ORD-005 | E: rejection | 1→1, 2→3 |
| ORD-006 | F: independently interleaved full lifecycle | 1→1, 2→2, 3→3, 4→6, 5→8 |
| ORD-007 | F: independently interleaved full lifecycle | 1→1, 2→3, 3→4, 4→7 |
| ORD-008 | F: independently interleaved cancellation | 1→1, 2→2, 3→5, 4→8 |

Wave 2 physically places ORD-001 sequence 3 before sequence 2. Consumers must
explicitly order same-key events before applying the canonical expected decisions.

## Volume assumptions

Seeded generation first builds complete valid business lifecycles, choosing among
normal full fills, shorter fills, partial cancellations and rejections. Integer
quantities range from 10–500 MWh, prices from 20.00–200.99 EUR/MWh; these are teaching
values, not a market model. BUY/SELL and three synthetic zones are deterministic.

`out_of_order_ratio` is the fraction of eligible (at least four-event) orders,
rounded down, whose penultimate event is moved after all on-time events.
`duplicate_ratio` is the fraction of unique business events, rounded down, sampled
without replacement and redelivered after all first deliveries. Both range 0–1.
Phases use separate waves, so anomalies cross wave boundaries even with a large
`wave_size`. Wave size is a maximum delivery count, not a target transaction duration.

## Expected operational decisions

`sample_data/expected_results.csv` is a separate oracle, one row per delivery,
including `event_id`, `order_id`, wave and sequence, previous/current accepted status,
current operational cumulative fills, open quantity, processing decision and reason.

Reference processing sorts waves ascending and then same-wave events by order ID
and event sequence. The raw CSV row order is not this processing contract. Ingestion
timestamps cannot define same-wave business ordering, especially at remote write time.

1. Previously seen event ID → `DUPLICATE` / `event_id_already_seen`.
2. Otherwise sequence ≤ latest accepted sequence → `STALE_EVENT` /
   `sequence_not_newer_than_accepted`.
3. Otherwise → `ACCEPTED` / `first_event` or `newer_sequence`.

The initial previous status is empty. Ignored deliveries retain the latest accepted
status and quantities. A newly seen stale event ID is remembered, so another delivery
of it is a duplicate. The simulator oracle remembers all event IDs for its finite
run; bounded deduplication retention is a separate future streaming design decision.

ORD-002 sequence 4 has previous accepted status `Accepted`; its delayed sequence 3
does not undo `Filled`. ORD-003's duplicate partial also leaves `Filled` unchanged.
An operational sequence jump can skip a business state due to late delivery. Historical
event-time reconstruction and late-event correction are separate requirements.
There is no watermark/drop policy here. All demo orders end terminal with zero open
quantity; source rows remain append-only during normal operations.
