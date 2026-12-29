"""Previous accepted operational status, retained across triggered pipeline updates."""
import re

from pyspark import pipelines as dp
from pyspark.sql import Row, SparkSession
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle

spark = SparkSession.builder.getOrCreate()
CATALOG = spark.conf.get("energy_trading.catalog", "workspace")
SCHEMA = spark.conf.get("energy_trading.schema", "energy_trading")
if any(not re.fullmatch(r"[a-z][a-z0-9_]*", name) for name in (CATALOG, SCHEMA)):
    raise ValueError("Catalog and schema must be lowercase snake_case identifiers")
if CATALOG in {"samples", "system", "hive_metastore"} or SCHEMA == "default":
    raise ValueError("Protected catalog or default schema is not a demo destination")

STATE_SCHEMA = "last_status STRING, last_event_sequence LONG"
OUTPUT_SCHEMA = """
    order_id STRING,
    event_id STRING,
    event_sequence LONG,
    event_timestamp TIMESTAMP,
    ingestion_timestamp TIMESTAMP,
    side STRING,
    order_quantity_mwh DECIMAL(18,3),
    filled_quantity_mwh DECIMAL(18,3),
    remaining_quantity_mwh DECIMAL(18,3),
    open_quantity_mwh DECIMAL(18,3),
    previous_status STRING,
    current_status STRING,
    arrival_batch_id LONG
"""


class OrderStatusProcessor(StatefulProcessor):
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.order_state = handle.getValueState("order_status", STATE_SCHEMA)

    def handleInputRows(self, key, rows, timerValues):
        state = self.order_state.get() if self.order_state.exists() else None
        for event in sorted(rows, key=lambda row: row.event_sequence):
            if state is not None and event.event_sequence <= state[1]:
                continue
            previous_status = state[0] if state is not None else None
            state = (event.status, event.event_sequence)
            self.order_state.update(state)
            yield Row(
                order_id=event.order_id, event_id=event.event_id,
                event_sequence=event.event_sequence, event_timestamp=event.event_timestamp,
                ingestion_timestamp=event.ingestion_timestamp, side=event.side,
                order_quantity_mwh=event.order_quantity_mwh,
                filled_quantity_mwh=event.filled_quantity_mwh,
                remaining_quantity_mwh=event.remaining_quantity_mwh,
                open_quantity_mwh=event.open_quantity_mwh,
                previous_status=previous_status, current_status=event.status,
                arrival_batch_id=event.arrival_batch_id,
            )


@dp.table(
    name=f"{CATALOG}.{SCHEMA}.silver_order_transitions",
    schema=OUTPUT_SCHEMA,
    comment="Accepted synthetic order events with the previous operational status",
)
def silver_order_transitions():
    grouped = spark.readStream.table(f"{CATALOG}.{SCHEMA}.bronze_order_events").groupBy("order_id")
    if not hasattr(grouped, "transformWithState"):
        raise RuntimeError("Row-based transformWithState is required; use a supported pipeline runtime")
    return grouped.transformWithState(
        statefulProcessor=OrderStatusProcessor(),
        outputStructType=OUTPUT_SCHEMA,
        outputMode="Append",
        timeMode="None",
    )
