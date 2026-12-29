"""Explicit, finite Delta writes from a serverless Databricks notebook."""
import math
import time

from dataops.config import CATALOG, SCHEMA, source_table
from dataops.generate_order_events import COLUMNS

MARKER = "energy_trading_order_events_v1"


def spark_schema():
    from pyspark.sql.types import (StructType, StructField, StringType, LongType,
                                   TimestampType, DecimalType)
    types = {"STRING": StringType(), "LONG": LongType(), "TIMESTAMP": TimestampType(),
             "DECIMAL(18,3)": DecimalType(18, 3), "DECIMAL(18,2)": DecimalType(18, 2)}
    return StructType([StructField(name, types[kind], False) for name, kind in COLUMNS])


def _validate_target(spark, table):
    actual = [(f.name, f.dataType) for f in spark.table(table).schema.fields]
    expected = [(f.name, f.dataType) for f in spark_schema().fields]
    if actual != expected:
        raise ValueError(f"Existing table schema does not match the synthetic contract: {table}")
    metadata = {r["col_name"].strip(): r["data_type"].strip()
                for r in spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()}
    if metadata.get("Type") != "MANAGED" or metadata.get("Provider", "").lower() != "delta":
        raise ValueError("Destination must be a Unity Catalog managed Delta table")
    properties = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    if not any(r["key"] == "synthetic_dataset" and r["value"] == MARKER for r in properties):
        raise ValueError("Destination is not marked as this synthetic dataset")


def initialize(spark, catalog=CATALOG, schema=SCHEMA):
    table = source_table(catalog, schema)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} "
              "COMMENT 'Synthetic energy trading datasets for data engineering demonstrations'")
    ddl = ",\n".join(f"{name} {kind} NOT NULL" for name, kind in COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} (\n{ddl}\n) USING DELTA "
              "COMMENT 'Entirely synthetic energy trading order event deliveries' "
              f"TBLPROPERTIES ('synthetic_dataset' = '{MARKER}')")
    _validate_target(spark, table)
    return table


def append_wave(spark, events, arrival_batch_id, catalog=CATALOG, schema=SCHEMA):
    """Exactly one append transaction. Repeating a call intentionally redelivers rows."""
    table = source_table(catalog, schema)
    rows = [e for e in events if e["arrival_batch_id"] == arrival_batch_id]
    if not rows:
        raise ValueError(f"Unknown or empty arrival_batch_id: {arrival_batch_id}")
    _validate_target(spark, table)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    from pyspark.sql.functions import current_timestamp
    frame = spark.createDataFrame(rows, schema=spark_schema())
    frame = frame.withColumn("ingestion_timestamp", current_timestamp())
    frame.write.format("delta").mode("append").saveAsTable(table)
    return len(rows)


def append_next_wave(spark, events, catalog=CATALOG, schema=SCHEMA):
    """Resume from the largest committed wave; use one writer and unchanged events."""
    table = source_table(catalog, schema)
    _validate_target(spark, table)
    last = spark.sql(f"SELECT max(arrival_batch_id) AS last_wave FROM {table}").first()["last_wave"]
    pending = sorted({e["arrival_batch_id"] for e in events if last is None or e["arrival_batch_id"] > last})
    if not pending:
        return None
    wave = pending[0]
    append_wave(spark, events, wave, catalog, schema)
    return wave


def replay(spark, events, interval_seconds=0, catalog=CATALOG, schema=SCHEMA):
    """Append all waves, including already appended waves, in finite foreground execution."""
    if not math.isfinite(interval_seconds) or interval_seconds < 0:
        raise ValueError("interval_seconds must be finite and nonnegative")
    waves = sorted({e["arrival_batch_id"] for e in events})
    for index, wave in enumerate(waves):
        if index and interval_seconds:
            time.sleep(interval_seconds)
        append_wave(spark, events, wave, catalog, schema)


def inspect(spark, catalog=CATALOG, schema=SCHEMA):
    table = source_table(catalog, schema)
    return spark.sql(f"SELECT * FROM {table} ORDER BY arrival_batch_id, "
                     "ingestion_timestamp, order_id, event_sequence")


def reset(spark, confirmation, catalog=CATALOG, schema=SCHEMA):
    """Explicitly delete only the configured, marked source's rows. Never called automatically."""
    table = source_table(catalog, schema)
    if confirmation != f"RESET {table}":
        raise ValueError(f"Reset requires the exact confirmation: RESET {table}")
    _validate_target(spark, table)
    spark.sql(f"DELETE FROM {table}")
