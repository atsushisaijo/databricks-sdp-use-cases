# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic energy trading DataOps
# MAGIC Run on **Serverless**. Set `repo_root` to the absolute workspace repository
# MAGIC path when opening this notebook interactively. The bundle Job supplies it.
# MAGIC Select an operation, then **Run all**. Interactive default: preview only.
# MAGIC Job default: initialize if missing, append the next wave, then stop.

# COMMAND ----------

from pathlib import Path
import sys

dbutils.widgets.text("repo_root", "", "Absolute workspace repository path")
dbutils.widgets.dropdown("operation", "preview", [
    "preview", "initialize", "append_next", "append_wave", "replay", "inspect"
])
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "energy_trading")
dbutils.widgets.dropdown("mode", "demo", ["demo", "volume"])
dbutils.widgets.text("arrival_batch_id", "1")
dbutils.widgets.text("num_orders", "1000")
dbutils.widgets.text("seed", "42")
dbutils.widgets.text("duplicate_ratio", "0.05")
dbutils.widgets.text("out_of_order_ratio", "0.10")
dbutils.widgets.text("wave_size", "500")

repo_root = Path(dbutils.widgets.get("repo_root"))
if not repo_root.is_absolute() or not (repo_root / "dataops" / "config.py").is_file():
    raise ValueError("Set repo_root to the absolute workspace path containing dataops/config.py")
if str(repo_root) not in sys.path:
    sys.path.insert(0, str(repo_root))

from dataops.config import source_table
from dataops.generate_order_events import generate_demo, generate_volume, write_csv
from dataops.seed_order_events import initialize, append_next_wave, append_wave, replay, inspect

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
SOURCE_TABLE = source_table(CATALOG, SCHEMA)
operation = dbutils.widgets.get("operation")
mode = dbutils.widgets.get("mode")
if operation not in {"preview", "initialize", "append_next", "append_wave", "replay", "inspect"}:
    raise ValueError(f"Unsupported operation: {operation}")
if mode not in {"demo", "volume"}:
    raise ValueError(f"Unsupported mode: {mode}")

# COMMAND ----------
# MAGIC %md
# MAGIC Each append operation writes finite waves. Keep generation parameters unchanged
# MAGIC across runs. Repeated `append_wave` or `replay` operations redeliver data.
# MAGIC The Job disables task retries and limits concurrent runs to one. A repair or
# MAGIC manual rerun may still advance another wave after a committed append.
# MAGIC Reset remains an explicit separate utility; it is not a Job operation.

# COMMAND ----------

events = None
if operation not in {"initialize", "inspect"}:
    events = generate_demo() if mode == "demo" else generate_volume(
        num_orders=int(dbutils.widgets.get("num_orders")),
        seed=int(dbutils.widgets.get("seed")),
        duplicate_ratio=float(dbutils.widgets.get("duplicate_ratio")),
        out_of_order_ratio=float(dbutils.widgets.get("out_of_order_ratio")),
        wave_size=int(dbutils.widgets.get("wave_size")),
    )

# Validate the selected wave before any initialization or writes.
if operation == "append_wave":
    wave_id = int(dbutils.widgets.get("arrival_batch_id"))
    if wave_id not in {e["arrival_batch_id"] for e in events}:
        raise ValueError(f"Unknown arrival_batch_id: {wave_id}")

print(f"Operation: {operation}; source: {SOURCE_TABLE}; mode: {mode}")
if operation == "preview":
    write_csv(events, sys.stdout)
elif operation == "inspect":
    display(inspect(spark, CATALOG, SCHEMA))
else:
    initialize(spark, CATALOG, SCHEMA)
    if operation == "append_next":
        wave = append_next_wave(spark, events, CATALOG, SCHEMA)
        print("All waves already appended" if wave is None else f"Appended wave {wave}")
    elif operation == "append_wave":
        count = append_wave(spark, events, wave_id, CATALOG, SCHEMA)
        print(f"Appended wave {wave_id}: {count} deliveries")
    elif operation == "replay":
        replay(spark, events, catalog=CATALOG, schema=SCHEMA)
        print("Appended all configured waves")
    else:
        print(f"Initialized {SOURCE_TABLE}")
