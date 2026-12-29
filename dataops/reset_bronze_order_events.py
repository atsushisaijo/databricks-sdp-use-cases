# Databricks notebook source
# MAGIC %md
# MAGIC # Reset the synthetic Bronze source
# MAGIC Select **Serverless**. Set `repo_root` to the absolute workspace repository
# MAGIC path, as in the demo notebook. For a bundle deployment it is
# MAGIC `/Workspace/Users/<your-user>/.bundle/databricks-sdp-use-cases/dev/files`.
# MAGIC This notebook deletes rows only from the configured `bronze_order_events`.
# MAGIC The table and schema remain in place. Silver, Pipeline checkpoints and state
# MAGIC are unchanged. Run this while the DataOps writer and Pipeline are idle.
# MAGIC A separate Pipeline full refresh is needed before restarting the full demo.

# COMMAND ----------

from pathlib import Path
import sys

dbutils.widgets.text("repo_root", "", "Absolute workspace repository path")
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "energy_trading")
dbutils.widgets.text("confirmation", "", "Type RESET followed by the full source table name")

# COMMAND ----------

repo_root = Path(dbutils.widgets.get("repo_root"))
if not repo_root.is_absolute() or not (repo_root / "dataops" / "config.py").is_file():
    raise ValueError("Set repo_root to the absolute workspace path containing dataops/config.py")
if str(repo_root) not in sys.path:
    sys.path.insert(0, str(repo_root))

from dataops.config import CATALOG, SCHEMA, source_table
from dataops.seed_order_events import reset

catalog = dbutils.widgets.get("catalog") or CATALOG
schema = dbutils.widgets.get("schema") or SCHEMA
SOURCE_TABLE = source_table(catalog, schema)
print(f"Bronze reset target: {SOURCE_TABLE}")

# COMMAND ----------
# MAGIC %md
# MAGIC To delete the source rows, enter the exact confirmation in the widget,
# MAGIC for example `RESET workspace.energy_trading.bronze_order_events`, then run
# MAGIC the following cell. An empty or mismatched confirmation prevents deletion.

# COMMAND ----------

reset(
    spark,
    confirmation=dbutils.widgets.get("confirmation"),
    catalog=catalog,
    schema=schema,
)
remaining = spark.table(SOURCE_TABLE).count()
if remaining != 0:
    raise RuntimeError(f"Expected an empty source; found {remaining} rows. Check for an active writer.")
print(f"Reset complete: {SOURCE_TABLE} contains 0 rows.")
print("Silver data, Pipeline checkpoints and state were not reset.")
