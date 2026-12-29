"""Shared, deliberately restricted Unity Catalog destination configuration."""
import re

CATALOG = "workspace"
SCHEMA = "energy_trading"
SOURCE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_order_events"


def source_table(catalog=CATALOG, schema=SCHEMA):
    for name in (catalog, schema):
        if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", name):
            raise ValueError("Catalog and schema must be lowercase snake_case identifiers")
    if catalog in {"samples", "system", "hive_metastore"} or schema == "default":
        raise ValueError("Protected catalog or default schema is not a synthetic destination")
    return f"{catalog}.{schema}.bronze_order_events"

