import csv
import io
import sys
import types
import unittest
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

from dataops.config import source_table
from dataops.generate_order_events import (
    COLUMNS, TERMINAL, canonical_arrivals, expected_results,
    generate_demo, generate_volume, write_csv,
)
from dataops import seed_order_events as seed

ROOT = Path(__file__).resolve().parents[1]
ALLOWED = {
    "Submitted": {"Accepted", "Rejected"},
    "Accepted": {"PartiallyFilled", "Cancelled", "Filled"},
    "PartiallyFilled": {"PartiallyFilled", "Filled", "Cancelled"},
    "Filled": set(), "Cancelled": set(), "Rejected": set(),
}


class BusinessTests(unittest.TestCase):
    def setUp(self):
        self.events = generate_demo()

    def test_contract(self):
        self.assertEqual(len(COLUMNS), 17)
        for event in self.events:
            self.assertEqual(set(event), {name for name, _ in COLUMNS})
            for name, kind in COLUMNS:
                value = event[name]
                if kind.startswith("DECIMAL"):
                    self.assertIsInstance(value, Decimal)
                    self.assertEqual(value.as_tuple().exponent, -int(kind[-2]))
                elif kind == "LONG":
                    self.assertIsInstance(value, int)
                elif kind == "TIMESTAMP":
                    self.assertEqual(value.utcoffset().total_seconds(), 0)
                else:
                    self.assertIsInstance(value, str)

    def test_determinism(self):
        self.assertEqual(self.events, generate_demo())
        self.assertEqual(generate_volume(), generate_volume())
        self.assertNotEqual(generate_volume(seed=1), generate_volume(seed=2))

    def test_lifecycles_and_quantities(self):
        for events in (self.events, generate_volume(num_orders=150, wave_size=37)):
            orders = defaultdict(dict)
            for event in events:
                orders[event["order_id"]][event["event_sequence"]] = event
                qty, filled = event["order_quantity_mwh"], event["filled_quantity_mwh"]
                remaining = event["remaining_quantity_mwh"]
                self.assertGreaterEqual(filled, 0)
                self.assertLessEqual(filled, qty)
                self.assertEqual(remaining, qty - filled)
                self.assertEqual(event["open_quantity_mwh"],
                                 0 if event["status"] in TERMINAL else remaining)
                if event["status"] == "Filled":
                    self.assertEqual(qty, filled)
                if event["status"] == "PartiallyFilled":
                    self.assertTrue(0 < filled < qty)
                if event["status"] in {"Submitted", "Accepted", "Rejected"}:
                    self.assertEqual(filled, 0)
                self.assertLess(event["delivery_start"], event["delivery_end"])
            for order in orders.values():
                ordered = [order[n] for n in sorted(order)]
                self.assertEqual(sorted(order), list(range(1, len(order) + 1)))
                self.assertEqual(ordered[0]["status"], "Submitted")
                self.assertIn(ordered[-1]["status"], TERMINAL)
                for first, second in zip(ordered, ordered[1:]):
                    self.assertIn(second["status"], ALLOWED[first["status"]])
                    self.assertEqual(first["order_quantity_mwh"], second["order_quantity_mwh"])
                    self.assertGreaterEqual(second["filled_quantity_mwh"], first["filled_quantity_mwh"])
                    self.assertLess(first["event_timestamp"], second["event_timestamp"])

    def test_demo_scenarios(self):
        self.assertEqual(len(self.events), 34)
        self.assertEqual(len({e["order_id"] for e in self.events}), 8)
        self.assertEqual({e["arrival_batch_id"] for e in self.events}, set(range(1, 9)))
        orders = defaultdict(list)
        waves = defaultdict(list)
        for e in self.events:
            orders[e["order_id"]].append(e)
            waves[e["arrival_batch_id"]].append(e)
        self.assertEqual([e["event_sequence"] for e in orders["ORD-002"]], [1, 2, 4, 3])
        self.assertEqual([e["filled_quantity_mwh"] for e in sorted(
            orders["ORD-001"], key=lambda e: e["event_sequence"])],
                         [0, 0, 30, 60, 100])
        cancel = orders["ORD-004"][-1]
        self.assertEqual((cancel["filled_quantity_mwh"], cancel["remaining_quantity_mwh"],
                          cancel["open_quantity_mwh"]), (40, 60, 0))
        self.assertEqual(orders["ORD-005"][-1]["status"], "Rejected")
        self.assertTrue(all(len({e["order_id"] for e in wave}) > 1 for wave in waves.values()))
        same_key = [e["event_sequence"] for e in waves[2] if e["order_id"] == "ORD-001"]
        self.assertEqual(same_key, [3, 2])
        duplicate = [e for e in orders["ORD-003"] if e["event_sequence"] == 3]
        self.assertEqual(len(duplicate), 2)
        for name, _ in COLUMNS:
            if name not in {"ingestion_timestamp", "arrival_batch_id"}:
                self.assertEqual(duplicate[0][name], duplicate[1][name])
        self.assertLess(duplicate[0]["arrival_batch_id"], duplicate[1]["arrival_batch_id"])

    def test_expected_operational_state_and_previous(self):
        results = expected_results(self.events)
        lookup = {(r["order_id"], r["event_sequence"], r["arrival_batch_id"]): r for r in results}
        late = lookup["ORD-002", 3, 6]
        self.assertEqual(late["processing_decision"], "STALE_EVENT")
        self.assertEqual(late["previous_accepted_status"], "Filled")
        self.assertEqual(late["current_accepted_status"], "Filled")
        self.assertEqual(late["cumulative_filled_quantity_mwh"], 100)
        self.assertEqual(lookup["ORD-002", 4, 3]["previous_accepted_status"], "Accepted")
        duplicate = lookup["ORD-003", 3, 7]
        self.assertEqual(duplicate["processing_decision"], "DUPLICATE")
        self.assertEqual(duplicate["previous_accepted_status"], "Filled")
        final = {r["order_id"]: r for r in results}
        self.assertEqual([final[f"ORD-{i:03d}"]["current_accepted_status"] for i in range(1, 9)],
                         ["Filled", "Filled", "Filled", "Cancelled", "Rejected", "Filled", "Filled", "Cancelled"])
        self.assertTrue(all(r["open_quantity_mwh"] == 0 for r in final.values()))

    def test_fixture_order_is_explicit(self):
        # Physical row order inside a wave must not affect the canonical oracle.
        self.assertEqual(expected_results(self.events), expected_results(list(reversed(self.events))))
        self.assertEqual(len(canonical_arrivals(self.events)), len(self.events))

    def test_volume_anomaly_extremes(self):
        normal = generate_volume(num_orders=100, duplicate_ratio=0, out_of_order_ratio=0, wave_size=11)
        anomalous = generate_volume(num_orders=100, duplicate_ratio=1, out_of_order_ratio=1, wave_size=11)
        unique = {e["event_id"] for e in normal}
        self.assertEqual(len(normal), len(unique))
        self.assertEqual(len(anomalous), len(normal) * 2)
        self.assertTrue(any(r["processing_decision"] == "STALE_EVENT" for r in expected_results(anomalous)))
        self.assertEqual(sum(r["processing_decision"] == "DUPLICATE" for r in expected_results(anomalous)), len(normal))
        counts = defaultdict(int)
        for e in anomalous:
            counts[e["arrival_batch_id"]] += 1
        self.assertLessEqual(max(counts.values()), 11)
        self.assertEqual(len(generate_volume(num_orders=1, wave_size=1, duplicate_ratio=0)),
                         len({e["event_id"] for e in generate_volume(num_orders=1, wave_size=1, duplicate_ratio=0)}))

    def test_bad_configuration(self):
        for kwargs in ({"num_orders": 0}, {"wave_size": 0}, {"wave_size": 1.5},
                       {"duplicate_ratio": -1}, {"out_of_order_ratio": 1.1},
                       {"duplicate_ratio": float("nan")}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                generate_volume(**kwargs)
        self.assertEqual(source_table(), "workspace.energy_trading.bronze_order_events")
        self.assertEqual(source_table("sandbox", "energy_demo"), "sandbox.energy_demo.bronze_order_events")
        for cat, schema in (("system", "x"), ("samples", "x"), ("workspace", "default"),
                            ("WORKSPACE", "x"), ("workspace;drop", "x"), ("workspace", "a.b")):
            with self.subTest(cat=cat, schema=schema), self.assertRaises(ValueError):
                source_table(cat, schema)

    def test_committed_fixtures(self):
        for name, rows in (("order_events.csv", self.events),
                           ("expected_results.csv", expected_results(self.events))):
            stream = io.StringIO(newline="")
            write_csv(rows, stream)
            with (ROOT / "sample_data" / name).open(newline="", encoding="utf-8") as actual:
                self.assertEqual(list(csv.DictReader(actual)),
                                 list(csv.DictReader(io.StringIO(stream.getvalue()))))


class IngestionSafetyTests(unittest.TestCase):
    """Local orchestration checks; these do not claim remote Spark/Delta validation."""
    def test_initialize_ddl_and_destination(self):
        spark = MagicMock()
        with patch.object(seed, "_validate_target") as validate:
            self.assertEqual(seed.initialize(spark), source_table())
        statements = [c.args[0] for c in spark.sql.call_args_list]
        self.assertEqual(statements[0], "CREATE SCHEMA IF NOT EXISTS workspace.energy_trading "
                         "COMMENT 'Synthetic energy trading datasets for data engineering demonstrations'")
        self.assertIn("CREATE TABLE IF NOT EXISTS workspace.energy_trading.bronze_order_events", statements[1])
        self.assertIn("USING DELTA", statements[1])
        self.assertNotIn("LOCATION", statements[1])
        self.assertNotIn("CREATE CATALOG", " ".join(statements))
        for name, kind in COLUMNS:
            self.assertIn(f"{name} {kind} NOT NULL", statements[1])
        validate.assert_called_once_with(spark, source_table())

    def test_reset_requires_exact_table_confirmation(self):
        spark = MagicMock()
        with self.assertRaises(ValueError):
            seed.reset(spark, "yes")
        spark.sql.assert_not_called()
        with patch.object(seed, "_validate_target") as validate:
            seed.reset(spark, "RESET workspace.energy_trading.bronze_order_events")
            validate.assert_called_once()
        spark.sql.assert_called_once_with("DELETE FROM workspace.energy_trading.bronze_order_events")

    def test_replay_is_finite_and_ordered(self):
        with patch.object(seed, "append_wave") as append, patch.object(seed.time, "sleep") as sleep:
            seed.replay(MagicMock(), generate_demo())
            self.assertEqual([c.args[2] for c in append.call_args_list], list(range(1, 9)))
            sleep.assert_not_called()
        with patch.object(seed, "append_wave") as append, patch.object(seed.time, "sleep") as sleep:
            seed.replay(MagicMock(), generate_demo(), interval_seconds=0.1)
            self.assertEqual(append.call_count, 8)
            self.assertEqual(sleep.call_count, 7)
        for interval in (-1, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                seed.replay(MagicMock(), [], interval_seconds=interval)

    def test_next_wave_resumes_and_stops(self):
        spark = MagicMock()
        with patch.object(seed, "_validate_target"), patch.object(seed, "append_wave") as append:
            for last, expected in ((None, 1), (2, 3), (8, None)):
                spark.sql.return_value.first.return_value = {"last_wave": last}
                self.assertEqual(seed.append_next_wave(spark, generate_demo()), expected)
            self.assertEqual(append.call_count, 2)

    def test_unknown_wave_has_no_remote_effect(self):
        spark = MagicMock()
        with self.assertRaises(ValueError):
            seed.append_wave(spark, generate_demo(), 99)
        spark.sql.assert_not_called()
        spark.createDataFrame.assert_not_called()

    def test_append_has_one_append_write_and_actual_ingestion_time(self):
        spark = MagicMock()
        function_module = types.ModuleType("pyspark.sql.functions")
        timestamp = object()
        function_module.current_timestamp = lambda: timestamp
        modules = {"pyspark": types.ModuleType("pyspark"),
                   "pyspark.sql": types.ModuleType("pyspark.sql"),
                   "pyspark.sql.functions": function_module}
        with patch.dict(sys.modules, modules), patch.object(seed, "spark_schema", return_value="explicit"), \
                patch.object(seed, "_validate_target"):
            count = seed.append_wave(spark, generate_demo(), 2)
        rows = spark.createDataFrame.call_args.args[0]
        self.assertEqual(count, len(rows))
        self.assertTrue(all(e["arrival_batch_id"] == 2 for e in rows))
        self.assertEqual(spark.createDataFrame.call_args.kwargs["schema"], "explicit")
        frame = spark.createDataFrame.return_value
        frame.withColumn.assert_called_once_with("ingestion_timestamp", timestamp)
        writer = frame.withColumn.return_value.write
        writer.format.assert_called_once_with("delta")
        writer.format.return_value.mode.assert_called_once_with("append")
        writer.format.return_value.mode.return_value.saveAsTable.assert_called_once_with(source_table())
        spark.sql.assert_not_called()

    def test_existing_table_validation_guards(self):
        spark = MagicMock()
        fields = [types.SimpleNamespace(name=name, dataType=kind) for name, kind in COLUMNS]
        spark.table.return_value.schema.fields = fields
        metadata = [{"col_name": "Type", "data_type": "MANAGED"},
                    {"col_name": "Provider", "data_type": "delta"}]
        properties = [{"key": "synthetic_dataset", "value": seed.MARKER}]
        with patch.object(seed, "spark_schema", return_value=types.SimpleNamespace(fields=fields)):
            spark.sql.return_value.collect.side_effect = [metadata, properties]
            seed._validate_target(spark, source_table())
            for bad_type, bad_provider in (("EXTERNAL", "delta"), ("MANAGED", "parquet")):
                spark.sql.return_value.collect.side_effect = [[
                    {"col_name": "Type", "data_type": bad_type},
                    {"col_name": "Provider", "data_type": bad_provider}]]
                with self.assertRaises(ValueError):
                    seed._validate_target(spark, source_table())
            spark.sql.return_value.collect.side_effect = [metadata, []]
            with self.assertRaises(ValueError):
                seed._validate_target(spark, source_table())
            spark.table.return_value.schema.fields = fields[:-1]
            with self.assertRaises(ValueError):
                seed._validate_target(spark, source_table())


if __name__ == "__main__":
    unittest.main()
