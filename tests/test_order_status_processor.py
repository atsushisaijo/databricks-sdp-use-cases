"""Local tests of the real processor; API doubles do not emulate a Spark state store."""
import csv
import importlib.util
import sys
import types
import unittest
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

from dataops.generate_order_events import COLUMNS, generate_demo

ROOT = Path(__file__).resolve().parents[1]
PIPELINE = ROOT / "src" / "transformations" / "silver_order_transitions.py"


class TestValueState:
    """Only a test double. Production persistence belongs to Spark ValueState."""
    def __init__(self):
        self.value = None

    def exists(self):
        return self.value is not None

    def get(self):
        if not self.exists():
            raise AssertionError("get() must be guarded by exists()")
        return self.value

    def update(self, value):
        self.value = value


def load_pipeline():
    """Load the actual self-contained file without installing PySpark locally."""
    spark = MagicMock()
    spark.conf.get.side_effect = lambda key, default: default
    dp = types.ModuleType("pyspark.pipelines")
    dp.table = MagicMock(side_effect=lambda **kwargs: lambda func: func)
    pyspark = types.ModuleType("pyspark")
    pyspark.pipelines = dp
    sql = types.ModuleType("pyspark.sql")
    sql.Row = lambda **fields: types.SimpleNamespace(**fields)
    sql.SparkSession = types.SimpleNamespace(builder=types.SimpleNamespace(getOrCreate=lambda: spark))
    streaming = types.ModuleType("pyspark.sql.streaming")
    streaming.StatefulProcessor = type("StatefulProcessor", (), {})
    streaming.StatefulProcessorHandle = type("StatefulProcessorHandle", (), {})
    modules = {"pyspark": pyspark, "pyspark.pipelines": dp,
               "pyspark.sql": sql, "pyspark.sql.streaming": streaming}
    spec = importlib.util.spec_from_file_location("order_status_pipeline_under_test", PIPELINE)
    module = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, modules):
        spec.loader.exec_module(module)
    return module, spark, dp


class OrderStatusTests(unittest.TestCase):
    def setUp(self):
        self.module, self.spark, self.dp = load_pipeline()
        self.events = generate_demo()

    def processor(self, state=None):
        state = state if state is not None else TestValueState()
        handle = MagicMock()
        handle.getValueState.return_value = state
        processor = self.module.OrderStatusProcessor()
        processor.init(handle)
        handle.getValueState.assert_called_once_with("order_status", self.module.STATE_SCHEMA)
        return processor, state

    def process(self, events, state=None):
        processor, state = self.processor(state)
        rows = [types.SimpleNamespace(**event) for event in events]
        output = list(processor.handleInputRows((events[0]["order_id"],), iter(rows), None))
        return output, state

    def test_explicit_schemas_preserve_bronze_types(self):
        self.assertEqual(self.module.STATE_SCHEMA, "last_status STRING, last_event_sequence LONG")
        # Split only on field separators, not commas inside DECIMAL(18,3).
        fields = [line.strip().rstrip(",") for line in self.module.OUTPUT_SCHEMA.splitlines() if line.strip()]
        schema = dict(field.split(maxsplit=1) for field in fields)
        self.assertEqual(len(schema), 13)
        source_types = dict(COLUMNS)
        for name, kind in schema.items():
            self.assertEqual(kind, source_types["status" if name in {"previous_status", "current_status"} else name])
        table_args = self.dp.table.call_args.kwargs
        self.assertEqual(table_args["name"], "workspace.energy_trading.silver_order_transitions")
        self.assertEqual(table_args["schema"], self.module.OUTPUT_SCHEMA)

    def test_row_based_append_invocation(self):
        self.module.silver_order_transitions()
        self.spark.readStream.table.assert_called_once_with("workspace.energy_trading.bronze_order_events")
        source = self.spark.readStream.table.return_value
        source.groupBy.assert_called_once_with("order_id")
        args = source.groupBy.return_value.transformWithState.call_args.kwargs
        self.assertIsInstance(args["statefulProcessor"], self.module.OrderStatusProcessor)
        self.assertEqual(args["outputMode"], "Append")
        self.assertEqual(args["timeMode"], "None")
        self.assertEqual(args["outputStructType"], self.module.OUTPUT_SCHEMA)

    def test_unsupported_runtime_has_no_pandas_fallback(self):
        self.spark.readStream.table.return_value.groupBy.return_value = types.SimpleNamespace()
        with self.assertRaisesRegex(RuntimeError, "Row-based transformWithState"):
            self.module.silver_order_transitions()

    def test_null_previous_and_unsorted_multiple_partial_fills(self):
        order = sorted([e for e in self.events if e["order_id"] == "ORD-001"],
                       key=lambda e: e["event_sequence"], reverse=True)
        output, state = self.process(order)
        self.assertEqual([r.event_sequence for r in output], [1, 2, 3, 4, 5])
        self.assertEqual([r.previous_status for r in output],
                         [None, "Submitted", "Accepted", "PartiallyFilled", "PartiallyFilled"])
        self.assertEqual(state.value, ("Filled", 5))

    def test_late_duplicate_and_terminal_state_retention(self):
        events = [e for e in self.events if e["order_id"] == "ORD-002"]
        state, output = TestValueState(), []
        for event in events:  # separate calls: sequences 1, 2, 4, 3
            accepted, state = self.process([event], state)
            output.extend(accepted)
        self.assertEqual([r.event_sequence for r in output], [1, 2, 4])
        self.assertEqual(output[-1].previous_status, "Accepted")
        ignored, state = self.process([events[2]], state)  # repeated terminal event
        self.assertEqual(ignored, [])
        self.assertEqual(state.value, ("Filled", 4))

    def test_repeated_same_sequence_inside_one_batch_emits_once(self):
        event = self.events[0]
        output, state = self.process([event, dict(event)])
        self.assertEqual(len(output), 1)
        self.assertEqual(state.value, ("Submitted", 1))

    def test_retained_state_across_calls_matches_accepted_fixture(self):
        states, result = {}, []
        for wave in range(1, 9):
            groups = defaultdict(list)
            for event in self.events:
                if event["arrival_batch_id"] == wave:
                    groups[event["order_id"]].append(event)
            for order, events in groups.items():
                # Recreate processor each wave, retaining only the ValueState test double.
                output, state = self.process(events, states.get(order))
                states[order] = state
                result.extend(output)
        with (ROOT / "sample_data" / "expected_results.csv").open(newline="", encoding="utf-8") as stream:
            expected = [r for r in csv.DictReader(stream) if r["processing_decision"] == "ACCEPTED"]
        actual = {(r.order_id, r.event_sequence, r.event_id): r for r in result}
        self.assertEqual(len(actual), len(result))
        self.assertEqual(len(result), 32)
        self.assertEqual(set(actual), {(r["order_id"], int(r["event_sequence"]), r["event_id"]) for r in expected})
        for expected_row in expected:
            row = actual[expected_row["order_id"], int(expected_row["event_sequence"]), expected_row["event_id"]]
            self.assertEqual(row.previous_status, expected_row["previous_accepted_status"] or None)
            self.assertEqual(row.current_status, expected_row["current_accepted_status"])
            self.assertEqual(row.filled_quantity_mwh, Decimal(expected_row["cumulative_filled_quantity_mwh"]))
            self.assertEqual(row.open_quantity_mwh, Decimal(expected_row["open_quantity_mwh"]))
            self.assertEqual(row.arrival_batch_id, int(expected_row["arrival_batch_id"]))
        for order, state in states.items():
            self.assertIn(state.value[0], {"Filled", "Cancelled", "Rejected"})
        cancel = actual["ORD-004", 4, "ORD-004-EVT-004"]
        self.assertEqual(cancel.filled_quantity_mwh, 40)
        self.assertEqual(cancel.remaining_quantity_mwh, 60)
        self.assertEqual(cancel.open_quantity_mwh, 0)
        # Every preserved source field is copied without coercion.
        first_delivery = {e["event_id"]: e for e in reversed(self.events)}
        for row in result:
            source = first_delivery[row.event_id]
            for name in vars(row):
                if name not in {"previous_status", "current_status"}:
                    self.assertEqual(getattr(row, name), source[name])

    def test_coalesced_waves_can_accept_a_formerly_late_event(self):
        order = [e for e in self.events if e["order_id"] == "ORD-002"]
        output, _ = self.process(order)
        self.assertEqual([r.event_sequence for r in output], [1, 2, 3, 4])
        self.assertEqual(output[-1].previous_status, "PartiallyFilled")

    def test_sequence_order_is_not_reconstructed_across_batches(self):
        order = {e["event_sequence"]: e for e in self.events if e["order_id"] == "ORD-001"}
        _, state = self.process([order[1]])
        output, state = self.process([order[3]], state)
        self.assertEqual(output[0].previous_status, "Submitted")
        ignored, state = self.process([order[2]], state)
        self.assertEqual(ignored, [])
        self.assertEqual(state.value, ("PartiallyFilled", 3))


if __name__ == "__main__":
    unittest.main()
