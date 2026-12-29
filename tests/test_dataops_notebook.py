"""Exercise the source notebook's widget-driven dispatch without Databricks."""
import io
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from dataops import generate_order_events as generator
from dataops import seed_order_events as seed

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "dataops" / "order_events_demo.py"


class NotebookTests(unittest.TestCase):
    def run_notebook(self, **overrides):
        values = {"repo_root": str(ROOT), **overrides}
        widgets = MagicMock()
        widgets.text.side_effect = lambda name, default, *args: values.setdefault(name, default)
        widgets.dropdown.side_effect = lambda name, default, *args: values.setdefault(name, default)
        widgets.get.side_effect = values.__getitem__
        operations = ("initialize", "append_next_wave", "append_wave", "replay", "inspect")
        with ExitStack() as stack:
            mocks = {name: stack.enter_context(patch.object(seed, name)) for name in operations}
            volume = stack.enter_context(patch.object(generator, "generate_volume", wraps=generator.generate_volume))
            stack.enter_context(patch("sys.stdout", new_callable=io.StringIO))
            spark = MagicMock()
            namespace = {"dbutils": SimpleNamespace(widgets=widgets), "spark": spark,
                         "display": MagicMock()}
            exec(compile(NOTEBOOK.read_text(encoding="utf-8"), str(NOTEBOOK), "exec"), namespace)
        return mocks, spark, volume

    def test_interactive_default_is_preview_only(self):
        mocks, spark, _ = self.run_notebook()
        for operation in mocks.values():
            operation.assert_not_called()
        self.assertEqual(spark.mock_calls, [])

    def test_job_default_initializes_then_appends_one_wave(self):
        mocks, spark, _ = self.run_notebook(operation="append_next")
        mocks["initialize"].assert_called_once_with(spark, "workspace", "energy_trading")
        mocks["append_next_wave"].assert_called_once()
        for name in ("append_wave", "replay", "inspect"):
            mocks[name].assert_not_called()

    def test_selected_wave_and_destination(self):
        mocks, spark, _ = self.run_notebook(operation="append_wave", arrival_batch_id="3", schema="energy_demo")
        mocks["initialize"].assert_called_once_with(spark, "workspace", "energy_demo")
        self.assertEqual(mocks["append_wave"].call_args.args[2:], (3, "workspace", "energy_demo"))
        mocks["append_next_wave"].assert_not_called()

    def test_inspection_does_not_initialize(self):
        mocks, spark, _ = self.run_notebook(operation="inspect")
        mocks["inspect"].assert_called_once_with(spark, "workspace", "energy_trading")
        mocks["initialize"].assert_not_called()

    def test_volume_widgets_are_forwarded(self):
        _, _, volume = self.run_notebook(operation="preview", mode="volume", num_orders="12", seed="7",
                                         duplicate_ratio="0.2", out_of_order_ratio="0.3", wave_size="5")
        volume.assert_called_once_with(num_orders=12, seed=7, duplicate_ratio=0.2,
                                       out_of_order_ratio=0.3, wave_size=5)

    def test_invalid_operation_wave_or_destination_fails_before_initialization(self):
        for values in ({"operation": "reset"}, {"operation": "append_wave", "arrival_batch_id": "999"},
                       {"operation": "append_next", "schema": "default"}, {"mode": "unknown"}):
            with self.subTest(values=values), patch.object(seed, "initialize") as initialize:
                with self.assertRaises(ValueError):
                    self.run_notebook(**values)
                initialize.assert_not_called()


class BronzeResetNotebookTests(unittest.TestCase):
    def run_reset_notebook(self, confirmation):
        values = {"repo_root": str(ROOT), "confirmation": confirmation}
        widgets = MagicMock()
        widgets.text.side_effect = lambda name, default, *args: values.setdefault(name, default)
        widgets.get.side_effect = values.__getitem__
        spark = MagicMock()
        spark.table.return_value.count.return_value = 0
        path = ROOT / "dataops" / "reset_bronze_order_events.py"
        with patch("sys.stdout", new_callable=io.StringIO):
            exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"),
                 {"dbutils": SimpleNamespace(widgets=widgets), "spark": spark})
        return spark

    def test_blank_confirmation_cannot_delete_rows(self):
        with patch.object(seed, "_validate_target") as validate:
            with self.assertRaisesRegex(ValueError, "exact confirmation"):
                self.run_reset_notebook("")
            validate.assert_not_called()

    def test_confirmed_reset_only_deletes_the_configured_bronze(self):
        with patch.object(seed, "_validate_target"):
            spark = self.run_reset_notebook("RESET workspace.energy_trading.bronze_order_events")
        spark.sql.assert_called_once_with("DELETE FROM workspace.energy_trading.bronze_order_events")
        spark.table.assert_called_once_with("workspace.energy_trading.bronze_order_events")
        spark.table.return_value.count.assert_called_once()


if __name__ == "__main__":
    unittest.main()
