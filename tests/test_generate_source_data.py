import csv
import json
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow.dataset as ds

import generate_source_data as generator


def small_config(output_format="both"):
    return {
        "seed": 42,
        "format": output_format,
        "batch_size": 37,
        "start_time": "2026-01-01T00:00:00",
        "days": 30,
        "measurement_period_sec": 900,
        "dirty_record_rate": 0.30,
        "bad_value_rate": 0.30,
        "counts": {
            "site": 24,
            "network_element": 45,
            "cell": 90,
            "geographic_area": 12,
            "coverage_area": 24,
            "cell_coverage": 120,
            "pm_measurement": 900,
            "alarm_event": 300,
            "maintenance_work_order": 150,
        },
    }


class GeneratorTests(unittest.TestCase):
    def test_row_counts_manifest_and_quality_rates(self):
        config = small_config()
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "generated"
            summary = generator.generate(config, output)

            expected = sum(config["counts"].values())
            self.assertEqual(summary["totals"]["rows"], expected)
            self.assertGreater(summary["totals"]["dirty_rows"], 0)
            self.assertAlmostEqual(
                summary["totals"]["dirty_record_rate_actual"], 0.30, delta=0.08
            )
            self.assertAlmostEqual(
                summary["totals"]["corrupted_value_rate_over_all_eligible_values"],
                0.30,
                delta=0.08,
            )

            with (output / "quality_manifest.csv").open(encoding="utf-8") as stream:
                manifest = list(csv.DictReader(stream))
            self.assertEqual(len(manifest), summary["totals"]["dirty_rows"])
            self.assertTrue(all(row["source_row_id"] for row in manifest))
            self.assertTrue(any(row["affected_fields"] for row in manifest))

    def test_parquet_is_partitioned_and_readable(self):
        config = small_config("parquet")
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "generated"
            generator.generate(config, output)
            pm_path = output / "parquet" / "nms" / "pm_measurement"
            dataset = ds.dataset(pm_path, format="parquet", partitioning="hive")
            self.assertEqual(dataset.count_rows(), config["counts"]["pm_measurement"])
            self.assertIn("measurement_start_time", dataset.schema.names)
            partitions = list(pm_path.glob("event_month=*/part-*.parquet"))
            self.assertGreaterEqual(len(partitions), 1)

    def test_same_seed_produces_identical_csv_and_manifest(self):
        config = small_config("csv")
        with tempfile.TemporaryDirectory() as temporary:
            first = Path(temporary) / "first"
            second = Path(temporary) / "second"
            generator.generate(config, first)
            generator.generate(config, second)
            for relative in (
                Path("csv/nms/pm_measurement.csv"),
                Path("csv/inventory/site.csv"),
                Path("quality_manifest.csv"),
            ):
                self.assertEqual(
                    (first / relative).read_bytes(),
                    (second / relative).read_bytes(),
                )

    def test_output_path_must_not_exist(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "existing"
            output.mkdir()
            (output / "keep.txt").write_text("safe", encoding="utf-8")
            with self.assertRaises(FileExistsError):
                generator.generate(small_config("csv"), output)
            self.assertEqual((output / "keep.txt").read_text(encoding="utf-8"), "safe")

    def test_failed_generation_removes_unpublished_staging_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "generated"
            with patch.object(
                generator,
                "_table_row_stream",
                side_effect=RuntimeError("synthetic row failure"),
            ):
                with self.assertRaisesRegex(RuntimeError, "synthetic row failure"):
                    generator.generate(small_config("csv"), output)
            self.assertFalse(output.exists())
            self.assertEqual(list(root.glob(".generated.staging-*")), [])

    def test_sql_loader_acquires_lock_before_empty_table_preflight(self):
        class FakeCursor:
            def __init__(self, nonempty_table=False):
                self.statements = []
                self.next_result = None
                self.fast_executemany = False
                self.closed = False
                self.nonempty_table = nonempty_table

            def execute(self, statement, *parameters):
                self.statements.append((statement, parameters))
                if "sp_getapplock" in statement:
                    self.next_result = (0,)
                elif self.nonempty_table and statement.startswith("SELECT TOP"):
                    self.next_result = (1,)
                else:
                    self.next_result = None
                return self

            def fetchone(self):
                return self.next_result

            def executemany(self, statement, values):
                self.statements.append((statement, values))

            def close(self):
                self.closed = True

        class FakeConnection:
            def __init__(self, nonempty_table=False):
                self.fake_cursor = FakeCursor(nonempty_table=nonempty_table)
                self.closed = False
                self.commit_calls = 0
                self.rollback_calls = 0

            def cursor(self):
                return self.fake_cursor

            def rollback(self):
                self.rollback_calls += 1

            def commit(self):
                self.commit_calls += 1

            def close(self):
                self.closed = True

        connection = FakeConnection()
        fake_pyodbc = types.SimpleNamespace(
            connect=lambda *args, **kwargs: connection
        )
        settings = {
            "database": "TelecomSourceDemo",
            "application_lock_resource": "TelecomSourceDemo:source-initial-load",
            "application_lock_timeout_ms": 30000,
        }
        with patch.dict(sys.modules, {"pyodbc": fake_pyodbc}):
            loader = generator.SqlServerBatchLoader(settings, batch_size=1)
            loader.open()
            self.assertIn("sp_getapplock", connection.fake_cursor.statements[0][0])
            self.assertEqual(len(connection.fake_cursor.statements), len(generator.TABLE_ORDER) + 1)
            self.assertEqual(connection.commit_calls, 1)  # preflight only
            site_row = {column: None for column in generator.TABLE_COLUMNS["site"]}
            site_row["source_row_id"] = 1
            loader.add("site", site_row)
            self.assertEqual(connection.commit_calls, 1)  # batch flush stays uncommitted
            loader.close(commit_pending=True)
        self.assertTrue(connection.fake_cursor.closed)
        self.assertTrue(connection.closed)
        self.assertEqual(connection.commit_calls, 2)  # one final all-table commit

        rollback_connection = FakeConnection()
        fake_pyodbc.connect = lambda *args, **kwargs: rollback_connection
        with patch.dict(sys.modules, {"pyodbc": fake_pyodbc}):
            loader = generator.SqlServerBatchLoader(settings, batch_size=1)
            loader.open()
            site_row = {column: None for column in generator.TABLE_COLUMNS["site"]}
            site_row["source_row_id"] = 2
            loader.add("site", site_row)
            loader.close(commit_pending=False)
        self.assertEqual(rollback_connection.commit_calls, 1)  # preflight only
        self.assertEqual(rollback_connection.rollback_calls, 1)
        self.assertTrue(rollback_connection.closed)

        nonempty_connection = FakeConnection(nonempty_table=True)
        fake_pyodbc.connect = lambda *args, **kwargs: nonempty_connection
        with patch.dict(sys.modules, {"pyodbc": fake_pyodbc}):
            loader = generator.SqlServerBatchLoader(settings, batch_size=1)
            with self.assertRaisesRegex(RuntimeError, r"\[inventory\].*\[site\]"):
                loader.open()
        self.assertTrue(nonempty_connection.fake_cursor.closed)
        self.assertTrue(nonempty_connection.closed)

    def test_audit_errors_redact_credentials(self):
        message = generator._safe_error_message(
            RuntimeError("connect failed UID={demo user};PWD={top secret};")
        )
        self.assertIn("UID=[REDACTED]", message)
        self.assertIn("PWD=[REDACTED]", message)
        self.assertNotIn("top secret", message)

    def test_config_rejects_non_finite_rates_and_fractional_counts(self):
        config = small_config("csv")
        config["bad_value_rate"] = float("nan")
        with self.assertRaisesRegex(ValueError, "bad_value_rate"):
            generator.validate_config(config)
        config = small_config("csv")
        config["counts"]["site"] = 2.5
        with self.assertRaisesRegex(ValueError, "counts.site"):
            generator.validate_config(config)

    def test_main_appends_success_and_failure_to_shared_audit_log(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            audit_path = root / "pipeline_audit_log.csv"
            original_row = {
                "run_id": "RUN001",
                "pipeline_name": "CRM_Ingestion",
                "source_system": "CRM",
                "start_time": "2026-12-27 09:00:00",
                "end_time": "2026-12-27 09:00:12",
                "duration_seconds": "12",
                "run_status": "SUCCESS",
                "records_processed": "1000",
                "records_failed": "0",
                "last_successful_step": "CRM_INGESTION",
                "failed_step": "",
                "error_message": "",
                "retry_count": "0",
            }
            with audit_path.open("w", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=generator.AUDIT_FIELDS)
                writer.writeheader()
                writer.writerow(original_row)

            config = small_config("csv")
            config["output_dir"] = "generated"
            config["audit_log_path"] = str(audit_path)
            config_path = root / "config.json"
            config_path.write_text(json.dumps(config), encoding="utf-8")

            self.assertEqual(generator.main(["--config", str(config_path)]), 0)
            with audit_path.open(newline="", encoding="utf-8") as stream:
                loaded_rows = list(csv.DictReader(stream))
            self.assertEqual(len(loaded_rows), 2)
            self.assertEqual(loaded_rows[0], original_row)
            self.assertEqual(loaded_rows[1]["pipeline_name"], "Telecom_Source_Generation")
            self.assertEqual(loaded_rows[1]["source_system"], "NMS+Inventory")
            self.assertEqual(loaded_rows[1]["run_status"], "SUCCESS")
            self.assertEqual(
                int(loaded_rows[1]["records_processed"]), sum(config["counts"].values())
            )
            self.assertEqual(loaded_rows[1]["failed_step"], "")

            output = root / "generated"
            (output / "keep.txt").write_text("existing", encoding="utf-8")
            self.assertEqual(generator.main(["--config", str(config_path)]), 2)
            with audit_path.open(newline="", encoding="utf-8") as stream:
                loaded_rows = list(csv.DictReader(stream))
            self.assertEqual(len(loaded_rows), 3)
            self.assertEqual(loaded_rows[2]["run_status"], "FAILED")
            self.assertEqual(loaded_rows[2]["failed_step"], "GENERATE_SOURCE_DATA")
            self.assertIn("FileExistsError", loaded_rows[2]["error_message"])

    def test_audit_log_rejects_incompatible_header(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "audit.csv"
            path.write_text("run_id,wrong_header\n", encoding="utf-8")
            record = {field: "" for field in generator.AUDIT_FIELDS}
            with self.assertRaisesRegex(ValueError, "header does not match"):
                generator.append_pipeline_audit_record(path, record)

    def test_ddl_columns_match_generator(self):
        ddl_path = Path(__file__).resolve().parents[1] / "source_systems.sql"
        ddl = ddl_path.read_text(encoding="utf-8")
        for table, columns in generator.TABLE_COLUMNS.items():
            schema = generator.SCHEMA_FOR_TABLE[table]
            match = re.search(
                rf"CREATE TABLE\s+{schema}\.{table}\s*\((.*?)\n\s*\);",
                ddl,
                flags=re.IGNORECASE | re.DOTALL,
            )
            self.assertIsNotNone(match, f"Missing DDL for {schema}.{table}")
            ddl_columns = re.findall(
                r"^\s*([A-Za-z_][A-Za-z_0-9]*)\s+(?:BIGINT|INT|DATE|"
                r"DATETIME2|DECIMAL|BIT|NVARCHAR)\b",
                match.group(1),
                flags=re.IGNORECASE | re.MULTILINE,
            )
            self.assertEqual(tuple(ddl_columns), columns, f"{schema}.{table}")

    def test_sql_quality_checks_cover_all_source_tables(self):
        path = Path(__file__).resolve().parents[1] / "quality_checks.sql"
        query = path.read_text(encoding="utf-8")
        for table, schema in generator.SCHEMA_FOR_TABLE.items():
            self.assertIn(f"{schema}.{table}", query)


if __name__ == "__main__":
    unittest.main()
