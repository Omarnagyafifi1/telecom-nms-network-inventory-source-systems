import csv
import json
import re
import tempfile
import unittest
from pathlib import Path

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

    def test_output_directory_must_be_empty(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "existing"
            output.mkdir()
            (output / "keep.txt").write_text("safe", encoding="utf-8")
            with self.assertRaises(FileExistsError):
                generator.generate(small_config("csv"), output)
            self.assertEqual((output / "keep.txt").read_text(encoding="utf-8"), "safe")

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
