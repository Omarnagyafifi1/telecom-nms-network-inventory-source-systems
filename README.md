# Telecom NMS and Network Inventory source demo

This project creates two raw source-system schemas in SQL Server and generates
large, reproducible synthetic datasets for SQL Server, Spark, Hive, or other
Parquet/CSV readers.

The attached guide lists candidate NMS and inventory source fields. Its DWH
relationships, dimensions, facts, and KPI formulas are reference material for a
later warehouse stage; they are not created as source-system tables here.

## Files

- source_systems.sql creates nms and inventory tables in the current SQL Server database.
- config.json controls row counts, dates, output format, seed, and batching.
- generate_source_data.py streams synthetic records to CSV and/or partitioned
  Parquet. It can also insert the same rows into SQL Server in batches.
- quality_checks.sql reports row and candidate-field defect percentages after
  the DDL and data have been loaded into SQL Server.
- quality_manifest.csv and quality_summary.json report intentionally dirty
  rows and the affected fields. They are generated with the datasets and are
  not part of either source schema.
- pipeline_audit_log.csv is the project-wide execution history. This generator
  appends one row with the same columns for each success or failure.

## Setup and run

Install dependencies:

    py -m pip install -r requirements.txt

Create the target database in SQL Server, then run source_systems.sql in that
database. The script creates the nms and inventory schemas and their tables.

Generate the configured 10 million PM rows plus the other source data:

    py generate_source_data.py

The default destination is output/source_data beside config.json. Change the
counts, date window, seed, output format, or batch size in config.json before
running. Choose a destination path that does not already exist. The generator
writes into a temporary sibling directory and publishes the finished directory
with one rename after all files and the quality summary are complete. A failed
generation removes its temporary output, so readers do not mistake an
incomplete run for a finished dataset.

Each run appends a row to pipeline_audit_log.csv beside config.json. Existing
pipeline rows stay in place. Use `--audit-log-path` to select another CSV with
the same header, for example a shared project log. The log records the run ID,
pipeline/source names, UTC start and end times, status, processed/failed row
counts, last successful step, failed step, error text, and retry count. It helps
the team check whether a pipeline ran, how much it handled, where it stopped,
and whether someone should investigate or rerun it. The current generator does
not automatically retry failed runs, so retry_count remains zero. A CSV log is
suitable for a project demo or a single shared file; for concurrent production
pipelines across machines, use a central database or observability service.
records_failed counts rows in a failed SQL Server insert batch when that count
is known; a configuration or file-output error can have zero failed rows even
though the pipeline status is FAILED.

To load the generated rows into an already-created SQL Server database, set the
server/database options in config.json and run:

    py generate_source_data.py --load-sqlserver

The SQL Server loader uses Windows integrated authentication by default. For
SQL authentication, set trusted_connection to false and provide SQLSERVER_UID
and SQLSERVER_PASSWORD as environment variables. It uses pyodbc fast batch
insertion; it does not create the database or execute DDL. TLS certificate
validation is enabled by default. For a local SQL Server with a self-signed
certificate, set trust_server_certificate to true only for that local demo.

The SQL Server path is an initial-load mode: all nine target source tables must
be empty before loading. The loader acquires a database-scoped exclusive
application lock before checking them, preventing two copies of this loader
from starting at the same time. Inserts are sent in batches, then committed as
one transaction after generation finishes. A failed generation or SQL insert
rolls back the whole SQL transaction; it does not leave a partial load. Because
the transaction covers the full dataset, size the SQL Server transaction log
and free disk for the configured volume. After a successful load the tables
contain data, so a fresh full load requires an intentional operator-managed
reset. The audit log records the failure step and affected row counts. This
lock coordinates copies of this loader; other ingestion tools must use the
same lock resource to coordinate with it.

The finished CSV/Parquet output is published before the SQL transaction commits.
If the final SQL commit fails, the output folder still contains a complete
generated dataset and the audit row reports `SQLSERVER_COMMIT` as the failed
step. Choose another output path for a retry; the script does not delete a
published dataset automatically.

To use a smaller dataset for a demo, lower the table counts in config.json.
For example, setting PM to 10,000 and the remaining event/master counts to
small values is enough to inspect all output formats without producing the
default large dataset.

## Data quality behavior

dirty_record_rate selects approximately 30% of rows for injected defects.
bad_value_rate is the target share of all defect-eligible non-key field values
to corrupt across the dataset. Defects stay inside the dirty rows. With both
defaults set to 30%, every defect-eligible field in a selected dirty row is
corrupted, giving approximately 30% dirty rows and 30% corrupted eligible
values overall. The summary reports overall and within-dirty-row denominators.

Injected examples include missing values, duplicate business identifiers,
orphan references, invalid code values, invalid measurements or coordinates,
and reversed or inconsistent timestamps. Only source_row_id is a required
technical key. Business constraints are intentionally absent so bad source
records can land unchanged.

Parquet data is written under output/source_data/parquet/<schema>/<table>/
and partitioned by event month. CSV files are under
output/source_data/csv/<schema>/. The quality manifest has one row per dirty
source row and identifies issue types and affected field names.

## Validate

Run the small automated suite:

    py -m unittest discover -s tests -v

The tests use temporary directories and reduced counts. They check row counts,
repeatability, Parquet schema/partition readability, the quality manifest, and
the achieved defect rates. They do not need a SQL Server connection. After a
SQL Server load, run quality_checks.sql to calculate the same rates from the
raw source tables.
