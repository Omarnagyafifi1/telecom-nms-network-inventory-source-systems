#!/usr/bin/env python3
"""Generate reproducible NMS and network-inventory source data."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import random
import re
import shutil
import sys
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterable, Iterator, Mapping, Sequence

try:
    import fcntl
except ImportError:
    fcntl = None

try:
    import msvcrt
except ImportError:
    msvcrt = None

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    pa = None
    pq = None


LOGGER = logging.getLogger("telecom_source_generator")
AUDIT_FIELDS = (
    "run_id", "pipeline_name", "source_system", "start_time", "end_time",
    "duration_seconds", "run_status", "records_processed", "records_failed",
    "last_successful_step", "failed_step", "error_message", "retry_count",
)


@dataclass
class PipelineRunContext:
    run_id: str
    start_time: datetime
    current_step: str = "CONFIGURATION"
    last_successful_step: str = ""
    records_processed: int = 0
    records_failed: int = 0
    retry_count: int = 0


VENDORS = ("Huawei", "Ericsson", "Nokia")
TECHNOLOGIES = ("2G", "3G", "4G", "5G")
GOVERNORATES = (
    "Cairo", "Giza", "Alexandria", "Dakahlia", "Red Sea",
    "South Sinai", "Aswan", "Assiut",
)
SCHEMA_FOR_TABLE = {
    "site": "inventory",
    "network_element": "inventory",
    "cell": "inventory",
    "geographic_area": "inventory",
    "coverage_area": "inventory",
    "cell_coverage": "inventory",
    "pm_measurement": "nms",
    "alarm_event": "nms",
    "maintenance_work_order": "nms",
}
TABLE_ORDER = tuple(SCHEMA_FOR_TABLE)

TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "site": (
        "source_row_id", "source_system", "site_id", "tower_id", "site_name",
        "site_type", "latitude", "longitude", "address", "city", "district",
        "governorate", "region_id", "site_status", "installation_date",
        "commissioning_date", "decommissioning_date", "load_timestamp",
    ),
    "network_element": (
        "source_row_id", "source_system", "ne_id", "ne_type", "vendor",
        "model", "software_version", "site_id", "parent_ne_id",
        "operational_state", "administrative_state", "installation_date",
        "retirement_date", "load_timestamp",
    ),
    "cell": (
        "source_row_id", "source_system", "cell_id", "local_cell_id",
        "global_cell_id", "site_id", "ne_id", "sector_id", "technology",
        "frequency_band", "bandwidth_mhz", "pci", "tac", "earfcn", "nrarfcn",
        "channel_number", "azimuth", "tilt", "operational_state", "load_timestamp",
    ),
    "geographic_area": (
        "source_row_id", "source_system", "area_id", "area_name", "area_type",
        "parent_area_id", "city", "district", "governorate", "region_id",
        "geometry_wkt", "load_timestamp",
    ),
    "coverage_area": (
        "source_row_id", "source_system", "coverage_id", "area_id",
        "coverage_type", "technology", "signal_threshold", "effective_from",
        "effective_to", "max_capacity", "mimo_configuration",
        "supported_services", "load_timestamp",
    ),
    "cell_coverage": (
        "source_row_id", "source_system", "cell_id", "coverage_id",
        "coverage_fraction", "coverage_source", "valid_from", "valid_to",
        "load_timestamp",
    ),
    "pm_measurement": (
        "source_row_id", "source_system", "source_record_id",
        "managed_object_id", "cell_id", "ne_id", "vendor", "technology",
        "measurement_start_time", "measurement_end_time",
        "measurement_period_sec", "dl_prb_used", "dl_prb_available",
        "ul_prb_used", "ul_prb_available", "rrc_attempts", "rrc_successes",
        "bearer_attempts", "bearer_successes", "abnormal_release_count",
        "active_erab_time_sec", "handover_attempts", "handover_successes",
        "dl_data_volume_bytes", "ul_data_volume_bytes", "total_packets",
        "lost_packets", "unavailable_time_sec", "load_timestamp",
    ),
    "alarm_event": (
        "source_row_id", "source_system", "alarm_id", "notification_id",
        "managed_object_id", "object_class", "alarm_type", "probable_cause",
        "specific_problem", "perceived_severity", "raised_time", "changed_time",
        "cleared_time", "ack_state", "ack_time", "service_affecting",
        "is_root_cause", "correlated_alarm_ids", "load_timestamp",
    ),
    "maintenance_work_order": (
        "source_row_id", "source_system", "work_order_id", "maintenance_id",
        "resource_id", "site_id", "maintenance_type", "maintenance_reason",
        "is_planned", "planned_start_time", "planned_end_time",
        "actual_start_time", "actual_end_time", "maintenance_status",
        "service_affecting", "downtime_minutes", "technician_id",
        "completion_status", "load_timestamp",
    ),
}

DATETIME_FIELDS = {
    "load_timestamp", "effective_from", "effective_to", "valid_from", "valid_to",
    "measurement_start_time", "measurement_end_time", "raised_time", "changed_time",
    "cleared_time", "ack_time", "planned_start_time", "planned_end_time",
    "actual_start_time", "actual_end_time",
}
DATE_FIELDS = {
    "installation_date", "commissioning_date", "decommissioning_date",
    "retirement_date",
}
BOOLEAN_FIELDS = {"is_planned", "service_affecting", "is_root_cause"}
FLOAT_FIELDS = {
    "latitude", "longitude", "bandwidth_mhz", "azimuth", "tilt",
    "signal_threshold", "max_capacity", "coverage_fraction", "downtime_minutes",
}
STRING_FIELDS = {
    "source_system", "site_id", "tower_id", "site_name", "site_type", "address",
    "city", "district", "governorate", "region_id", "site_status", "ne_id",
    "ne_type", "vendor", "model", "software_version", "parent_ne_id",
    "administrative_state", "cell_id", "local_cell_id", "global_cell_id",
    "technology", "frequency_band",
    "operational_state", "area_id", "area_name", "area_type", "parent_area_id",
    "geometry_wkt", "coverage_id", "coverage_type", "mimo_configuration",
    "supported_services", "coverage_source", "source_record_id",
    "managed_object_id", "alarm_id", "notification_id", "object_class",
    "alarm_type", "probable_cause", "specific_problem", "perceived_severity",
    "ack_state", "correlated_alarm_ids", "work_order_id", "maintenance_id",
    "resource_id", "maintenance_type", "maintenance_reason",
    "maintenance_status", "technician_id", "completion_status",
}


@dataclass(frozen=True)
class QualityRule:
    field: str
    issue_type: str
    mutate: Callable[[dict[str, object], random.Random], None]


def _set(field: str, value: object) -> Callable[[dict[str, object], random.Random], None]:
    def mutate(row: dict[str, object], _rng: random.Random) -> None:
        row[field] = value
    return mutate


def _duplicate(field: str, prefix: str) -> Callable[[dict[str, object], random.Random], None]:
    return _set(field, f"{prefix}-DUPLICATE")


def _orphan(field: str) -> Callable[[dict[str, object], random.Random], None]:
    return _set(field, f"ORPHAN-{field.upper()}")


def _reverse_dates(
    start_field: str, end_field: str
) -> Callable[[dict[str, object], random.Random], None]:
    def mutate(row: dict[str, object], _rng: random.Random) -> None:
        start = row.get(start_field)
        if isinstance(start, (datetime, date)):
            row[end_field] = start - timedelta(days=1)
        else:
            row[start_field], row[end_field] = row.get(end_field), row.get(start_field)
    return mutate


def _pm_counter(row: dict[str, object], _rng: random.Random) -> None:
    row["dl_prb_used"] = int(row.get("dl_prb_available") or 0) + 100


def _pm_period(row: dict[str, object], _rng: random.Random) -> None:
    row["measurement_period_sec"] = -900


def _cell_pci(row: dict[str, object], _rng: random.Random) -> None:
    row["pci"] = 700


def _cell_bandwidth(row: dict[str, object], _rng: random.Random) -> None:
    row["bandwidth_mhz"] = -20.0


def _bad_geometry(row: dict[str, object], _rng: random.Random) -> None:
    row["geometry_wkt"] = "POLYGON((not valid geometry))"


def _coverage_fraction(row: dict[str, object], _rng: random.Random) -> None:
    row["coverage_fraction"] = 1.75


def _negative_capacity(row: dict[str, object], _rng: random.Random) -> None:
    row["max_capacity"] = -100.0


def _alarm_times(row: dict[str, object], _rng: random.Random) -> None:
    raised = row.get("raised_time")
    if isinstance(raised, datetime):
        row["cleared_time"] = raised - timedelta(hours=1)


def _ack_before_raise(row: dict[str, object], _rng: random.Random) -> None:
    raised = row.get("raised_time")
    if isinstance(raised, datetime):
        row["ack_time"] = raised - timedelta(minutes=5)


def _negative_downtime(row: dict[str, object], _rng: random.Random) -> None:
    row["downtime_minutes"] = -15.0


QUALITY_RULES: dict[str, tuple[QualityRule, ...]] = {
    "site": (
        QualityRule("site_id", "duplicate_business_key", _duplicate("site_id", "SITE")),
        QualityRule("site_name", "missing_value", _set("site_name", None)),
        QualityRule("site_type", "invalid_domain", _set("site_type", "UNKNOWN_SITE_KIND")),
        QualityRule("latitude", "out_of_range", _set("latitude", 250.0)),
        QualityRule("site_status", "invalid_domain", _set("site_status", "OPERATIONALISH")),
        QualityRule("decommissioning_date", "temporal_inconsistency",
                    _reverse_dates("installation_date", "decommissioning_date")),
    ),
    "network_element": (
        QualityRule("ne_id", "duplicate_business_key", _duplicate("ne_id", "NE")),
        QualityRule("site_id", "broken_reference", _orphan("site_id")),
        QualityRule("ne_type", "invalid_domain", _set("ne_type", "ROUTERISH")),
        QualityRule("vendor", "invalid_domain", _set("vendor", "UnknownVendor")),
        QualityRule("operational_state", "invalid_domain",
                    _set("operational_state", "PARTLY_ENABLED")),
        QualityRule("retirement_date", "temporal_inconsistency",
                    _reverse_dates("installation_date", "retirement_date")),
    ),
    "cell": (
        QualityRule("cell_id", "duplicate_business_key", _duplicate("cell_id", "CELL")),
        QualityRule("site_id", "broken_reference", _orphan("site_id")),
        QualityRule("ne_id", "broken_reference", _orphan("ne_id")),
        QualityRule("technology", "invalid_domain", _set("technology", "6G")),
        QualityRule("bandwidth_mhz", "out_of_range", _cell_bandwidth),
        QualityRule("pci", "out_of_range", _cell_pci),
    ),
    "geographic_area": (
        QualityRule("area_id", "duplicate_business_key", _duplicate("area_id", "AREA")),
        QualityRule("parent_area_id", "broken_reference", _orphan("parent_area_id")),
        QualityRule("area_type", "invalid_domain", _set("area_type", "PLANET")),
        QualityRule("geometry_wkt", "invalid_geometry", _bad_geometry),
    ),
    "coverage_area": (
        QualityRule("coverage_id", "duplicate_business_key",
                    _duplicate("coverage_id", "COVERAGE")),
        QualityRule("area_id", "broken_reference", _orphan("area_id")),
        QualityRule("coverage_type", "invalid_domain", _set("coverage_type", "EVERYWHERE")),
        QualityRule("signal_threshold", "out_of_range",
                    _set("signal_threshold", 999.0)),
        QualityRule("effective_to", "temporal_inconsistency",
                    _reverse_dates("effective_from", "effective_to")),
        QualityRule("max_capacity", "out_of_range", _negative_capacity),
    ),
    "cell_coverage": (
        QualityRule("cell_id", "broken_reference", _orphan("cell_id")),
        QualityRule("coverage_id", "broken_reference", _orphan("coverage_id")),
        QualityRule("coverage_fraction", "out_of_range", _coverage_fraction),
        QualityRule("coverage_source", "invalid_domain",
                    _set("coverage_source", "IMAGINARY_SOURCE")),
        QualityRule("valid_to", "temporal_inconsistency",
                    _reverse_dates("valid_from", "valid_to")),
    ),
    "pm_measurement": (
        QualityRule("source_record_id", "duplicate_business_key",
                    _duplicate("source_record_id", "PM")),
        QualityRule("cell_id", "broken_reference", _orphan("cell_id")),
        QualityRule("vendor", "invalid_domain", _set("vendor", "UnknownVendor")),
        QualityRule("measurement_period_sec", "out_of_range", _pm_period),
        QualityRule("dl_prb_used", "out_of_range", _pm_counter),
        QualityRule("measurement_end_time", "temporal_inconsistency",
                    _reverse_dates("measurement_start_time", "measurement_end_time")),
    ),
    "alarm_event": (
        QualityRule("alarm_id", "duplicate_business_key",
                    _duplicate("alarm_id", "ALARM")),
        QualityRule("managed_object_id", "broken_reference", _orphan("managed_object_id")),
        QualityRule("object_class", "invalid_domain", _set("object_class", "Satellite")),
        QualityRule("perceived_severity", "invalid_domain", _set("perceived_severity", "URGENTISH")),
        QualityRule("cleared_time", "temporal_inconsistency", _alarm_times),
        QualityRule("ack_time", "temporal_inconsistency", _ack_before_raise),
    ),
    "maintenance_work_order": (
        QualityRule("work_order_id", "duplicate_business_key",
                    _duplicate("work_order_id", "WO")),
        QualityRule("resource_id", "broken_reference", _orphan("resource_id")),
        QualityRule("maintenance_status", "invalid_domain",
                    _set("maintenance_status", "MOSTLY_DONE")),
        QualityRule("planned_end_time", "temporal_inconsistency",
                    _reverse_dates("planned_start_time", "planned_end_time")),
        QualityRule("downtime_minutes", "out_of_range", _negative_downtime),
        QualityRule("site_id", "missing_value", _set("site_id", None)),
    ),
}


def _parse_datetime(value: str, key: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid {key}: expected ISO datetime, got {value!r}") from exc
    if parsed.tzinfo is not None:
        raise ValueError(f"{key} must be timezone-naive; timestamps are simulated as UTC.")
    return parsed


def validate_config(config: Mapping[str, object]) -> None:
    required = (
        "seed", "format", "batch_size", "start_time", "days",
        "measurement_period_sec", "dirty_record_rate", "bad_value_rate", "counts",
    )
    missing = [key for key in required if key not in config]
    if missing:
        raise ValueError(f"Missing config keys: {', '.join(missing)}")
    if not isinstance(config["format"], str) or config["format"] not in {
        "csv", "parquet", "both"
    }:
        raise ValueError("format must be csv, parquet, or both")

    def require_integer(name: str, value: object, minimum: int) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
            raise ValueError(f"{name} must be an integer greater than or equal to {minimum}")
        return value

    require_integer("seed", config["seed"], 0)
    require_integer("batch_size", config["batch_size"], 1)
    require_integer("days", config["days"], 1)
    require_integer("measurement_period_sec", config["measurement_period_sec"], 1)
    for key in ("dirty_record_rate", "bad_value_rate"):
        value = config[key]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{key} must be a finite number between 0 and 1")
        rate = float(value)
        if not math.isfinite(rate) or not 0 <= rate <= 1:
            raise ValueError(f"{key} must be between 0 and 1")
    if float(config["bad_value_rate"]) > float(config["dirty_record_rate"]):
        raise ValueError(
            "bad_value_rate cannot exceed dirty_record_rate when cell defects "
            "must stay inside dirty rows"
        )
    counts = config["counts"]
    if not isinstance(counts, Mapping):
        raise ValueError("counts must be an object")
    missing_counts = [name for name in TABLE_ORDER if name not in counts]
    if missing_counts:
        raise ValueError(f"Missing table counts: {', '.join(missing_counts)}")
    for name in TABLE_ORDER:
        require_integer(f"counts.{name}", counts[name], 0)
    for name in ("site", "network_element", "cell", "geographic_area", "coverage_area"):
        require_integer(f"counts.{name}", counts[name], 1)
    _parse_datetime(str(config["start_time"]), "start_time")
    for name in ("output_dir", "audit_log_path"):
        if name in config and (
            not isinstance(config[name], str) or not config[name].strip()
        ):
            raise ValueError(f"{name} must be a non-empty string")


def load_config(config_path: Path) -> dict[str, object]:
    with config_path.open("r", encoding="utf-8") as stream:
        config = json.load(stream)
    if not isinstance(config, dict):
        raise ValueError("Config file root must be a JSON object")
    validate_config(config)
    return config


def _load_timestamp(config: Mapping[str, object]) -> datetime:
    return _parse_datetime(str(config["start_time"]), "start_time") + timedelta(
        days=int(config["days"])
    )


def _site_rows(config: Mapping[str, object], rng: random.Random) -> list[dict[str, object]]:
    count = int(config["counts"]["site"])  # type: ignore[index]
    start = _parse_datetime(str(config["start_time"]), "start_time").date()
    rows = []
    for index in range(1, count + 1):
        governorate = GOVERNORATES[(index - 1) % len(GOVERNORATES)]
        rows.append({
            "source_system": "NETWORK_INVENTORY",
            "site_id": f"SITE-{index:05d}",
            "tower_id": f"TOWER-{index:05d}",
            "site_name": f"{governorate} Telecom Site {index:04d}",
            "site_type": ("Macro", "Micro", "Rooftop", "Indoor")[(index - 1) % 4],
            "latitude": round(rng.uniform(22.0, 31.5), 7),
            "longitude": round(rng.uniform(25.0, 35.0), 7),
            "address": f"{index} Network Road",
            "city": governorate,
            "district": f"District {(index % 20) + 1:02d}",
            "governorate": governorate,
            "region_id": f"REGION-{(index % 8) + 1:02d}",
            "site_status": ("Active", "Active", "Planned", "Retired")[(index - 1) % 4],
            "installation_date": start - timedelta(days=365 + (index % 800)),
            "commissioning_date": start - timedelta(days=300 + (index % 750)),
            "decommissioning_date": None,
            "load_timestamp": _load_timestamp(config),
        })
    return rows


def _network_element_rows(
    config: Mapping[str, object], sites: Sequence[Mapping[str, object]], rng: random.Random
) -> list[dict[str, object]]:
    count = int(config["counts"]["network_element"])  # type: ignore[index]
    start = _parse_datetime(str(config["start_time"]), "start_time").date()
    rows = []
    for index in range(1, count + 1):
        site = sites[(index - 1) % len(sites)]
        vendor = VENDORS[(index - 1) % len(VENDORS)]
        rows.append({
            "source_system": "NETWORK_INVENTORY",
            "ne_id": f"NE-{index:06d}",
            "ne_type": ("eNodeB", "gNodeB", "BBU", "RRU")[(index - 1) % 4],
            "vendor": vendor,
            "model": f"{vendor}-MODEL-{(index % 15) + 1:02d}",
            "software_version": f"{(index % 8) + 1}.2.{index % 10}",
            "site_id": site["site_id"],
            "parent_ne_id": f"NE-{index - 1:06d}" if index > 1 and index % 3 == 0 else None,
            "operational_state": "Enabled" if index % 17 else "Failed",
            "administrative_state": "Unlocked" if index % 19 else "Locked",
            "installation_date": start - timedelta(days=100 + index % 1000),
            "retirement_date": None,
            "load_timestamp": _load_timestamp(config),
        })
    return rows


def _cell_rows(
    config: Mapping[str, object],
    sites: Sequence[Mapping[str, object]],
    elements: Sequence[Mapping[str, object]],
    rng: random.Random,
) -> list[dict[str, object]]:
    count = int(config["counts"]["cell"])  # type: ignore[index]
    rows = []
    for index in range(1, count + 1):
        element = elements[(index - 1) % len(elements)]
        site = sites[(index - 1) % len(sites)]
        technology = TECHNOLOGIES[(index - 1) % len(TECHNOLOGIES)]
        band, bandwidth = {
            "2G": ("GSM900", 0.2),
            "3G": ("UMTS2100", 5.0),
            "4G": ("LTE1800", 20.0),
            "5G": ("NR3500", 100.0),
        }[technology]
        rows.append({
            "source_system": "NETWORK_INVENTORY",
            "cell_id": f"CELL-{index:07d}",
            "local_cell_id": str((index % 256) + 1),
            "global_cell_id": f"EGY-{technology}-{index:07d}",
            "site_id": element["site_id"],
            "ne_id": element["ne_id"],
            "sector_id": ((index - 1) % 3) + 1,
            "technology": technology,
            "frequency_band": band,
            "bandwidth_mhz": bandwidth,
            "pci": index % 504,
            "tac": 1000 + index % 60000,
            "earfcn": 1800 + index % 2000,
            "nrarfcn": 620000 + index % 50000 if technology == "5G" else None,
            "channel_number": 1 + index % 100,
            "azimuth": float((index * 120) % 360),
            "tilt": float((index % 12) + 1),
            "operational_state": "Enabled" if index % 31 else "Disabled",
            "load_timestamp": _load_timestamp(config),
        })
    return rows


def _geographic_rows(
    config: Mapping[str, object], rng: random.Random
) -> list[dict[str, object]]:
    count = int(config["counts"]["geographic_area"])  # type: ignore[index]
    rows = []
    for index in range(1, count + 1):
        governorate = GOVERNORATES[(index - 1) % len(GOVERNORATES)]
        west = 25.0 + (index % 70) * 0.1
        south = 22.0 + (index % 60) * 0.1
        east = west + 0.05
        north = south + 0.05
        geometry = f"POLYGON(({west} {south},{east} {south},{east} {north},{west} {north},{west} {south}))"
        rows.append({
            "source_system": "NETWORK_INVENTORY",
            "area_id": f"AREA-{index:05d}",
            "area_name": f"{governorate} Area {index:04d}",
            "area_type": ("City", "District", "Governorate", "Region")[(index - 1) % 4],
            "parent_area_id": f"AREA-{index - 1:05d}" if index > 1 and index % 4 else None,
            "city": governorate,
            "district": f"District {(index % 20) + 1:02d}",
            "governorate": governorate,
            "region_id": f"REGION-{(index % 8) + 1:02d}",
            "geometry_wkt": geometry,
            "load_timestamp": _load_timestamp(config),
        })
    return rows


def _coverage_rows(
    config: Mapping[str, object], areas: Sequence[Mapping[str, object]], rng: random.Random
) -> list[dict[str, object]]:
    count = int(config["counts"]["coverage_area"])  # type: ignore[index]
    start = _parse_datetime(str(config["start_time"]), "start_time")
    rows = []
    for index in range(1, count + 1):
        area = areas[(index - 1) % len(areas)]
        technology = TECHNOLOGIES[(index - 1) % len(TECHNOLOGIES)]
        rows.append({
            "source_system": "NETWORK_INVENTORY",
            "coverage_id": f"COVERAGE-{index:06d}",
            "area_id": area["area_id"],
            "coverage_type": "Indoor" if index % 5 == 0 else "Outdoor",
            "technology": technology,
            "signal_threshold": -110.0 + (index % 25),
            "effective_from": start,
            "effective_to": start + timedelta(days=int(config["days"])),
            "max_capacity": float(500 + (index % 5000)),
            "mimo_configuration": ("2x2", "4x4", "8x8")[(index - 1) % 3],
            "supported_services": "Voice,Data,IoT" if technology in ("4G", "5G") else "Voice,Data",
            "load_timestamp": _load_timestamp(config),
        })
    return rows


def _cell_coverage_rows(
    config: Mapping[str, object],
    cells: Sequence[Mapping[str, object]],
    coverages: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    count = int(config["counts"]["cell_coverage"])  # type: ignore[index]
    start = _parse_datetime(str(config["start_time"]), "start_time")
    rows = []
    for index in range(count):
        rows.append({
            "source_system": "NETWORK_INVENTORY",
            "cell_id": cells[index % len(cells)]["cell_id"],
            "coverage_id": coverages[(index * 7) % len(coverages)]["coverage_id"],
            "coverage_fraction": round(0.1 + ((index * 13) % 90) / 100, 5),
            "coverage_source": "RF_PLANNING",
            "valid_from": start,
            "valid_to": start + timedelta(days=int(config["days"])),
            "load_timestamp": _load_timestamp(config),
        })
    return rows


def _pm_rows(
    config: Mapping[str, object],
    cells: Sequence[Mapping[str, object]],
    elements_by_id: Mapping[str, Mapping[str, object]],
    rng: random.Random,
) -> Iterator[dict[str, object]]:
    count = int(config["counts"]["pm_measurement"])  # type: ignore[index]
    period = int(config["measurement_period_sec"])
    start = _parse_datetime(str(config["start_time"]), "start_time")
    cell_count = len(cells)
    for index in range(count):
        cell = cells[index % cell_count]
        element = elements_by_id[str(cell["ne_id"])]
        offset = (index // cell_count) * period
        measurement_start = start + timedelta(seconds=offset)
        rrc_attempts = rng.randint(20, 500)
        bearer_attempts = rng.randint(20, 400)
        handover_attempts = rng.randint(0, 150)
        total_packets = rng.randint(1000, 500000)
        dl_available = rng.choice((50, 75, 100, 150, 200, 275))
        ul_available = rng.choice((25, 50, 75, 100))
        yield {
            "source_system": f"NMS_{str(element['vendor']).upper()}",
            "source_record_id": f"PM-{index + 1:010d}",
            "managed_object_id": element["ne_id"],
            "cell_id": cell["cell_id"],
            "ne_id": element["ne_id"],
            "vendor": element["vendor"],
            "technology": cell["technology"],
            "measurement_start_time": measurement_start,
            "measurement_end_time": measurement_start + timedelta(seconds=period),
            "measurement_period_sec": period,
            "dl_prb_used": rng.randint(0, dl_available),
            "dl_prb_available": dl_available,
            "ul_prb_used": rng.randint(0, ul_available),
            "ul_prb_available": ul_available,
            "rrc_attempts": rrc_attempts,
            "rrc_successes": rng.randint(0, rrc_attempts),
            "bearer_attempts": bearer_attempts,
            "bearer_successes": rng.randint(0, bearer_attempts),
            "abnormal_release_count": rng.randint(0, 15),
            "active_erab_time_sec": rng.randint(0, period),
            "handover_attempts": handover_attempts,
            "handover_successes": rng.randint(0, handover_attempts),
            "dl_data_volume_bytes": rng.randint(1000, 5_000_000_000),
            "ul_data_volume_bytes": rng.randint(1000, 1_000_000_000),
            "total_packets": total_packets,
            "lost_packets": rng.randint(0, max(1, total_packets // 20)),
            "unavailable_time_sec": rng.randint(0, period),
            "load_timestamp": _load_timestamp(config),
        }


def _alarm_rows(
    config: Mapping[str, object],
    elements: Sequence[Mapping[str, object]],
    rng: random.Random,
) -> Iterator[dict[str, object]]:
    count = int(config["counts"]["alarm_event"])  # type: ignore[index]
    start = _parse_datetime(str(config["start_time"]), "start_time")
    span_seconds = int(config["days"]) * 86400
    severities = ("Critical", "Major", "Minor", "Warning")
    for index in range(1, count + 1):
        element = elements[rng.randrange(len(elements))]
        raised = start + timedelta(seconds=rng.randrange(span_seconds))
        cleared = raised + timedelta(minutes=rng.randint(1, 180)) if index % 5 else None
        yield {
            "source_system": f"NMS_{str(element['vendor']).upper()}",
            "alarm_id": f"ALARM-{index:08d}",
            "notification_id": f"NOTIFY-{index:08d}",
            "managed_object_id": element["ne_id"],
            "object_class": element["ne_type"],
            "alarm_type": ("LinkDown", "HighUtilization", "PowerFailure", "SyncLoss")[index % 4],
            "probable_cause": ("hardwareFailure", "congestion", "powerProblem", "configurationError")[index % 4],
            "specific_problem": f"Synthetic alarm condition {index % 200}",
            "perceived_severity": severities[index % len(severities)],
            "raised_time": raised,
            "changed_time": raised + timedelta(minutes=1),
            "cleared_time": cleared,
            "ack_state": "Acknowledged" if index % 3 else "Unacknowledged",
            "ack_time": raised + timedelta(minutes=2) if index % 3 else None,
            "service_affecting": index % 4 == 0,
            "is_root_cause": index % 11 == 0,
            "correlated_alarm_ids": None if index % 7 else f"ALARM-{max(1, index - 1):08d}",
            "load_timestamp": _load_timestamp(config),
        }


def _maintenance_rows(
    config: Mapping[str, object],
    elements: Sequence[Mapping[str, object]],
    rng: random.Random,
) -> Iterator[dict[str, object]]:
    count = int(config["counts"]["maintenance_work_order"])  # type: ignore[index]
    start = _parse_datetime(str(config["start_time"]), "start_time")
    span_seconds = int(config["days"]) * 86400
    statuses = ("Open", "In Progress", "Completed")
    for index in range(1, count + 1):
        element = elements[rng.randrange(len(elements))]
        planned_start = start + timedelta(seconds=rng.randrange(span_seconds))
        planned_end = planned_start + timedelta(hours=rng.randint(1, 8))
        actual_start = planned_start + timedelta(minutes=rng.randint(-30, 60))
        actual_end = actual_start + timedelta(minutes=rng.randint(30, 480))
        status = statuses[index % len(statuses)]
        yield {
            "source_system": "NMS_MAINTENANCE",
            "work_order_id": f"WO-{index:07d}",
            "maintenance_id": f"MAINT-{index:07d}",
            "resource_id": element["ne_id"],
            "site_id": element["site_id"],
            "maintenance_type": "Preventive" if index % 2 else "Corrective",
            "maintenance_reason": ("Scheduled inspection", "Radio module replacement", "Software upgrade")[index % 3],
            "is_planned": index % 4 != 0,
            "planned_start_time": planned_start,
            "planned_end_time": planned_end,
            "actual_start_time": actual_start,
            "actual_end_time": actual_end if status == "Completed" else None,
            "maintenance_status": status,
            "service_affecting": index % 5 == 0,
            "downtime_minutes": round((actual_end - actual_start).total_seconds() / 60, 3)
                if status == "Completed" else 0.0,
            "technician_id": f"TECH-{(index % 120) + 1:04d}",
            "completion_status": "Done" if status == "Completed" else "Pending",
            "load_timestamp": _load_timestamp(config),
        }


def make_table_sources(config: Mapping[str, object]) -> dict[str, Iterable[dict[str, object]]]:
    seed = int(config["seed"])
    sites = _site_rows(config, random.Random(seed + 101))
    elements = _network_element_rows(config, sites, random.Random(seed + 202))
    cells = _cell_rows(config, sites, elements, random.Random(seed + 303))
    areas = _geographic_rows(config, random.Random(seed + 404))
    coverages = _coverage_rows(config, areas, random.Random(seed + 505))
    links = _cell_coverage_rows(config, cells, coverages)
    elements_by_id = {str(row["ne_id"]): row for row in elements}
    return {
        "site": sites,
        "network_element": elements,
        "cell": cells,
        "geographic_area": areas,
        "coverage_area": coverages,
        "cell_coverage": links,
        "pm_measurement": _pm_rows(
            config, cells, elements_by_id, random.Random(seed + 707)
        ),
        "alarm_event": _alarm_rows(config, elements, random.Random(seed + 808)),
        "maintenance_work_order": _maintenance_rows(
            config, elements, random.Random(seed + 909)
        ),
    }


def _arrow_type(field: str):
    if pa is None:
        raise RuntimeError("Parquet output requires pyarrow. Install requirements.txt.")
    if field in DATETIME_FIELDS:
        return pa.timestamp("ms")
    if field in DATE_FIELDS:
        return pa.date32()
    if field in BOOLEAN_FIELDS:
        return pa.bool_()
    if field in FLOAT_FIELDS:
        return pa.float64()
    if field in STRING_FIELDS:
        return pa.string()
    return pa.int64()


def _arrow_schema(table: str):
    return pa.schema([pa.field(name, _arrow_type(name)) for name in TABLE_COLUMNS[table]])


def _partition_value(table: str, row: Mapping[str, object]) -> str:
    date_field = {
        "pm_measurement": "measurement_start_time",
        "alarm_event": "raised_time",
        "maintenance_work_order": "planned_start_time",
        "coverage_area": "effective_from",
        "cell_coverage": "valid_from",
        "site": "installation_date",
        "network_element": "installation_date",
        "cell": "load_timestamp",
        "geographic_area": "load_timestamp",
    }[table]
    value = row.get(date_field)
    if isinstance(value, (datetime, date)):
        return value.strftime("%Y-%m")
    return "unknown"


def _serialize_csv_value(value: object) -> object:
    if value is None:
        return ""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bool):
        return "1" if value else "0"
    return value


def _apply_quality(
    table: str,
    row: dict[str, object],
    rng: random.Random,
    dirty_record_rate: float,
    bad_value_rate: float,
) -> tuple[QualityRule, ...]:
    if (
        dirty_record_rate <= 0
        or bad_value_rate <= 0
        or rng.random() >= dirty_record_rate
    ):
        return ()
    rules = QUALITY_RULES[table]
    conditional_value_rate = bad_value_rate / dirty_record_rate
    number_to_corrupt = max(
        1,
        min(len(rules), int(round(len(rules) * conditional_value_rate))),
    )
    selected = tuple(rng.sample(rules, k=number_to_corrupt))
    for rule in selected:
        rule.mutate(row, rng)
    return selected


def _write_parquet_batch(
    table: str,
    rows: Sequence[Mapping[str, object]],
    output_dir: Path,
    part_numbers: defaultdict[str, int],
) -> None:
    if not rows:
        return
    grouped: dict[str, list[Mapping[str, object]]] = defaultdict(list)
    for row in rows:
        grouped[_partition_value(table, row)].append(row)
    schema = _arrow_schema(table)
    for partition, partition_rows in grouped.items():
        schema_name = SCHEMA_FOR_TABLE[table]
        destination_dir = (
            output_dir / "parquet" / schema_name / table / f"event_month={partition}"
        )
        destination_dir.mkdir(parents=True, exist_ok=True)
        part_number = part_numbers[partition]
        part_numbers[partition] += 1
        destination = destination_dir / f"part-{part_number:05d}.parquet"
        table_data = pa.Table.from_pylist(
            [{column: row.get(column) for column in TABLE_COLUMNS[table]}
             for row in partition_rows],
            schema=schema,
        )
        pq.write_table(table_data, destination, compression="zstd")


def _table_row_stream(
    table: str,
    source: Iterable[dict[str, object]],
    config: Mapping[str, object],
    manifest_writer: csv.DictWriter,
    summary: dict[str, object],
) -> Iterator[dict[str, object]]:
    quality_rng = random.Random(int(config["seed"]) + 10000 + TABLE_ORDER.index(table))
    dirty_rate = float(config["dirty_record_rate"])
    bad_value_rate = float(config["bad_value_rate"])
    table_stats: dict[str, object] = {
        "rows": 0,
        "dirty_rows": 0,
        "eligible_business_values": 0,
        "eligible_business_values_in_dirty_rows": 0,
        "corrupted_business_values": 0,
        "issue_types": {},
    }
    for row_id, source_row in enumerate(source, start=1):
        row = dict(source_row)
        row["source_row_id"] = row_id
        table_stats["rows"] = int(table_stats["rows"]) + 1
        rules = QUALITY_RULES[table]
        table_stats["eligible_business_values"] = (
            int(table_stats["eligible_business_values"]) + len(rules)
        )
        selected = _apply_quality(table, row, quality_rng, dirty_rate, bad_value_rate)
        if selected:
            table_stats["dirty_rows"] = int(table_stats["dirty_rows"]) + 1
            table_stats["eligible_business_values_in_dirty_rows"] = (
                int(table_stats["eligible_business_values_in_dirty_rows"]) + len(rules)
            )
            table_stats["corrupted_business_values"] = (
                int(table_stats["corrupted_business_values"]) + len(selected)
            )
            issue_counts = table_stats["issue_types"]
            for rule in selected:
                issue_counts[rule.issue_type] = issue_counts.get(rule.issue_type, 0) + 1
            manifest_writer.writerow({
                "schema_name": SCHEMA_FOR_TABLE[table],
                "table_name": table,
                "source_row_id": row_id,
                "issue_types": "|".join(rule.issue_type for rule in selected),
                "affected_fields": "|".join(rule.field for rule in selected),
            })
        yield row
    summary["tables"][table] = table_stats


class SqlServerBatchLoader:
    def __init__(
        self,
        settings: Mapping[str, object],
        batch_size: int,
        run_context: PipelineRunContext | None = None,
    ):
        try:
            import pyodbc
        except ImportError as exc:
            raise RuntimeError(
                "SQL Server loading requires pyodbc. Install it with: py -m pip install pyodbc"
            ) from exc
        self.pyodbc = pyodbc
        self.settings = settings
        self.batch_size = batch_size
        self.run_context = run_context
        self.connection = None
        self.cursor = None
        self.buffers: dict[str, list[dict[str, object]]] = defaultdict(list)

    def open(self) -> None:
        driver_value = self.settings.get("driver", "ODBC Driver 18 for SQL Server")
        server_value = self.settings.get("server", "localhost")
        database_value = self.settings.get("database", "TelecomSourceDemo")
        if any(
            not isinstance(value, str) or not value.strip()
            for value in (driver_value, server_value, database_value)
        ):
            raise ValueError("SQL Server driver, server, and database must be non-empty strings")
        driver = driver_value
        server = server_value
        database = database_value
        lock_resource_value = self.settings.get(
            "application_lock_resource", f"{database}:telecom-source-initial-load"
        )
        if not isinstance(lock_resource_value, str):
            raise ValueError("sqlserver.application_lock_resource must be a string")
        lock_resource = lock_resource_value.strip()
        lock_timeout_ms = self.settings.get("application_lock_timeout_ms", 30000)
        if not lock_resource or len(lock_resource) > 255:
            raise ValueError(
                "sqlserver.application_lock_resource must contain 1 to 255 characters"
            )
        if (
            isinstance(lock_timeout_ms, bool)
            or not isinstance(lock_timeout_ms, int)
            or not 0 <= lock_timeout_ms <= 2147483647
        ):
            raise ValueError(
                "sqlserver.application_lock_timeout_ms must be an integer from 0 to 2147483647"
            )
        trusted = self.settings.get("trusted_connection", True)
        trust_server_certificate = self.settings.get("trust_server_certificate", False)
        if not isinstance(trusted, bool):
            raise ValueError("sqlserver.trusted_connection must be true or false")
        if not isinstance(trust_server_certificate, bool):
            raise ValueError("sqlserver.trust_server_certificate must be true or false")

        def brace_connection_value(value: str) -> str:
            return "{" + value.replace("}", "}}") + "}"

        pieces = [
            f"DRIVER={brace_connection_value(driver)}",
            f"SERVER={brace_connection_value(server)}",
            f"DATABASE={brace_connection_value(database)}",
            f"TrustServerCertificate={'yes' if trust_server_certificate else 'no'}",
        ]
        if trusted:
            pieces.append("Trusted_Connection=yes")
        else:
            user = os.environ.get("SQLSERVER_UID")
            password = os.environ.get("SQLSERVER_PASSWORD")
            if not user or not password:
                raise RuntimeError(
                    "Set SQLSERVER_UID and SQLSERVER_PASSWORD for SQL authentication."
                )
            pieces.extend((
                f"UID={brace_connection_value(user)}",
                f"PWD={brace_connection_value(password)}",
            ))
        try:
            self.connection = self.pyodbc.connect(";".join(pieces), autocommit=False)
            self.cursor = self.connection.cursor()
            self.cursor.fast_executemany = True
            self.cursor.execute(
                """
                DECLARE @lock_result INT;
                EXEC @lock_result = sys.sp_getapplock
                    @Resource = ?, @LockMode = 'Exclusive',
                    @LockOwner = 'Session', @LockTimeout = ?;
                SELECT @lock_result;
                """,
                lock_resource,
                lock_timeout_ms,
            )
            lock_result = self.cursor.fetchone()
            if lock_result is None or int(lock_result[0]) < 0:
                raise RuntimeError(
                    "Could not acquire the SQL Server initial-load application lock "
                    f"within {lock_timeout_ms} ms."
                )
            for table in TABLE_ORDER:
                schema = SCHEMA_FOR_TABLE[table]
                self.cursor.execute(f"SELECT TOP (1) 1 FROM [{schema}].[{table}]")
                if self.cursor.fetchone() is not None:
                    raise RuntimeError(
                        "SQL Server source tables must be empty for this initial-load "
                        f"mode; [{schema}].[{table}] already contains rows."
                    )
            # End the preflight transaction. The session-owned application lock
            # remains held while the later data transaction is built.
            self.connection.commit()
        except Exception:
            if self.connection is not None:
                try:
                    self.connection.rollback()
                except Exception:
                    pass
                try:
                    if self.cursor is not None:
                        self.cursor.close()
                except Exception:
                    pass
                try:
                    self.connection.close()
                except Exception:
                    pass
            self.connection = None
            self.cursor = None
            raise

    def add(self, table: str, row: dict[str, object]) -> None:
        buffer = self.buffers[table]
        buffer.append(row)
        if len(buffer) >= self.batch_size:
            try:
                self.flush(table)
            except Exception:
                if self.run_context is not None:
                    self.run_context.records_failed = max(
                        self.run_context.records_failed,
                        self.run_context.records_processed + 1,
                    )
                raise

    def flush(self, table: str) -> None:
        buffer = self.buffers[table]
        if not buffer:
            return
        schema = SCHEMA_FOR_TABLE[table]
        columns = TABLE_COLUMNS[table]
        placeholders = ",".join("?" for _ in columns)
        column_sql = ",".join(f"[{column}]" for column in columns)
        statement = (
            f"INSERT INTO [{schema}].[{table}] ({column_sql}) "
            f"VALUES ({placeholders})"
        )
        values = [tuple(row.get(column) for column in columns) for row in buffer]
        try:
            self.cursor.executemany(statement, values)
            buffer.clear()
        except Exception:
            self.connection.rollback()
            if self.run_context is not None:
                self.run_context.records_failed = max(
                    self.run_context.records_failed,
                    self.run_context.records_processed,
                )
            raise

    def close(self, commit_pending: bool) -> None:
        connection = self.connection
        cursor = self.cursor
        try:
            if connection is not None:
                if commit_pending:
                    for table in TABLE_ORDER:
                        self.flush(table)
                    connection.commit()
                else:
                    connection.rollback()
                    for buffer in self.buffers.values():
                        buffer.clear()
        except Exception:
            if connection is not None:
                try:
                    connection.rollback()
                except Exception as rollback_error:
                    LOGGER.warning(
                        "SQL Server rollback also failed: %s",
                        _safe_error_message(rollback_error),
                    )
            if self.run_context is not None:
                self.run_context.records_failed = max(
                    self.run_context.records_failed,
                    self.run_context.records_processed,
                )
            raise
        finally:
            try:
                if cursor is not None:
                    try:
                        cursor.close()
                    except Exception as close_error:
                        LOGGER.warning(
                            "Could not close SQL Server cursor: %s",
                            _safe_error_message(close_error),
                        )
            finally:
                try:
                    if connection is not None:
                        try:
                            connection.close()
                        except Exception as close_error:
                            LOGGER.warning(
                                "Could not close SQL Server connection: %s",
                                _safe_error_message(close_error),
                            )
                finally:
                    self.cursor = None
                    self.connection = None


def generate(
    config: Mapping[str, object],
    output_dir: Path,
    load_sqlserver: bool = False,
    run_context: PipelineRunContext | None = None,
) -> dict[str, object]:
    validate_config(config)
    output_dir = Path(os.path.abspath(os.fspath(output_dir)))
    if output_dir == output_dir.parent:
        raise ValueError("output_dir must be a directory below the filesystem root")
    if os.path.lexists(output_dir):
        raise FileExistsError(
            f"Output path already exists: {output_dir}. Choose a new output_dir."
        )
    output_format = str(config["format"])
    if output_format in {"parquet", "both"} and pa is None:
        raise RuntimeError("Parquet output requires pyarrow. Install requirements.txt.")
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = output_dir.with_name(
        f".{output_dir.name}.staging-{uuid.uuid4().hex}"
    )
    staging_dir.mkdir()
    loader = None
    try:
        if load_sqlserver:
            settings = config.get("sqlserver")
            if not isinstance(settings, Mapping):
                raise ValueError("sqlserver settings must be an object in config.json")
            if run_context is not None:
                run_context.current_step = "SQLSERVER_PREFLIGHT"
            loader = SqlServerBatchLoader(
                settings,
                int(settings.get("batch_size", 5000)),
                run_context=run_context,
            )
            loader.open()

        summary: dict[str, object] = {
            "seed": int(config["seed"]),
            "dirty_record_rate_target": float(config["dirty_record_rate"]),
            "bad_value_rate_target_over_all_eligible_values": float(config["bad_value_rate"]),
            "tables": {},
        }
        manifest_path = staging_dir / "quality_manifest.csv"
        manifest_fields = (
            "schema_name", "table_name", "source_row_id", "issue_types", "affected_fields"
        )
        total_rows = 0
        total_dirty = 0
        total_eligible = 0
        total_eligible_dirty = 0
        total_corrupted = 0
        with manifest_path.open("w", newline="", encoding="utf-8") as manifest_stream:
            manifest_writer = csv.DictWriter(manifest_stream, fieldnames=manifest_fields)
            manifest_writer.writeheader()
            sources = make_table_sources(config)
            for table in TABLE_ORDER:
                if run_context is not None:
                    run_context.current_step = f"PROCESS_{table.upper()}"
                csv_stream = None
                csv_writer = None
                if output_format in {"csv", "both"}:
                    csv_dir = staging_dir / "csv" / SCHEMA_FOR_TABLE[table]
                    csv_dir.mkdir(parents=True, exist_ok=True)
                    csv_stream = (csv_dir / f"{table}.csv").open(
                        "w", newline="", encoding="utf-8"
                    )
                    csv_writer = csv.DictWriter(
                        csv_stream, fieldnames=TABLE_COLUMNS[table], extrasaction="ignore"
                    )
                    csv_writer.writeheader()
                batch: list[dict[str, object]] = []
                part_numbers: defaultdict[str, int] = defaultdict(int)
                try:
                    stream = _table_row_stream(
                        table, sources[table], config, manifest_writer, summary
                    )
                    for row in stream:
                        if csv_writer is not None:
                            csv_writer.writerow({
                                name: _serialize_csv_value(row.get(name))
                                for name in TABLE_COLUMNS[table]
                            })
                        if loader is not None:
                            loader.add(table, row)
                        if output_format in {"parquet", "both"}:
                            batch.append(row)
                            if len(batch) >= int(config["batch_size"]):
                                _write_parquet_batch(table, batch, staging_dir, part_numbers)
                                batch.clear()
                        if run_context is not None:
                            run_context.records_processed += 1
                    if batch:
                        _write_parquet_batch(table, batch, staging_dir, part_numbers)
                finally:
                    if csv_stream is not None:
                        csv_stream.close()
                table_stats = summary["tables"][table]
                total_rows += int(table_stats["rows"])
                total_dirty += int(table_stats["dirty_rows"])
                total_eligible += int(table_stats["eligible_business_values"])
                total_eligible_dirty += int(table_stats["eligible_business_values_in_dirty_rows"])
                total_corrupted += int(table_stats["corrupted_business_values"])
                if loader is not None:
                    loader.flush(table)
                if run_context is not None:
                    run_context.last_successful_step = f"PROCESS_{table.upper()}"
                    run_context.current_step = "FINALIZE_QUALITY_SUMMARY"

        summary["totals"] = {
            "rows": total_rows,
            "dirty_rows": total_dirty,
            "dirty_record_rate_actual": total_dirty / total_rows if total_rows else 0,
            "eligible_business_values_in_all_rows": total_eligible,
            "eligible_business_values_in_dirty_rows": total_eligible_dirty,
            "corrupted_business_values_in_dirty_rows": total_corrupted,
            "corrupted_value_rate_within_dirty_rows": (
                total_corrupted / total_eligible_dirty if total_eligible_dirty else 0
            ),
            "corrupted_value_rate_over_all_eligible_values": (
                total_corrupted / total_eligible if total_eligible else 0
            ),
        }
        with (staging_dir / "quality_summary.json").open("w", encoding="utf-8") as stream:
            json.dump(summary, stream, indent=2)
            stream.write("\n")
        if run_context is not None:
            run_context.current_step = "PUBLISH_OUTPUT"
        if os.path.lexists(output_dir):
            raise FileExistsError(
                f"Output path appeared during generation: {output_dir}. "
                "Choose a new output_dir."
            )
        os.rename(staging_dir, output_dir)
        if loader is not None:
            if run_context is not None:
                run_context.current_step = "SQLSERVER_COMMIT"
            loader.close(commit_pending=True)
        if run_context is not None:
            run_context.last_successful_step = (
                "SQLSERVER_COMMIT" if load_sqlserver else "PUBLISH_OUTPUT"
            )
            run_context.current_step = ""
        return summary
    finally:
        if loader is not None and loader.connection is not None:
            loader.close(commit_pending=False)
        if os.path.lexists(staging_dir):
            expected_parent = output_dir.parent.resolve()
            resolved_staging = staging_dir.resolve()
            if (
                resolved_staging.parent != expected_parent
                or not staging_dir.name.startswith(f".{output_dir.name}.staging-")
            ):
                raise RuntimeError(f"Refusing to remove unexpected staging path: {staging_dir}")
            shutil.rmtree(staging_dir)


def _resolve_output_dir(
    config_path: Path, config: Mapping[str, object], override: str | None
) -> Path:
    value = override if override else str(config["output_dir"])
    target = Path(value)
    if not target.is_absolute():
        target = (config_path.parent / target).resolve()
    return target


def _resolve_audit_log_path(
    config_path: Path,
    config: Mapping[str, object] | None,
    override: str | None,
) -> Path:
    configured_value = (
        str(config.get("audit_log_path", "output/pipeline_audit_log.csv"))
        if config is not None
        else "output/pipeline_audit_log.csv"
    )
    target = Path(override if override else configured_value)
    if not target.is_absolute():
        target = (config_path.parent / target).resolve()
    return target


def append_pipeline_audit_record(path: Path, record: Mapping[str, object]) -> None:
    """Append one row using the project-wide pipeline audit CSV contract."""
    if tuple(record.keys()) != AUDIT_FIELDS:
        raise ValueError("Audit record fields must match the shared audit-log contract.")
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_suffix(path.suffix + ".lock")
    with lock_path.open("a+b") as lock_stream:
        lock_stream.seek(0, os.SEEK_END)
        if lock_stream.tell() == 0:
            lock_stream.write(b"\0")
            lock_stream.flush()
        lock_stream.seek(0)
        if os.name == "nt":
            if msvcrt is None:
                raise RuntimeError("Windows file locking is unavailable.")
            msvcrt.locking(lock_stream.fileno(), msvcrt.LK_LOCK, 1)
            unlock = lambda: msvcrt.locking(lock_stream.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            if fcntl is None:
                raise RuntimeError("POSIX file locking is unavailable.")
            fcntl.flock(lock_stream.fileno(), fcntl.LOCK_EX)
            unlock = lambda: fcntl.flock(lock_stream.fileno(), fcntl.LOCK_UN)
        try:
            is_new_file = not path.exists() or path.stat().st_size == 0
            if not is_new_file:
                with path.open("r", newline="", encoding="utf-8-sig") as existing:
                    existing_header = next(csv.reader(existing), None)
                if tuple(existing_header or ()) != AUDIT_FIELDS:
                    raise ValueError(
                        f"Audit log header does not match the shared contract: {path}"
                    )
                with path.open("rb") as existing_bytes:
                    existing_bytes.seek(-1, os.SEEK_END)
                    if existing_bytes.read(1) not in {b"\n", b"\r"}:
                        with path.open("ab") as repair_stream:
                            repair_stream.write(b"\n")
            with path.open("a", newline="", encoding="utf-8") as stream:
                writer = csv.DictWriter(stream, fieldnames=AUDIT_FIELDS)
                if is_new_file:
                    writer.writeheader()
                writer.writerow(record)
                stream.flush()
                os.fsync(stream.fileno())
        finally:
            unlock()


def _safe_error_message(error: Exception) -> str:
    message = f"{type(error).__name__}: {error}"
    return re.sub(
        r"(?i)\b(password|pwd|token|secret|uid)\s*=\s*(\{(?:[^}]|\}\})*\}|[^;\s]+)",
        r"\1=[REDACTED]",
        message,
    )[:2000]


def _make_audit_record(
    context: PipelineRunContext,
    end_time: datetime,
    run_status: str,
    error: Exception | None = None,
) -> dict[str, object]:
    error_message = _safe_error_message(error) if error is not None else ""
    return {
        "run_id": context.run_id,
        "pipeline_name": "Telecom_Source_Generation",
        "source_system": "NMS+Inventory",
        "start_time": context.start_time.isoformat(),
        "end_time": end_time.isoformat(),
        "duration_seconds": round((end_time - context.start_time).total_seconds(), 3),
        "run_status": run_status,
        "records_processed": context.records_processed,
        "records_failed": context.records_failed,
        "last_successful_step": context.last_successful_step,
        "failed_step": context.current_step if run_status == "FAILED" else "",
        "error_message": error_message,
        "retry_count": context.retry_count,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config.json", help="Path to JSON generator config")
    parser.add_argument("--output-dir", help="Override config output_dir")
    parser.add_argument("--audit-log-path", help="Override config audit_log_path")
    parser.add_argument(
        "--load-sqlserver",
        action="store_true",
        help="Insert generated rows into the SQL Server tables in source_systems.sql",
    )
    args = parser.parse_args(argv)
    config_path = Path(args.config).resolve()
    run_context = PipelineRunContext(
        run_id=f"RUN-{uuid.uuid4().hex.upper()}",
        start_time=datetime.now(timezone.utc),
    )
    audit_path = _resolve_audit_log_path(
        config_path, None, args.audit_log_path
    )
    config: dict[str, object] | None = None
    output_dir: Path | None = None
    summary: dict[str, object] | None = None
    error: Exception | None = None
    try:
        config = load_config(config_path)
        audit_path = _resolve_audit_log_path(
            config_path, config, args.audit_log_path
        )
        output_dir = _resolve_output_dir(config_path, config, args.output_dir)
        run_context.current_step = "GENERATE_SOURCE_DATA"
        summary = generate(
            config,
            output_dir,
            load_sqlserver=args.load_sqlserver,
            run_context=run_context,
        )
    except KeyboardInterrupt:
        error = KeyboardInterrupt("Pipeline run interrupted by user.")
        run_context.current_step = run_context.current_step or "PIPELINE_INTERRUPTED"
        print(f"ERROR: {error}", file=sys.stderr)
    except Exception as exc:
        error = exc
        run_context.current_step = run_context.current_step or "PIPELINE_RUN"
        safe_message = _safe_error_message(exc)
        LOGGER.error("Pipeline run failed at %s: %s", run_context.current_step, safe_message)
        print(f"ERROR: {safe_message}", file=sys.stderr)

    end_time = datetime.now(timezone.utc)
    run_status = "SUCCESS" if error is None else "FAILED"
    try:
        append_pipeline_audit_record(
            audit_path,
            _make_audit_record(run_context, end_time, run_status, error),
        )
    except Exception as audit_error:
        safe_message = _safe_error_message(audit_error)
        LOGGER.error("Could not append pipeline audit record: %s", safe_message)
        print(f"ERROR: Could not append pipeline audit record: {safe_message}", file=sys.stderr)
        return 3
    if error is not None:
        print(f"Audit record: {audit_path}", file=sys.stderr)
        return 130 if isinstance(error, KeyboardInterrupt) else 2
    if summary is None or output_dir is None:
        print("ERROR: Pipeline ended without a result.", file=sys.stderr)
        return 2
    totals = summary["totals"]
    print(f"Generated {totals['rows']:,} rows in {output_dir}")
    print(
        f"Dirty rows: {totals['dirty_rows']:,} "
        f"({totals['dirty_record_rate_actual']:.2%}); "
        f"corrupted eligible values: {totals['corrupted_value_rate_within_dirty_rows']:.2%} "
        "of eligible values within dirty rows"
    )
    print(f"Quality manifest: {output_dir / 'quality_manifest.csv'}")
    print(f"Pipeline audit: {audit_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
