/*
  Run after loading source_systems.sql and the generated source rows.
  The quality-rate denominator is the defect-eligible business fields listed
  in generate_source_data.py (4 to 6 per table), not every physical column.
*/
SET NOCOUNT ON;

WITH row_quality AS (
    SELECT
        N'inventory.site' AS table_name,
        CONVERT(BIGINT, 6) AS eligible_values,
        CONVERT(BIGINT,
            CASE WHEN site_id = N'SITE-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN site_name IS NULL THEN 1 ELSE 0 END +
            CASE WHEN site_type NOT IN (N'Macro', N'Micro', N'Rooftop', N'Indoor') THEN 1 ELSE 0 END +
            CASE WHEN latitude < -90 OR latitude > 90 THEN 1 ELSE 0 END +
            CASE WHEN site_status NOT IN (N'Active', N'Planned', N'Retired') THEN 1 ELSE 0 END +
            CASE WHEN decommissioning_date < installation_date THEN 1 ELSE 0 END
        ) AS bad_values
    FROM inventory.site

    UNION ALL
    SELECT
        N'inventory.network_element', CONVERT(BIGINT, 6),
        CONVERT(BIGINT,
            CASE WHEN ne_id = N'NE-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN site_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN ne_type NOT IN (N'eNodeB', N'gNodeB', N'BBU', N'RRU') THEN 1 ELSE 0 END +
            CASE WHEN vendor NOT IN (N'Huawei', N'Ericsson', N'Nokia') THEN 1 ELSE 0 END +
            CASE WHEN operational_state NOT IN (N'Enabled', N'Failed') THEN 1 ELSE 0 END +
            CASE WHEN retirement_date < installation_date THEN 1 ELSE 0 END
        )
    FROM inventory.network_element

    UNION ALL
    SELECT
        N'inventory.cell', CONVERT(BIGINT, 6),
        CONVERT(BIGINT,
            CASE WHEN cell_id = N'CELL-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN site_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN ne_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN technology NOT IN (N'2G', N'3G', N'4G', N'5G') THEN 1 ELSE 0 END +
            CASE WHEN bandwidth_mhz < 0 THEN 1 ELSE 0 END +
            CASE WHEN pci < 0 OR pci > 503 THEN 1 ELSE 0 END
        )
    FROM inventory.cell

    UNION ALL
    SELECT
        N'inventory.geographic_area', CONVERT(BIGINT, 4),
        CONVERT(BIGINT,
            CASE WHEN area_id = N'AREA-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN parent_area_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN area_type NOT IN (N'City', N'District', N'Governorate', N'Region') THEN 1 ELSE 0 END +
            CASE WHEN geometry_wkt LIKE N'POLYGON((not valid%' THEN 1 ELSE 0 END
        )
    FROM inventory.geographic_area

    UNION ALL
    SELECT
        N'inventory.coverage_area', CONVERT(BIGINT, 6),
        CONVERT(BIGINT,
            CASE WHEN coverage_id = N'COVERAGE-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN area_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN coverage_type NOT IN (N'Indoor', N'Outdoor') THEN 1 ELSE 0 END +
            CASE WHEN signal_threshold < -200 OR signal_threshold > 0 THEN 1 ELSE 0 END +
            CASE WHEN effective_to < effective_from THEN 1 ELSE 0 END +
            CASE WHEN max_capacity < 0 THEN 1 ELSE 0 END
        )
    FROM inventory.coverage_area

    UNION ALL
    SELECT
        N'inventory.cell_coverage', CONVERT(BIGINT, 5),
        CONVERT(BIGINT,
            CASE WHEN cell_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN coverage_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN coverage_fraction < 0 OR coverage_fraction > 1 THEN 1 ELSE 0 END +
            CASE WHEN coverage_source <> N'RF_PLANNING' THEN 1 ELSE 0 END +
            CASE WHEN valid_to < valid_from THEN 1 ELSE 0 END
        )
    FROM inventory.cell_coverage

    UNION ALL
    SELECT
        N'nms.pm_measurement', CONVERT(BIGINT, 6),
        CONVERT(BIGINT,
            CASE WHEN source_record_id = N'PM-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN cell_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN vendor NOT IN (N'Huawei', N'Ericsson', N'Nokia') THEN 1 ELSE 0 END +
            CASE WHEN measurement_period_sec <= 0 THEN 1 ELSE 0 END +
            CASE WHEN dl_prb_used > dl_prb_available THEN 1 ELSE 0 END +
            CASE WHEN measurement_end_time < measurement_start_time THEN 1 ELSE 0 END
        )
    FROM nms.pm_measurement

    UNION ALL
    SELECT
        N'nms.alarm_event', CONVERT(BIGINT, 6),
        CONVERT(BIGINT,
            CASE WHEN alarm_id = N'ALARM-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN managed_object_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN object_class NOT IN (N'eNodeB', N'gNodeB', N'BBU', N'RRU') THEN 1 ELSE 0 END +
            CASE WHEN perceived_severity NOT IN (N'Critical', N'Major', N'Minor', N'Warning') THEN 1 ELSE 0 END +
            CASE WHEN cleared_time < raised_time THEN 1 ELSE 0 END +
            CASE WHEN ack_time < raised_time THEN 1 ELSE 0 END
        )
    FROM nms.alarm_event

    UNION ALL
    SELECT
        N'nms.maintenance_work_order', CONVERT(BIGINT, 6),
        CONVERT(BIGINT,
            CASE WHEN work_order_id = N'WO-DUPLICATE' THEN 1 ELSE 0 END +
            CASE WHEN resource_id LIKE N'ORPHAN-%' THEN 1 ELSE 0 END +
            CASE WHEN maintenance_status NOT IN (N'Open', N'In Progress', N'Completed') THEN 1 ELSE 0 END +
            CASE WHEN planned_end_time < planned_start_time THEN 1 ELSE 0 END +
            CASE WHEN downtime_minutes < 0 THEN 1 ELSE 0 END +
            CASE WHEN site_id IS NULL THEN 1 ELSE 0 END
        )
    FROM nms.maintenance_work_order
),
table_quality AS (
    SELECT
        table_name,
        COUNT_BIG(*) AS row_count,
        SUM(CASE WHEN bad_values > 0 THEN CONVERT(BIGINT, 1) ELSE CONVERT(BIGINT, 0) END) AS dirty_rows,
        SUM(bad_values) AS corrupted_values,
        SUM(eligible_values) AS eligible_values
    FROM row_quality
    GROUP BY table_name
)
SELECT
    table_name,
    row_count,
    dirty_rows,
    CAST(100.0 * dirty_rows / NULLIF(row_count, 0) AS DECIMAL(8,3)) AS dirty_row_pct,
    corrupted_values,
    eligible_values,
    CAST(100.0 * corrupted_values / NULLIF(eligible_values, 0) AS DECIMAL(8,3)) AS corrupted_value_pct
FROM table_quality

UNION ALL

SELECT
    N'TOTAL',
    SUM(row_count),
    SUM(dirty_rows),
    CAST(100.0 * SUM(dirty_rows) / NULLIF(SUM(row_count), 0) AS DECIMAL(8,3)),
    SUM(corrupted_values),
    SUM(eligible_values),
    CAST(100.0 * SUM(corrupted_values) / NULLIF(SUM(eligible_values), 0) AS DECIMAL(8,3))
FROM table_quality
ORDER BY table_name;
