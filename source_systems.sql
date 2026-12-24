/*
  Telecom source-system demo schemas for SQL Server.
  Run this script in the database where the source simulation should live.
  Business identifiers intentionally have no UNIQUE, CHECK, or FOREIGN KEY
  constraints so raw quality defects can be loaded. source_row_id is the
  stable technical key supplied by the Python generator.
*/
SET NOCOUNT ON;

IF SCHEMA_ID(N'inventory') IS NULL EXEC(N'CREATE SCHEMA inventory');
IF SCHEMA_ID(N'nms') IS NULL EXEC(N'CREATE SCHEMA nms');
GO

IF OBJECT_ID(N'inventory.site', N'U') IS NULL
BEGIN
    CREATE TABLE inventory.site (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        site_id                NVARCHAR(100) NULL,
        tower_id               NVARCHAR(100) NULL,
        site_name              NVARCHAR(200) NULL,
        site_type              NVARCHAR(50) NULL,
        latitude               DECIMAL(10,7) NULL,
        longitude              DECIMAL(10,7) NULL,
        address                NVARCHAR(300) NULL,
        city                   NVARCHAR(100) NULL,
        district               NVARCHAR(100) NULL,
        governorate            NVARCHAR(100) NULL,
        region_id              NVARCHAR(100) NULL,
        site_status            NVARCHAR(50) NULL,
        installation_date      DATE NULL,
        commissioning_date     DATE NULL,
        decommissioning_date   DATE NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'inventory.network_element', N'U') IS NULL
BEGIN
    CREATE TABLE inventory.network_element (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        ne_id                  NVARCHAR(100) NULL,
        ne_type                NVARCHAR(50) NULL,
        vendor                 NVARCHAR(50) NULL,
        model                  NVARCHAR(100) NULL,
        software_version       NVARCHAR(100) NULL,
        site_id                NVARCHAR(100) NULL,
        parent_ne_id           NVARCHAR(100) NULL,
        operational_state      NVARCHAR(50) NULL,
        administrative_state   NVARCHAR(50) NULL,
        installation_date      DATE NULL,
        retirement_date        DATE NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'inventory.cell', N'U') IS NULL
BEGIN
    CREATE TABLE inventory.cell (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        cell_id                NVARCHAR(100) NULL,
        local_cell_id          NVARCHAR(100) NULL,
        global_cell_id         NVARCHAR(100) NULL,
        site_id                NVARCHAR(100) NULL,
        ne_id                  NVARCHAR(100) NULL,
        sector_id              INT NULL,
        technology             NVARCHAR(30) NULL,
        frequency_band         NVARCHAR(50) NULL,
        bandwidth_mhz          DECIMAL(10,3) NULL,
        pci                    INT NULL,
        tac                    INT NULL,
        earfcn                 INT NULL,
        nrarfcn                INT NULL,
        channel_number         INT NULL,
        azimuth                DECIMAL(8,3) NULL,
        tilt                   DECIMAL(8,3) NULL,
        operational_state      NVARCHAR(50) NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'inventory.geographic_area', N'U') IS NULL
BEGIN
    CREATE TABLE inventory.geographic_area (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        area_id                NVARCHAR(100) NULL,
        area_name              NVARCHAR(200) NULL,
        area_type              NVARCHAR(50) NULL,
        parent_area_id         NVARCHAR(100) NULL,
        city                   NVARCHAR(100) NULL,
        district               NVARCHAR(100) NULL,
        governorate            NVARCHAR(100) NULL,
        region_id              NVARCHAR(100) NULL,
        geometry_wkt           NVARCHAR(MAX) NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'inventory.coverage_area', N'U') IS NULL
BEGIN
    CREATE TABLE inventory.coverage_area (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        coverage_id            NVARCHAR(100) NULL,
        area_id                NVARCHAR(100) NULL,
        coverage_type          NVARCHAR(50) NULL,
        technology             NVARCHAR(30) NULL,
        signal_threshold       DECIMAL(8,3) NULL,
        effective_from         DATETIME2(3) NULL,
        effective_to           DATETIME2(3) NULL,
        max_capacity           DECIMAL(14,3) NULL,
        mimo_configuration     NVARCHAR(50) NULL,
        supported_services     NVARCHAR(300) NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'inventory.cell_coverage', N'U') IS NULL
BEGIN
    CREATE TABLE inventory.cell_coverage (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        cell_id                NVARCHAR(100) NULL,
        coverage_id            NVARCHAR(100) NULL,
        coverage_fraction      DECIMAL(8,5) NULL,
        coverage_source        NVARCHAR(100) NULL,
        valid_from             DATETIME2(3) NULL,
        valid_to               DATETIME2(3) NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'nms.pm_measurement', N'U') IS NULL
BEGIN
    CREATE TABLE nms.pm_measurement (
        source_row_id             BIGINT NOT NULL PRIMARY KEY,
        source_system             NVARCHAR(100) NULL,
        source_record_id          NVARCHAR(120) NULL,
        managed_object_id         NVARCHAR(100) NULL,
        cell_id                   NVARCHAR(100) NULL,
        ne_id                     NVARCHAR(100) NULL,
        vendor                    NVARCHAR(50) NULL,
        technology                NVARCHAR(30) NULL,
        measurement_start_time    DATETIME2(3) NULL,
        measurement_end_time      DATETIME2(3) NULL,
        measurement_period_sec    INT NULL,
        dl_prb_used               INT NULL,
        dl_prb_available          INT NULL,
        ul_prb_used               INT NULL,
        ul_prb_available          INT NULL,
        rrc_attempts              BIGINT NULL,
        rrc_successes             BIGINT NULL,
        bearer_attempts           BIGINT NULL,
        bearer_successes          BIGINT NULL,
        abnormal_release_count    BIGINT NULL,
        active_erab_time_sec      INT NULL,
        handover_attempts         BIGINT NULL,
        handover_successes        BIGINT NULL,
        dl_data_volume_bytes      BIGINT NULL,
        ul_data_volume_bytes      BIGINT NULL,
        total_packets             BIGINT NULL,
        lost_packets              BIGINT NULL,
        unavailable_time_sec      INT NULL,
        load_timestamp            DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'nms.alarm_event', N'U') IS NULL
BEGIN
    CREATE TABLE nms.alarm_event (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        alarm_id               NVARCHAR(120) NULL,
        notification_id        NVARCHAR(120) NULL,
        managed_object_id      NVARCHAR(100) NULL,
        object_class           NVARCHAR(50) NULL,
        alarm_type             NVARCHAR(100) NULL,
        probable_cause         NVARCHAR(200) NULL,
        specific_problem       NVARCHAR(500) NULL,
        perceived_severity     NVARCHAR(30) NULL,
        raised_time            DATETIME2(3) NULL,
        changed_time           DATETIME2(3) NULL,
        cleared_time           DATETIME2(3) NULL,
        ack_state              NVARCHAR(30) NULL,
        ack_time               DATETIME2(3) NULL,
        service_affecting      BIT NULL,
        is_root_cause          BIT NULL,
        correlated_alarm_ids   NVARCHAR(MAX) NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;

IF OBJECT_ID(N'nms.maintenance_work_order', N'U') IS NULL
BEGIN
    CREATE TABLE nms.maintenance_work_order (
        source_row_id          BIGINT NOT NULL PRIMARY KEY,
        source_system          NVARCHAR(100) NULL,
        work_order_id          NVARCHAR(120) NULL,
        maintenance_id         NVARCHAR(120) NULL,
        resource_id            NVARCHAR(100) NULL,
        site_id                NVARCHAR(100) NULL,
        maintenance_type       NVARCHAR(50) NULL,
        maintenance_reason     NVARCHAR(500) NULL,
        is_planned             BIT NULL,
        planned_start_time     DATETIME2(3) NULL,
        planned_end_time       DATETIME2(3) NULL,
        actual_start_time      DATETIME2(3) NULL,
        actual_end_time        DATETIME2(3) NULL,
        maintenance_status     NVARCHAR(50) NULL,
        service_affecting      BIT NULL,
        downtime_minutes       DECIMAL(12,3) NULL,
        technician_id          NVARCHAR(100) NULL,
        completion_status      NVARCHAR(50) NULL,
        load_timestamp         DATETIME2(3) NULL
    );
END;
