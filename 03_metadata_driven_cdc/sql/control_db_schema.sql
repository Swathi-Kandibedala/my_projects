-- ==========================================
-- Metadata-Driven CDC Framework - Control DB Schema
-- Author: Swathi Kandibedala (Azure Data Engineer)
--
-- Description:
-- Defines control and audit tables used by the metadata-driven
-- incremental loading framework. The pipeline_config table stores
-- per-source watermark and load-type configuration. The pipeline_audit_log
-- table records each run's execution metadata for full traceability.
-- ==========================================

-- 1. Pipeline Configuration Control Table
-- Stores the source/target mapping and watermark state for each managed table.
CREATE TABLE dbo.pipeline_config (
    config_id          INT IDENTITY(1,1) PRIMARY KEY,
    source_system      NVARCHAR(100)   NOT NULL,         -- e.g., 'OnPrem_SQL', 'SFTP', 'REST_API'
    source_schema      NVARCHAR(100)   NOT NULL,         -- Source schema name
    source_table       NVARCHAR(100)   NOT NULL,         -- Source table name
    target_container   NVARCHAR(200)   NOT NULL,         -- ADLS Gen2 container path
    target_folder      NVARCHAR(200)   NOT NULL,         -- Target directory/partition path
    watermark_column   NVARCHAR(100)   NULL,             -- Column used for high-watermark (e.g. UpdatedAt)
    last_watermark     NVARCHAR(50)    NOT NULL DEFAULT '1900-01-01 00:00:00',  -- Last successful load value
    load_type          NVARCHAR(20)    NOT NULL DEFAULT 'INCREMENTAL',          -- FULL | INCREMENTAL | CDC
    is_active          BIT             NOT NULL DEFAULT 1,
    created_date       DATETIME2       NOT NULL DEFAULT GETDATE(),
    modified_date      DATETIME2       NOT NULL DEFAULT GETDATE()
);
GO

-- 2. Seed Data: Sample configuration rows to bootstrap the framework
INSERT INTO dbo.pipeline_config
    (source_system, source_schema, source_table, target_container, target_folder, watermark_column, last_watermark, load_type)
VALUES
    ('OnPrem_SQL',  'sales',   'transactions',    'bronze',  'sales/transactions',   'UpdatedAt',  '1900-01-01 00:00:00', 'INCREMENTAL'),
    ('OnPrem_SQL',  'sales',   'customers',       'bronze',  'sales/customers',      'ModifiedDate','1900-01-01 00:00:00', 'INCREMENTAL'),
    ('OnPrem_SQL',  'hr',      'employees',       'bronze',  'hr/employees',         NULL,          '1900-01-01 00:00:00', 'FULL'),
    ('REST_API',    'payments','payment_events',  'bronze',  'payments/events',      'EventTime',  '1900-01-01 00:00:00', 'CDC');
GO

-- 3. Pipeline Audit Log Table
-- Captures execution statistics for each pipeline run per source table.
CREATE TABLE dbo.pipeline_audit_log (
    log_id              BIGINT IDENTITY(1,1) PRIMARY KEY,
    config_id           INT             NOT NULL,
    pipeline_run_id     NVARCHAR(200)   NULL,            -- ADF pipeline run ID
    run_start_time      DATETIME2       NOT NULL,
    run_end_time        DATETIME2       NULL,
    status              NVARCHAR(20)    NOT NULL DEFAULT 'RUNNING',  -- RUNNING | SUCCESS | FAILED
    rows_read           BIGINT          NULL,
    rows_written        BIGINT          NULL,
    watermark_applied   NVARCHAR(50)    NULL,
    new_watermark       NVARCHAR(50)    NULL,
    error_message       NVARCHAR(MAX)   NULL,
    CONSTRAINT fk_audit_config FOREIGN KEY (config_id) REFERENCES dbo.pipeline_config(config_id)
);
GO

-- ==========================================
-- Useful Stored Procedure: Get active configurations to drive ADF ForEach
-- ==========================================
CREATE OR ALTER PROCEDURE dbo.usp_GetActivePipelineConfigs
AS
BEGIN
    SET NOCOUNT ON;
    SELECT
        config_id,
        source_system,
        source_schema,
        source_table,
        target_container,
        target_folder,
        watermark_column,
        last_watermark,
        load_type
    FROM dbo.pipeline_config
    WHERE is_active = 1
    ORDER BY config_id;
END;
GO

-- ==========================================
-- Useful Stored Procedure: Update watermark after successful load
-- ==========================================
CREATE OR ALTER PROCEDURE dbo.usp_UpdateWatermark
    @config_id      INT,
    @new_watermark  NVARCHAR(50)
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE dbo.pipeline_config
    SET last_watermark = @new_watermark,
        modified_date  = GETDATE()
    WHERE config_id = @config_id;
END;
GO
