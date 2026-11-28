/*
Starter audit-table DDL for M7. This is an implementation template, not a
replacement for the ETL watermark table. Run once in Azure SQL database
atliq_commerce. Add ADF Stored Procedure activities at pipeline start/success/
failure to populate it, or adapt to your actual orchestrator.
*/
IF SCHEMA_ID('etl') IS NULL EXEC('CREATE SCHEMA etl;');
GO

IF OBJECT_ID('etl.pipeline_run_audit', 'U') IS NULL
BEGIN
    CREATE TABLE etl.pipeline_run_audit (
        audit_id              BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        pipeline_run_id       NVARCHAR(100) NOT NULL,
        pipeline_name         NVARCHAR(200) NOT NULL,
        run_start_at          DATETIME2(0) NOT NULL,
        run_end_at            DATETIME2(0) NULL,
        status                NVARCHAR(20) NOT NULL,
        bronze_tables_loaded  INT NULL,
        silver_rows_processed BIGINT NULL,
        gold_fact_sales_rows  BIGINT NULL,
        gold_gross_revenue    DECIMAL(18,2) NULL,
        error_message         NVARCHAR(2000) NULL,
        logged_at             DATETIME2(0) NOT NULL
            CONSTRAINT DF_pipeline_run_audit_logged_at DEFAULT SYSUTCDATETIME()
    );
    CREATE INDEX IX_pipeline_run_audit_run_id
        ON etl.pipeline_run_audit(pipeline_run_id);
END;
GO

-- Start record: call once at the beginning of the parent ADF pipeline.
CREATE OR ALTER PROCEDURE etl.usp_audit_run_start
    @pipeline_run_id NVARCHAR(100),
    @pipeline_name NVARCHAR(200),
    @run_start_at DATETIME2(0)
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO etl.pipeline_run_audit
        (pipeline_run_id, pipeline_name, run_start_at, status)
    VALUES
        (@pipeline_run_id, @pipeline_name, @run_start_at, 'Running');
END;
GO

-- Completion record: call on success or failure. Supply available metrics.
CREATE OR ALTER PROCEDURE etl.usp_audit_run_complete
    @pipeline_run_id NVARCHAR(100),
    @status NVARCHAR(20),
    @run_end_at DATETIME2(0),
    @bronze_tables_loaded INT = NULL,
    @silver_rows_processed BIGINT = NULL,
    @gold_fact_sales_rows BIGINT = NULL,
    @gold_gross_revenue DECIMAL(18,2) = NULL,
    @error_message NVARCHAR(2000) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE etl.pipeline_run_audit
       SET run_end_at = @run_end_at,
           status = @status,
           bronze_tables_loaded = @bronze_tables_loaded,
           silver_rows_processed = @silver_rows_processed,
           gold_fact_sales_rows = @gold_fact_sales_rows,
           gold_gross_revenue = @gold_gross_revenue,
           error_message = @error_message
     WHERE pipeline_run_id = @pipeline_run_id;
END;
GO
