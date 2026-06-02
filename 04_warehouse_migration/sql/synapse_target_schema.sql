-- ==========================================
-- Azure Synapse Analytics - Migrated Target Schema
-- Author: Swathi Kandibedala (Azure Data Engineer)
--
-- Description:
-- Re-engineered star-schema optimized for Synapse Analytics.
-- Key differences from legacy SQL Server schema:
--   * No foreign key constraints (unsupported in Synapse dedicated pool)
--   * HASH distribution on FactSales for collocated joins
--   * REPLICATE distribution for dimensions (eliminates shuffle joins)
--   * Clustered Columnstore Indexes (CCI) for scan-heavy BI workloads
--   * Distribution keys chosen to minimize data skew
-- ==========================================

CREATE SCHEMA dw;
GO

-- 1. DimCustomer — REPLICATE + CCI
CREATE TABLE dw.DimCustomer (
    CustomerKey     INT             NOT NULL,
    CustomerID      NVARCHAR(50)    NOT NULL,
    CustomerName    NVARCHAR(150)   NULL,
    Email           NVARCHAR(100)   NULL,
    Phone           NVARCHAR(30)    NULL,
    Address         NVARCHAR(250)   NULL,
    City            NVARCHAR(100)   NULL,
    Country         NVARCHAR(100)   NULL,
    StartDate       DATE            NOT NULL,
    EndDate         DATE            NULL,
    IsActive        BIT             NOT NULL DEFAULT 1,
    MigratedDate    DATETIME2       NOT NULL DEFAULT GETDATE()
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- 2. DimProduct — REPLICATE + CCI
CREATE TABLE dw.DimProduct (
    ProductKey      INT             NOT NULL,
    ProductID       NVARCHAR(50)    NOT NULL,
    ProductName     NVARCHAR(200)   NULL,
    Category        NVARCHAR(100)   NULL,
    SubCategory     NVARCHAR(100)   NULL,
    UnitCost        DECIMAL(10,2)   NULL,
    UnitPrice       DECIMAL(10,2)   NULL,
    IsActive        BIT             NOT NULL DEFAULT 1,
    MigratedDate    DATETIME2       NOT NULL DEFAULT GETDATE()
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- 3. DimStore — REPLICATE + CCI
CREATE TABLE dw.DimStore (
    StoreKey        INT             NOT NULL,
    StoreID         NVARCHAR(50)    NOT NULL,
    StoreName       NVARCHAR(150)   NULL,
    Region          NVARCHAR(100)   NULL,
    City            NVARCHAR(100)   NULL,
    Country         NVARCHAR(100)   NULL,
    OpenDate        DATE            NULL,
    MigratedDate    DATETIME2       NOT NULL DEFAULT GETDATE()
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- 4. DimDate — REPLICATE + HEAP (small lookup table)
CREATE TABLE dw.DimDate (
    DateKey             INT             NOT NULL,
    FullDate            DATE            NOT NULL,
    DayOfWeek           TINYINT         NOT NULL,
    DayName             NVARCHAR(15)    NOT NULL,
    MonthNumber         TINYINT         NOT NULL,
    MonthName           NVARCHAR(15)    NOT NULL,
    CalendarQuarter     TINYINT         NOT NULL,
    CalendarYear        SMALLINT        NOT NULL,
    IsWeekend           BIT             NOT NULL DEFAULT 0
)
WITH (
    DISTRIBUTION = REPLICATE,
    HEAP
);
GO

-- 5. FactSales — HASH(CustomerKey) + CCI
--    Hash on CustomerKey because most analytical queries join by customer.
--    CCI enables high-compression columnstore scans for aggregation-heavy BI.
CREATE TABLE dw.FactSales (
    SalesKey        BIGINT          NOT NULL,
    TransactionID   NVARCHAR(100)   NOT NULL,
    CustomerKey     INT             NOT NULL,
    ProductKey      INT             NOT NULL,
    StoreKey        INT             NOT NULL,
    DateKey         INT             NOT NULL,
    Quantity        INT             NOT NULL DEFAULT 1,
    UnitPrice       DECIMAL(10,2)   NOT NULL,
    TotalRevenue    DECIMAL(18,2)   NOT NULL,
    DiscountAmount  DECIMAL(10,2)   NULL DEFAULT 0,
    MigratedDate    DATETIME2       NOT NULL DEFAULT GETDATE()
)
WITH (
    DISTRIBUTION = HASH(CustomerKey),
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- ==========================================
-- Performance Statistics & Validation Queries
-- ==========================================

-- Check distribution skew on FactSales
-- SELECT * FROM sys.dm_pdw_nodes_db_partition_stats WHERE object_id = OBJECT_ID('dw.FactSales');

-- Row count reconciliation post-migration
-- SELECT 'dw.FactSales' AS TableName, COUNT_BIG(*) AS RowCount FROM dw.FactSales
-- UNION ALL
-- SELECT 'dw.DimCustomer', COUNT_BIG(*) FROM dw.DimCustomer
-- UNION ALL
-- SELECT 'dw.DimProduct',  COUNT_BIG(*) FROM dw.DimProduct
-- UNION ALL
-- SELECT 'dw.DimStore',    COUNT_BIG(*) FROM dw.DimStore;
