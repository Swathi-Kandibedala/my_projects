-- ==========================================
-- Azure Synapse Analytics Star-Schema DDL
-- Author: Swathi Kandibedala (Azure Data Engineer)
--
-- Description:
-- Creates the Data Warehouse schemas optimized for Synapse Analytics.
-- Leverages HASH distribution on high-cardinality keys for Facts,
-- REPLICATE distribution for medium/small Dimensions, and
-- Clustered Columnstore Indexes (CCI) for optimal query scan rates.
-- Includes SCD Type 2 fields for point-in-time reporting history.
-- ==========================================

-- Create Schemas
CREATE SCHEMA dw;
GO

-- 1. DimCustomer (Replicated Distribution for Dimension Join optimization, CCI index)
CREATE TABLE dw.DimCustomer (
    CustomerKey INT IDENTITY(1,1) NOT NULL, -- Surrogate Key
    CustomerID NVARCHAR(50) NOT NULL,      -- Business Key
    CustomerName NVARCHAR(150) NULL,
    Email NVARCHAR(100) NULL,
    Country NVARCHAR(100) NULL,
    StartDate DATE NOT NULL,                -- SCD Type 2 Timeline
    EndDate DATE NULL,                      -- SCD Type 2 Timeline
    IsActive BIT NOT NULL DEFAULT 1         -- Active Flag
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- 2. DimStore (Replicated Distribution)
CREATE TABLE dw.DimStore (
    StoreKey INT IDENTITY(1,1) NOT NULL,
    StoreID NVARCHAR(50) NOT NULL,
    StoreName NVARCHAR(100) NULL,
    City NVARCHAR(100) NULL,
    Region NVARCHAR(100) NULL,
    IsActive BIT NOT NULL DEFAULT 1
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- 3. DimDate (Replicated Distribution for small dimension table)
CREATE TABLE dw.DimDate (
    DateKey INT NOT NULL,
    FullDate DATE NOT NULL,
    DayNumberOfWeek TINYINT NOT NULL,
    DayNameOfWeek NVARCHAR(15) NOT NULL,
    DayNumberOfMonth TINYINT NOT NULL,
    MonthNumberOfYear TINYINT NOT NULL,
    MonthName NVARCHAR(15) NOT NULL,
    CalendarQuarter TINYINT NOT NULL,
    CalendarYear INT NOT NULL
)
WITH (
    DISTRIBUTION = REPLICATE,
    HEAP
);
GO

-- 4. FactSales (Hash distributed on CustomerKey to facilitate colocated joins, Clustered Columnstore Index)
CREATE TABLE dw.FactSales (
    SalesKey BIGINT IDENTITY(1,1) NOT NULL,
    TransactionID NVARCHAR(100) NOT NULL,
    CustomerKey INT NOT NULL,
    StoreKey INT NOT NULL,
    DateKey INT NOT NULL,
    TotalRevenue DECIMAL(18,2) NOT NULL,
    TotalItems INT NOT NULL,
    SalesTimestamp DATETIME2 NOT NULL,
    CreatedDate DATETIME2 NOT NULL DEFAULT GETDATE()
)
WITH (
    DISTRIBUTION = HASH(CustomerKey),
    CLUSTERED COLUMNSTORE INDEX
);
GO

-- ==========================================
-- Sample Star-Schema Join Query (Optimized Execution Plan)
-- ==========================================
/*
SELECT 
    c.CustomerName,
    s.StoreName,
    d.CalendarYear,
    d.MonthName,
    SUM(f.TotalRevenue) AS AggregatedRevenue
FROM dw.FactSales f
INNER JOIN dw.DimCustomer c ON f.CustomerKey = c.CustomerKey
INNER JOIN dw.DimStore s ON f.StoreKey = s.StoreKey
INNER JOIN dw.DimDate d ON f.DateKey = d.DateKey
WHERE c.IsActive = 1
GROUP BY c.CustomerName, s.StoreName, d.CalendarYear, d.MonthName
ORDER BY AggregatedRevenue DESC;
*/
