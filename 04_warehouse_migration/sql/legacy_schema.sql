-- ==========================================
-- Legacy SQL Server Data Warehouse - Source Schema
-- Author: Swathi Kandibedala (Azure Data Engineer)
--
-- Description:
-- Represents the on-premises SQL Server DW schema that is being
-- migrated to Azure Synapse Analytics. Includes classic star-schema
-- tables with rowstore indexes and identity-based surrogate keys.
-- ==========================================

USE LegacyDW;
GO

-- 1. DimCustomer (Rowstore B-Tree Index, typical on-prem pattern)
CREATE TABLE dbo.DimCustomer (
    CustomerKey     INT IDENTITY(1,1) PRIMARY KEY CLUSTERED,
    CustomerID      NVARCHAR(50)    NOT NULL,
    CustomerName    NVARCHAR(150)   NULL,
    Email           NVARCHAR(100)   NULL,
    Phone           NVARCHAR(30)    NULL,
    Address         NVARCHAR(250)   NULL,
    City            NVARCHAR(100)   NULL,
    Country         NVARCHAR(100)   NULL,
    StartDate       DATE            NOT NULL DEFAULT GETDATE(),
    EndDate         DATE            NULL,
    IsActive        BIT             NOT NULL DEFAULT 1,
    CreatedDate     DATETIME        NOT NULL DEFAULT GETDATE()
);
GO

CREATE NONCLUSTERED INDEX IX_DimCustomer_CustomerID ON dbo.DimCustomer(CustomerID);
GO

-- 2. DimProduct
CREATE TABLE dbo.DimProduct (
    ProductKey      INT IDENTITY(1,1) PRIMARY KEY CLUSTERED,
    ProductID       NVARCHAR(50)    NOT NULL,
    ProductName     NVARCHAR(200)   NULL,
    Category        NVARCHAR(100)   NULL,
    SubCategory     NVARCHAR(100)   NULL,
    UnitCost        DECIMAL(10,2)   NULL,
    UnitPrice       DECIMAL(10,2)   NULL,
    IsActive        BIT             NOT NULL DEFAULT 1
);
GO

-- 3. DimStore
CREATE TABLE dbo.DimStore (
    StoreKey        INT IDENTITY(1,1) PRIMARY KEY CLUSTERED,
    StoreID         NVARCHAR(50)    NOT NULL,
    StoreName       NVARCHAR(150)   NULL,
    Region          NVARCHAR(100)   NULL,
    City            NVARCHAR(100)   NULL,
    Country         NVARCHAR(100)   NULL,
    OpenDate        DATE            NULL
);
GO

-- 4. DimDate
CREATE TABLE dbo.DimDate (
    DateKey             INT             PRIMARY KEY CLUSTERED,
    FullDate            DATE            NOT NULL,
    DayOfWeek           TINYINT         NOT NULL,
    DayName             NVARCHAR(15)    NOT NULL,
    MonthNumber         TINYINT         NOT NULL,
    MonthName           NVARCHAR(15)    NOT NULL,
    CalendarQuarter     TINYINT         NOT NULL,
    CalendarYear        SMALLINT        NOT NULL,
    IsWeekend           BIT             NOT NULL DEFAULT 0
);
GO

-- 5. FactSales (Central Fact Table)
CREATE TABLE dbo.FactSales (
    SalesKey        BIGINT IDENTITY(1,1) PRIMARY KEY CLUSTERED,
    TransactionID   NVARCHAR(100)   NOT NULL,
    CustomerKey     INT             NOT NULL,
    ProductKey      INT             NOT NULL,
    StoreKey        INT             NOT NULL,
    DateKey         INT             NOT NULL,
    Quantity        INT             NOT NULL DEFAULT 1,
    UnitPrice       DECIMAL(10,2)   NOT NULL,
    TotalRevenue    DECIMAL(18,2)   NOT NULL,
    DiscountAmount  DECIMAL(10,2)   NULL DEFAULT 0,
    CreatedDate     DATETIME        NOT NULL DEFAULT GETDATE(),
    CONSTRAINT FK_Fact_Customer FOREIGN KEY (CustomerKey) REFERENCES dbo.DimCustomer(CustomerKey),
    CONSTRAINT FK_Fact_Product  FOREIGN KEY (ProductKey)  REFERENCES dbo.DimProduct(ProductKey),
    CONSTRAINT FK_Fact_Store    FOREIGN KEY (StoreKey)    REFERENCES dbo.DimStore(StoreKey),
    CONSTRAINT FK_Fact_Date     FOREIGN KEY (DateKey)     REFERENCES dbo.DimDate(DateKey)
);
GO

CREATE NONCLUSTERED INDEX IX_FactSales_TransactionID ON dbo.FactSales(TransactionID);
CREATE NONCLUSTERED INDEX IX_FactSales_DateKey       ON dbo.FactSales(DateKey);
GO
