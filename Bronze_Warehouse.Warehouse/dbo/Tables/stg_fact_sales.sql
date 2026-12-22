CREATE TABLE [dbo].[stg_fact_sales] (
    [FactSalesKey]  VARCHAR (64)    NOT NULL,
    [TransactionID] VARCHAR (20)    NOT NULL,
    [DateKey]       INT             NOT NULL,
    [CustomerKey]   VARCHAR (64)    NOT NULL,
    [ProductKey]    VARCHAR (64)    NOT NULL,
    [StoreKey]      VARCHAR (64)    NOT NULL,
    [Quantity]      INT             NOT NULL,
    [UnitPrice]     DECIMAL (12, 2) NOT NULL,
    [LineTotal]     DECIMAL (12, 2) NOT NULL
);


GO