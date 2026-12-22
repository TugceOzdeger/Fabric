CREATE TABLE [dbo].[stg_dim_product] (
    [ProductKey]  VARCHAR (64)    NOT NULL,
    [ProductID]   VARCHAR (20)    NOT NULL,
    [ProductName] VARCHAR (200)   NOT NULL,
    [Category]    VARCHAR (100)   NOT NULL,
    [UnitPrice]   DECIMAL (12, 2) NOT NULL,
    [UnitCost]    DECIMAL (12, 2) NOT NULL
);


GO