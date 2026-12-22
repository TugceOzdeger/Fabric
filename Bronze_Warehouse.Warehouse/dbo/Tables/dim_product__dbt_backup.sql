CREATE TABLE [dbo].[dim_product__dbt_backup] (
    [ProductKey]  VARCHAR (64)    NOT NULL,
    [ProductID]   VARCHAR (20)    NOT NULL,
    [ProductName] VARCHAR (200)   NOT NULL,
    [Category]    VARCHAR (100)   NOT NULL,
    [UnitPrice]   DECIMAL (12, 2) NOT NULL,
    [UnitCost]    DECIMAL (12, 2) NOT NULL
);


GO

ALTER TABLE [dbo].[dim_product__dbt_backup]
    ADD CONSTRAINT [PK_dim_product] PRIMARY KEY NONCLUSTERED ([ProductKey] ASC) NOT ENFORCED;


GO