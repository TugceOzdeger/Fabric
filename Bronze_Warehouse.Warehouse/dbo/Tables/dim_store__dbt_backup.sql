CREATE TABLE [dbo].[dim_store__dbt_backup] (
    [StoreKey]  VARCHAR (64)  NOT NULL,
    [StoreID]   VARCHAR (20)  NOT NULL,
    [StoreName] VARCHAR (200) NOT NULL,
    [City]      VARCHAR (100) NOT NULL,
    [Region]    VARCHAR (100) NOT NULL,
    [StoreType] VARCHAR (40)  NOT NULL
);


GO

ALTER TABLE [dbo].[dim_store__dbt_backup]
    ADD CONSTRAINT [PK_dim_store] PRIMARY KEY NONCLUSTERED ([StoreKey] ASC) NOT ENFORCED;


GO