CREATE TABLE [dbo].[stg_dim_store] (
    [StoreKey]  VARCHAR (64)  NOT NULL,
    [StoreID]   VARCHAR (20)  NOT NULL,
    [StoreName] VARCHAR (200) NOT NULL,
    [City]      VARCHAR (100) NOT NULL,
    [Region]    VARCHAR (100) NOT NULL,
    [StoreType] VARCHAR (40)  NOT NULL
);


GO