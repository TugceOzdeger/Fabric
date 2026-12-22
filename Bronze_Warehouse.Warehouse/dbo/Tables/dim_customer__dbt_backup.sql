CREATE TABLE [dbo].[dim_customer__dbt_backup] (
    [CustomerKey]     VARCHAR (64)  NOT NULL,
    [CustomerID]      VARCHAR (20)  NOT NULL,
    [CustomerSegment] VARCHAR (40)  NOT NULL,
    [City]            VARCHAR (100) NULL,
    [Region]          VARCHAR (100) NULL,
    [SignupDate]      DATE          NOT NULL
);


GO

ALTER TABLE [dbo].[dim_customer__dbt_backup]
    ADD CONSTRAINT [PK_dim_customer] PRIMARY KEY NONCLUSTERED ([CustomerKey] ASC) NOT ENFORCED;


GO