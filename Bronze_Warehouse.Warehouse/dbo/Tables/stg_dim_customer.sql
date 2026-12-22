CREATE TABLE [dbo].[stg_dim_customer] (
    [CustomerKey]     VARCHAR (64)  NOT NULL,
    [CustomerID]      VARCHAR (20)  NOT NULL,
    [CustomerSegment] VARCHAR (40)  NOT NULL,
    [City]            VARCHAR (100) NULL,
    [Region]          VARCHAR (100) NULL,
    [SignupDate]      DATE          NOT NULL
);


GO