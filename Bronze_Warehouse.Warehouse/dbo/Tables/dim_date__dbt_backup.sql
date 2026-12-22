CREATE TABLE [dbo].[dim_date__dbt_backup] (
    [DateKey]    INT         NOT NULL,
    [Date]       DATE        NOT NULL,
    [Year]       INT         NOT NULL,
    [Quarter]    INT         NOT NULL,
    [Month]      INT         NOT NULL,
    [MonthName]  VARCHAR (9) NOT NULL,
    [DayOfMonth] INT         NOT NULL,
    [DayOfWeek]  INT         NOT NULL,
    [DayName]    VARCHAR (9) NOT NULL,
    [IsWeekend]  BIT         NOT NULL
);


GO

ALTER TABLE [dbo].[dim_date__dbt_backup]
    ADD CONSTRAINT [PK_dim_date] PRIMARY KEY NONCLUSTERED ([DateKey] ASC) NOT ENFORCED;


GO