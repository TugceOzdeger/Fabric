CREATE TABLE [dbo].[stg_dim_date] (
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