-- ================================================================
-- ClickstreamDB v2 — schema theo báo cáo đề tài
--   Fact_Events          : lịch sử sự kiện (tầng batch nạp từ HDFS/Spark)
--   Fact_Vouchers        : lịch sử voucher phát ra (tầng speed)
--   Agg_Hourly_Cart_Stats: tổng hợp theo giờ (Spark batch view)
--   Agg_Product_Stats    : tổng hợp theo sản phẩm (Spark batch view)
--   Decision_Stats       : thống kê quyết định ML (shadow/active/holdout)
-- ================================================================
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = N'ClickstreamDB')
    CREATE DATABASE ClickstreamDB;
GO

USE ClickstreamDB;
GO

IF OBJECT_ID('Fact_Events', 'U') IS NOT NULL DROP TABLE Fact_Events;
CREATE TABLE Fact_Events (
    event_id      NVARCHAR(50)  NOT NULL PRIMARY KEY,
    user_id       NVARCHAR(50)  NOT NULL,
    session_id    NVARCHAR(60)  NOT NULL,
    action        NVARCHAR(20)  NOT NULL,
    product_id    NVARCHAR(50)  NOT NULL,
    price_vnd     INT           NOT NULL,
    event_time    DATETIME2     NOT NULL,
    device        NVARCHAR(20)  NULL,
    referrer      NVARCHAR(20)  NULL
);

IF OBJECT_ID('Fact_Vouchers', 'U') IS NOT NULL DROP TABLE Fact_Vouchers;
CREATE TABLE Fact_Vouchers (
    voucher_log_id INT IDENTITY(1,1) PRIMARY KEY,
    user_id        NVARCHAR(50) NOT NULL,
    session_id     NVARCHAR(60) NULL,
    cart_value_vnd INT           NULL,
    voucher_code   NVARCHAR(20)  NOT NULL,
    p_abandon      FLOAT         NULL,
    model_id       NVARCHAR(60)  NULL,
    ev_vnd         FLOAT         NULL,
    trigger_reason NVARCHAR(40)  NULL,
    issued_at      DATETIME2     NOT NULL DEFAULT SYSDATETIME(),
    is_redeemed    BIT           NOT NULL DEFAULT 0
);

IF OBJECT_ID('Agg_Hourly_Cart_Stats', 'U') IS NOT NULL DROP TABLE Agg_Hourly_Cart_Stats;
CREATE TABLE Agg_Hourly_Cart_Stats (
    stat_date            DATE  NOT NULL,
    hour_of_day          INT   NOT NULL,
    total_events         INT   NOT NULL DEFAULT 0,
    total_carts_created  INT   NOT NULL DEFAULT 0,
    total_carts_abandoned INT  NOT NULL DEFAULT 0,
    total_checkouts      INT   NOT NULL DEFAULT 0,
    abandonment_rate     FLOAT NULL,
    vouchers_issued      INT   NOT NULL DEFAULT 0,
    PRIMARY KEY (stat_date, hour_of_day)
);

IF OBJECT_ID('Agg_Product_Stats', 'U') IS NOT NULL DROP TABLE Agg_Product_Stats;
CREATE TABLE Agg_Product_Stats (
    product_id           NVARCHAR(50) PRIMARY KEY,
    product_name         NVARCHAR(100) NULL,
    price_vnd            INT   NOT NULL,
    total_views          INT   NOT NULL DEFAULT 0,
    total_add_to_cart    INT   NOT NULL DEFAULT 0,
    total_checkout       INT   NOT NULL DEFAULT 0,
    abandoned_count      INT   NOT NULL DEFAULT 0,
    abandonment_rate_pct FLOAT NULL,
    conversion_rate_pct  FLOAT NULL
);

IF OBJECT_ID('Decision_Stats', 'U') IS NOT NULL DROP TABLE Decision_Stats;
CREATE TABLE Decision_Stats (
    stat_date    DATE  NOT NULL,
    hour_of_day  INT   NOT NULL,
    decisions_total INT NOT NULL DEFAULT 0,
    intervened  INT NOT NULL DEFAULT 0,
    skipped     INT NOT NULL DEFAULT 0,
    holdout     INT NOT NULL DEFAULT 0,
    shadow_fired INT NOT NULL DEFAULT 0,
    PRIMARY KEY (stat_date, hour_of_day)
);
GO

-- Khai báo tên sản phẩm để dashboard hiển thị
IF OBJECT_ID('Dim_Products', 'U') IS NOT NULL DROP TABLE Dim_Products;
CREATE TABLE Dim_Products (
    product_id   NVARCHAR(50) PRIMARY KEY,
    product_name NVARCHAR(100) NOT NULL,
    price_vnd    INT NOT NULL
);
INSERT INTO Dim_Products VALUES
('prod_5501', N'Tai nghe Gaming Pro',   500000),
('prod_5502', N'Chuột không dây RGB',   250000),
('prod_5503', N'Bàn phím cơ Custom',   1200000),
('prod_5504', N'Webcam Full HD',        350000),
('prod_5505', N'Màn hình 24" 100Hz',    890000),
('prod_5506', N'Lót chuột XXL',         150000);
GO

PRINT N'ClickstreamDB v2 schema đã tạo xong';