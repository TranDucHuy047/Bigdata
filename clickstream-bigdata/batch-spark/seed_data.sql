USE ClickstreamDB;
GO

IF OBJECT_ID('HourlyAbandonmentStats', 'U') IS NOT NULL DROP TABLE HourlyAbandonmentStats;
CREATE TABLE HourlyAbandonmentStats (
    event_hour INT,
    total_events INT,
    total_views INT,
    total_add_to_cart INT,
    total_checkout INT,
    total_remove_cart INT,
    abandoned_count INT,
    abandonment_rate_pct FLOAT
);

INSERT INTO HourlyAbandonmentStats VALUES
(14, 1250, 750, 310, 120, 40, 190, 61.29),
(15, 1890, 1140, 470, 180, 50, 290, 61.70),
(16, 2450, 1470, 610, 240, 60, 370, 60.66),
(17, 3100, 1860, 780, 310, 70, 470, 60.26),
(18, 4200, 2520, 1050, 410, 90, 640, 60.95),
(19, 5600, 3360, 1400, 530, 120, 870, 62.14),
(20, 6800, 4080, 1700, 620, 140, 1080, 63.53);

IF OBJECT_ID('ProductAbandonmentStats', 'U') IS NOT NULL DROP TABLE ProductAbandonmentStats;
CREATE TABLE ProductAbandonmentStats (
    product_id NVARCHAR(50),
    price_vnd INT,
    total_views INT,
    total_add_to_cart INT,
    total_checkout INT,
    total_remove_cart INT,
    abandoned_count INT,
    abandonment_rate_pct FLOAT,
    conversion_rate_pct FLOAT
);

INSERT INTO ProductAbandonmentStats VALUES
('prod_5503', 1200000, 3800, 950, 210, 95, 740, 77.89, 22.11),
('prod_5501', 500000, 5100, 1280, 490, 80, 790, 61.72, 38.28),
('prod_5505', 890000, 3200, 800, 310, 60, 490, 61.25, 38.75),
('prod_5504', 350000, 4400, 1100, 480, 70, 620, 56.36, 43.64),
('prod_5502', 250000, 6200, 1550, 780, 90, 770, 49.68, 50.32);
GO
