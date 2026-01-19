-- ========================================
-- 1. CREATE DATABASE
-- ========================================
CREATE DATABASE retail_etl;
\c retail_etl;

-- ========================================
-- 2. CREATE STAGING TABLE
-- ========================================
-- This is the raw data table where you initially load your sales data
CREATE TABLE retail_sales (
    invoice        VARCHAR,
    stock_code     VARCHAR,
    description    TEXT,
    quantity       INT,
    invoice_date   TIMESTAMP,
    price          NUMERIC(10,2),
    customer_id    INT,
    country        VARCHAR
);

-- ========================================
-- 3. CREATE DIMENSION TABLES
-- ========================================

-- Country Dimension
CREATE TABLE dim_country (
    country    VARCHAR PRIMARY KEY,
    latitude NUMERIC(9,6),
    longitude NUMERIC(9,6)
);

-- Customer Dimension
CREATE TABLE dim_customer (
    customer_id   VARCHAR PRIMARY KEY,
    country       VARCHAR REFERENCES dim_country(country)
);

-- Product Dimension
CREATE TABLE dim_product (
    stock_code    VARCHAR PRIMARY KEY,
    description   TEXT,
    price         NUMERIC(10,2)
);

-- Date Dimension
CREATE TABLE dim_date (
    date_id       DATE PRIMARY KEY,
    year          INT,
    month         INT,
    day           INT,
    day_of_week   VARCHAR
);

-- Time Dimension
CREATE TABLE dim_time (
    time_id    TIME PRIMARY KEY,
    hour       INT,
    minute     INT,
    second     INT
);


-- ========================================
-- 4. CREATE FACT TABLE
-- ========================================

CREATE TABLE fact_sales (
    sale_id       SERIAL PRIMARY KEY,
    invoice       VARCHAR NOT NULL,
    customer_id   VARCHAR REFERENCES dim_customer(customer_id),
    stock_code    VARCHAR REFERENCES dim_product(stock_code),
    date_id       DATE REFERENCES dim_date(date_id),
    time_id       TIME REFERENCES dim_time(time_id),
    quantity      INT,
    price         NUMERIC(10,2)  -- Store the actual price at time of sale
);

-- Optional indexes for faster queries
CREATE INDEX idx_fact_customer ON fact_sales(customer_id);
CREATE INDEX idx_fact_product ON fact_sales(stock_code);
CREATE INDEX idx_fact_date ON fact_sales(date_id);

-- ========================================
-- 5. POPULATE DIMENSION TABLES
-- ========================================

-- Customer Dimension
INSERT INTO dim_customer(customer_id, country)
SELECT customer_id::VARCHAR, country
FROM (
    SELECT customer_id, country,
           ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY customer_id) AS rn
    FROM retail_sales
    WHERE customer_id IS NOT NULL
) AS t
WHERE rn = 1 AND country IN (SELECT country FROM dim_country);


-- Product Dimension
INSERT INTO dim_product(stock_code, description, price)
SELECT stock_code, description, price
FROM (
    SELECT
        stock_code,
        description,
        price,
        ROW_NUMBER() OVER (
            PARTITION BY stock_code
            ORDER BY invoice_date DESC
        ) AS rn
    FROM retail_sales
    WHERE stock_code IS NOT NULL
) t
WHERE rn = 1;


-- Date Dimension
INSERT INTO dim_date (date_id, year, month, day, day_of_week)
SELECT date_id, year, month, day, day_of_week
FROM (
    SELECT
        DATE(invoice_date) AS date_id,
        EXTRACT(YEAR FROM invoice_date)  AS year,
        EXTRACT(MONTH FROM invoice_date) AS month,
        EXTRACT(DAY FROM invoice_date)   AS day,
        TO_CHAR(invoice_date, 'Day')     AS day_of_week,
        ROW_NUMBER() OVER (
            PARTITION BY DATE(invoice_date)
            ORDER BY invoice_date
        ) AS rn
    FROM retail_sales
) t
WHERE rn = 1;


-- Time Dimension
INSERT INTO dim_time (time_id, hour, minute, second)
SELECT time_id, hour, minute, second
FROM (
    SELECT
        invoice_date::TIME AS time_id,
        EXTRACT(HOUR   FROM invoice_date) AS hour,
        EXTRACT(MINUTE FROM invoice_date) AS minute,
        EXTRACT(SECOND FROM invoice_date) AS second,
        ROW_NUMBER() OVER (
            PARTITION BY invoice_date::TIME
            ORDER BY invoice_date
        ) AS rn
    FROM retail_sales
) t
WHERE rn = 1;


-- ========================================
-- 6. POPULATE FACT TABLE
-- ========================================

INSERT INTO fact_sales(invoice, customer_id, stock_code, date_id, quantity, price)
SELECT
    r.invoice,
    r.customer_id::VARCHAR,
    r.stock_code,
    DATE(r.invoice_date) AS date_id,
    r.quantity,
    r.price
FROM retail_sales r
JOIN dim_customer c ON r.customer_id::VARCHAR = c.customer_id
JOIN dim_product p ON r.stock_code = p.stock_code;

-- ========================================
-- 7. CREATE ANALYTICS VIEWS
-- ========================================

-- Top Customers by Total Spending
CREATE VIEW vw_top_customers AS
SELECT
    c.customer_id,
    c.country,
    SUM(f.quantity * f.price) AS total_spent
FROM fact_sales f
JOIN dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.customer_id, c.country
ORDER BY total_spent DESC;

-- Top Products by Revenue and Transactions
CREATE VIEW vw_top_products AS
SELECT
    p.stock_code,
    p.description,
    COUNT(f.invoice) AS total_transactions,
    SUM(f.quantity) AS total_quantity_sold,
    SUM(f.quantity * f.price) AS total_revenue
FROM fact_sales f
JOIN dim_product p ON f.stock_code = p.stock_code
GROUP BY p.stock_code, p.description
ORDER BY total_revenue DESC;

-- Daily Revenue Trend
CREATE VIEW vw_daily_revenue AS
SELECT
    d.date_id,
    SUM(f.quantity * f.price) AS daily_revenue
FROM fact_sales f
JOIN dim_date d ON f.date_id = d.date_id
GROUP BY d.date_id
ORDER BY d.date_id;

-- Map Performance
CREATE OR REPLACE VIEW vw_geo_performance AS
SELECT
    cn.country,
    cn.latitude,
    cn.longitude,
    COUNT(f.sale_id) AS total_transactions,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.quantity * f.price)::numeric, 2) AS total_revenue
FROM fact_sales f
JOIN dim_customer c ON f.customer_id = c.customer_id
JOIN dim_country cn ON c.country = cn.country
GROUP BY cn.country, cn.latitude, cn.longitude;

-- High-Value Customers
CREATE OR REPLACE VIEW vw_monthly_growth AS
SELECT
    d.year,
    d.month,
    ROUND(SUM(f.quantity * f.price)::numeric, 2) AS monthly_revenue,
    COUNT(DISTINCT f.invoice) AS unique_orders
FROM fact_sales f
JOIN dim_date d ON f.date_id = d.date_id
GROUP BY d.year, d.month
ORDER BY d.year, d.month;