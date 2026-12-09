-- ============================================================
-- E-Commerce Analytics SQL
-- Gold Layer Business Queries
-- ============================================================


-- ============================================================
-- 1. Total Revenue
-- ============================================================

SELECT
    SUM(total_amount) AS total_revenue
FROM fact_orders;


-- ============================================================
-- 2. Total Number of Orders
-- ============================================================

SELECT
    COUNT(DISTINCT order_id) AS total_orders
FROM fact_orders;


-- ============================================================
-- 3. Average Order Value
-- ============================================================

SELECT
    AVG(total_amount) AS average_order_value
FROM fact_orders;


-- ============================================================
-- 4. Revenue by Order Status
-- ============================================================

SELECT
    order_status,
    COUNT(DISTINCT order_id) AS order_count,
    SUM(total_amount) AS revenue
FROM fact_orders
GROUP BY
    order_status
ORDER BY
    revenue DESC;


-- ============================================================
-- 5. Monthly Revenue
-- ============================================================

SELECT
    EXTRACT(YEAR FROM order_date) AS order_year,
    EXTRACT(MONTH FROM order_date) AS order_month,
    SUM(total_amount) AS revenue
FROM fact_orders
GROUP BY
    EXTRACT(YEAR FROM order_date),
    EXTRACT(MONTH FROM order_date)
ORDER BY
    order_year,
    order_month;


-- ============================================================
-- 6. Top 10 Products by Revenue
-- ============================================================

SELECT
    product_id,
    product_name,
    SUM(line_amount) AS revenue
FROM fact_order_items
GROUP BY
    product_id,
    product_name
ORDER BY
    revenue DESC
LIMIT 10;


-- ============================================================
-- 7. Revenue by Product Category
-- ============================================================

SELECT
    category,
    SUM(line_amount) AS revenue
FROM fact_order_items
GROUP BY
    category
ORDER BY
    revenue DESC;


-- ============================================================
-- 8. Revenue by Brand
-- ============================================================

SELECT
    brand,
    SUM(line_amount) AS revenue
FROM fact_order_items
GROUP BY
    brand
ORDER BY
    revenue DESC;


-- ============================================================
-- 9. Top 10 Customers by Revenue
-- ============================================================

SELECT
    customer_id,
    customer_name,
    SUM(total_amount) AS revenue
FROM fact_orders
GROUP BY
    customer_id,
    customer_name
ORDER BY
    revenue DESC
LIMIT 10;


-- ============================================================
-- 10. Payment Method Analysis
-- ============================================================

SELECT
    payment_method,
    COUNT(DISTINCT order_id) AS order_count,
    SUM(total_amount) AS revenue
FROM fact_orders
GROUP BY
    payment_method
ORDER BY
    revenue DESC;


-- ============================================================
-- 11. Units Sold by Category
-- ============================================================

SELECT
    category,
    SUM(quantity) AS units_sold
FROM fact_order_items
GROUP BY
    category
ORDER BY
    units_sold DESC;


-- ============================================================
-- 12. Products with Highest Average Selling Price
-- ============================================================

SELECT
    product_id,
    product_name,
    AVG(unit_price) AS average_selling_price
FROM fact_order_items
GROUP BY
    product_id,
    product_name
ORDER BY
    average_selling_price DESC
LIMIT 10;


-- ============================================================
-- 13. Customer Order Frequency
-- ============================================================

SELECT
    customer_id,
    customer_name,
    COUNT(DISTINCT order_id) AS order_count
FROM fact_orders
GROUP BY
    customer_id,
    customer_name
ORDER BY
    order_count DESC;


-- ============================================================
-- 14. Repeat Customers
-- ============================================================

SELECT
    customer_id,
    customer_name,
    COUNT(DISTINCT order_id) AS order_count
FROM fact_orders
GROUP BY
    customer_id,
    customer_name
HAVING
    COUNT(DISTINCT order_id) > 1
ORDER BY
    order_count DESC;


-- ============================================================
-- 15. Weekend vs Weekday Revenue
-- ============================================================

SELECT
    d.is_weekend,
    SUM(f.total_amount) AS revenue
FROM fact_orders f
JOIN dim_date d
    ON CAST(f.order_date AS DATE) = d.date
GROUP BY
    d.is_weekend
ORDER BY
    d.is_weekend;