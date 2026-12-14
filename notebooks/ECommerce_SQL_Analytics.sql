-- Databricks notebook source
-- MAGIC %md
-- MAGIC # E-Commerce SQL Analytics

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Monthly Revenue and Order Trends

-- COMMAND ----------

-- 1. Monthly Revenue and Order Trends

SELECT
    YEAR(order_date) AS order_year,
    MONTH(order_date) AS order_month,
    DATE_FORMAT(order_date, 'MMMM') AS month_name,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS average_order_value
FROM workspace.ecommerce.fact_orders
GROUP BY
    YEAR(order_date),
    MONTH(order_date),
    DATE_FORMAT(order_date, 'MMMM')
ORDER BY
    order_year,
    order_month;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Product Category Sales

-- COMMAND ----------

-- 2. Product Category Sales

SELECT
    category,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS units_sold,
    ROUND(SUM(line_amount), 2) AS total_revenue,
    ROUND(AVG(line_amount), 2) AS average_line_amount
FROM workspace.ecommerce.fact_order_items
GROUP BY category
ORDER BY total_revenue DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Top 10 Products by Revenue

-- COMMAND ----------

-- 3. Top 10 Products by Revenue

SELECT
    product_id,
    product_name,
    category,
    SUM(quantity) AS units_sold,
    ROUND(SUM(line_amount), 2) AS total_revenue
FROM workspace.ecommerce.fact_order_items
GROUP BY
    product_id,
    product_name,
    category
ORDER BY total_revenue DESC
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Customer Performance by State

-- COMMAND ----------

-- 4. Customer Performance by State

SELECT
    c.state,
    COUNT(DISTINCT o.order_id) AS total_orders,
    COUNT(DISTINCT o.customer_id) AS total_customers,
    ROUND(SUM(o.total_amount), 2) AS total_revenue,
    ROUND(AVG(o.total_amount), 2) AS average_order_value
FROM workspace.ecommerce.fact_orders o
JOIN workspace.ecommerce.dim_customers c
    ON o.customer_id = c.customer_id
GROUP BY c.state
ORDER BY total_revenue DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Order Status Analysis

-- COMMAND ----------

-- 5. Order Status Analysis

SELECT
    order_status,
    COUNT(*) AS total_orders,
    ROUND(
        COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
        2
    ) AS order_percentage,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS average_order_value
FROM workspace.ecommerce.fact_orders
GROUP BY order_status
ORDER BY total_orders DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Weekday vs Weekend Sales

-- COMMAND ----------

-- 6. Weekday vs Weekend Sales

SELECT
    CASE
        WHEN d.is_weekend = TRUE THEN 'Weekend'
        ELSE 'Weekday'
    END AS day_type,
    COUNT(DISTINCT o.order_id) AS total_orders,
    ROUND(SUM(o.total_amount), 2) AS total_revenue,
    ROUND(AVG(o.total_amount), 2) AS average_order_value
FROM workspace.ecommerce.fact_orders o
JOIN workspace.ecommerce.dim_date d
    ON CAST(o.order_date AS DATE) = d.date
GROUP BY
    CASE
        WHEN d.is_weekend = TRUE THEN 'Weekend'
        ELSE 'Weekday'
    END
ORDER BY total_orders DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Top 10 Customers by Lifetime Value

-- COMMAND ----------

-- 7. Top 10 Customers by Lifetime Value

SELECT
    customer_id,
    customer_name,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(SUM(total_amount), 2) AS lifetime_value,
    ROUND(AVG(total_amount), 2) AS average_order_value
FROM workspace.ecommerce.fact_orders
GROUP BY
    customer_id,
    customer_name
ORDER BY lifetime_value DESC
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. Month-over-Month Revenue Growth
-- MAGIC

-- COMMAND ----------

-- 8. Month-over-Month Revenue Growth

WITH monthly_revenue AS (
    SELECT
        YEAR(order_date) AS order_year,
        MONTH(order_date) AS order_month,
        DATE_FORMAT(order_date, 'yyyy-MM') AS year_month,
        ROUND(SUM(total_amount), 2) AS revenue
    FROM workspace.ecommerce.fact_orders
    GROUP BY
        YEAR(order_date),
        MONTH(order_date),
        DATE_FORMAT(order_date, 'yyyy-MM')
),
revenue_comparison AS (
    SELECT
        order_year,
        order_month,
        year_month,
        revenue,
        LAG(revenue) OVER (
            ORDER BY order_year, order_month
        ) AS previous_month_revenue
    FROM monthly_revenue
)
SELECT
    year_month,
    revenue,
    previous_month_revenue,
    ROUND(
        (revenue - previous_month_revenue)
        * 100.0 / NULLIF(previous_month_revenue, 0),
        2
    ) AS mom_growth_percentage
FROM revenue_comparison
ORDER BY order_year, order_month;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 9. Year-over-Year Revenue Growth

-- COMMAND ----------

-- 9. Year-over-Year Revenue Growth

WITH monthly_revenue AS (
    SELECT
        YEAR(order_date) AS order_year,
        MONTH(order_date) AS order_month,
        DATE_FORMAT(order_date, 'yyyy-MM') AS year_month,
        ROUND(SUM(total_amount), 2) AS revenue
    FROM workspace.ecommerce.fact_orders
    GROUP BY
        YEAR(order_date),
        MONTH(order_date),
        DATE_FORMAT(order_date, 'yyyy-MM')
),
revenue_comparison AS (
    SELECT
        order_year,
        order_month,
        year_month,
        revenue,
        LAG(revenue, 12) OVER (
            ORDER BY order_year, order_month
        ) AS previous_year_revenue
    FROM monthly_revenue
)
SELECT
    year_month,
    revenue,
    previous_year_revenue,
    ROUND(
        (revenue - previous_year_revenue)
        * 100.0 / NULLIF(previous_year_revenue, 0),
        2
    ) AS yoy_growth_percentage
FROM revenue_comparison
ORDER BY order_year, order_month;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 10. Payment Method Analysis

-- COMMAND ----------

-- 10. Payment Method Analysis

SELECT
    payment_method,
    COUNT(DISTINCT order_id) AS total_orders,
    ROUND(
        COUNT(DISTINCT order_id) * 100.0 /
        SUM(COUNT(DISTINCT order_id)) OVER (),
        2
    ) AS order_percentage,
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS average_order_value
FROM workspace.ecommerce.fact_orders
GROUP BY payment_method
ORDER BY total_orders DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 11. Return Analysis by Category

-- COMMAND ----------

-- 11. Return Analysis by Category

SELECT
    p.category,
    COUNT(DISTINCT r.return_id) AS total_returns,
    COUNT(DISTINCT r.order_id) AS returned_orders
FROM workspace.ecommerce.silver_returns r
JOIN workspace.ecommerce.silver_orders o
    ON r.order_id = o.order_id
JOIN workspace.ecommerce.silver_order_items oi
    ON r.order_id = oi.order_id
JOIN workspace.ecommerce.silver_products p
    ON oi.product_id = p.product_id
GROUP BY p.category
ORDER BY total_returns DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 12. Shipment Status Analysis

-- COMMAND ----------

-- 12. Shipment Status Analysis

SELECT
    shipment_status,
    COUNT(*) AS total_shipments,
    ROUND(
        COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
        2
    ) AS shipment_percentage
FROM workspace.ecommerce.silver_shipments
GROUP BY shipment_status
ORDER BY total_shipments DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 13. Delivery Time by Carrier

-- COMMAND ----------

-- 13. Delivery Time by Carrier

SELECT
    carrier,
    COUNT(*) AS delivered_shipments,
    ROUND(
        AVG(
            DATEDIFF(
                CAST(delivery_date AS DATE),
                CAST(shipment_date AS DATE)
            )
        ), 2
    ) AS average_delivery_days,
    MIN(
        DATEDIFF(
            CAST(delivery_date AS DATE),
            CAST(shipment_date AS DATE)
        )
    ) AS minimum_delivery_days,
    MAX(
        DATEDIFF(
            CAST(delivery_date AS DATE),
            CAST(shipment_date AS DATE)
        )
    ) AS maximum_delivery_days
FROM workspace.ecommerce.silver_shipments
WHERE shipment_status = 'Delivered'
  AND delivery_date IS NOT NULL
  AND shipment_date IS NOT NULL
GROUP BY carrier
ORDER BY average_delivery_days ASC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 14. Customer Repeat-Purchase Segmentation

-- COMMAND ----------

-- 14. Customer Repeat-Purchase Segmentation

WITH customer_orders AS (
    SELECT
        customer_id,
        COUNT(DISTINCT order_id) AS total_orders,
        SUM(total_amount) AS lifetime_value
    FROM workspace.ecommerce.fact_orders
    GROUP BY customer_id
)
SELECT
    CASE
        WHEN total_orders = 1 THEN 'One-time Customer'
        WHEN total_orders BETWEEN 2 AND 5 THEN 'Repeat Customer (2-5 Orders)'
        ELSE 'Loyal Customer (6+ Orders)'
    END AS customer_segment,
    COUNT(*) AS total_customers,
    ROUND(
        COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (),
        2
    ) AS customer_percentage,
    ROUND(AVG(total_orders), 2) AS average_orders,
    ROUND(AVG(lifetime_value), 2) AS average_lifetime_value
FROM customer_orders
GROUP BY
    CASE
        WHEN total_orders = 1 THEN 'One-time Customer'
        WHEN total_orders BETWEEN 2 AND 5 THEN 'Repeat Customer (2-5 Orders)'
        ELSE 'Loyal Customer (6+ Orders)'
    END
ORDER BY average_orders;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC