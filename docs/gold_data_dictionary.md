# Gold Layer Data Dictionary

## Overview

The Gold layer contains analytics-ready datasets built from the validated Silver layer.

The Gold layer follows a star-schema design with:

- Fact tables for measurable business events
- Dimension tables for descriptive business attributes

---

# Fact Tables

## fact_orders

Grain: One row per order.

| Column | Description |
|---|---|
| order_id | Unique identifier for the order |
| customer_id | Customer who placed the order |
| customer_name | Full customer name |
| email | Customer email address |
| order_date | Date the order was placed |
| order_status | Current status of the order |
| payment_method | Payment method used |
| total_amount | Total monetary value of the order |

### Business Uses

- Total revenue
- Revenue by month
- Revenue by customer
- Orders by status
- Average order value
- Payment method analysis

---

## fact_order_items

Grain: One row per order item.

| Column | Description |
|---|---|
| order_item_id | Unique identifier for the order item |
| order_id | Associated order |
| customer_id | Customer who placed the order |
| product_id | Product purchased |
| product_name | Name of the purchased product |
| category | Product category |
| brand | Product brand |
| quantity | Number of units purchased |
| unit_price | Price per unit |
| line_amount | Quantity multiplied by unit price |
| order_date | Date the order was placed |
| order_status | Order status |
| payment_method | Payment method used |

### Business Uses

- Product sales
- Category performance
- Brand performance
- Units sold
- Product revenue
- Average selling price
- Top-selling products

---

# Dimension Tables

## dim_customers

Grain: One row per customer.

| Column | Description |
|---|---|
| customer_id | Unique customer identifier |
| customer_name | Full customer name |
| first_name | Customer first name |
| last_name | Customer last name |
| email | Customer email |
| city | Customer city |
| state | Customer state |
| signup_date | Customer registration date |

### Business Uses

- Customer segmentation
- Customer geography
- Customer acquisition analysis
- Repeat customer analysis

---

## dim_products

Grain: One row per product.

| Column | Description |
|---|---|
| product_id | Unique product identifier |
| product_name | Product name |
| category | Product category |
| brand | Product brand |
| price | Current product price |
| stock_quantity | Current available stock |

### Business Uses

- Product analysis
- Category analysis
- Brand analysis
- Inventory analysis
- Product performance

---

## dim_date

Grain: One row per calendar date.

| Column | Description |
|---|---|
| date_key | Integer date key in YYYYMMDD format |
| date | Calendar date |
| year | Calendar year |
| quarter | Calendar quarter |
| month | Month number |
| month_name | Month name |
| week | ISO week number |
| day | Day of month |
| day_name | Day name |
| is_weekend | Indicates whether the date falls on Saturday or Sunday |

### Business Uses

- Daily analysis
- Monthly analysis
- Quarterly analysis
- Yearly analysis
- Weekday/weekend analysis
- Time-based Power BI filtering

---

# Star Schema Relationships

```text
                    dim_customers
                         |
                         |
                    customer_id
                         |
                         v
                   fact_orders
                         |
                         |
                    order_id
                         |
                         v
                 fact_order_items
                    /         \
                   /           \
            product_id       order_date
                /               \
               v                 v
        dim_products          dim_date