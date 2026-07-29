-- Total Sales 

SELECT
    ROUND(SUM(total_amount),2) AS total_sales
FROM retail_catalog.gold.fact_sales;


-- Total Orders 

SELECT
    COUNT(DISTINCT order_id) AS total_orders
FROM retail_catalog.gold.fact_sales;

-- Average Order Value

SELECT
    ROUND(
        SUM(total_amount) /
        COUNT(DISTINCT order_id),
        2
    ) AS average_order_value
FROM retail_catalog.gold.fact_sales;


-- High Value Orders

SELECT
    is_high_value_order,
    COUNT(*) AS total_orders
FROM retail_catalog.gold.fact_sales
GROUP BY is_high_value_order;



-- Order Value Distribution
SELECT
    order_value_category,
    COUNT(*) AS total_orders
FROM retail_catalog.gold.fact_sales
GROUP BY order_value_category;

-- Delivery Performance

SELECT
    delivery_performance,
    COUNT(*) AS total_orders
FROM retail_catalog.gold.fact_sales
GROUP BY delivery_performance;

-- Top Product Categories by Sales

SELECT
    product_category_name,
    ROUND(SUM(total_amount),2) AS total_sales
FROM retail_catalog.gold.fact_sales
GROUP BY product_category_name
ORDER BY total_sales DESC
LIMIT 10;

-- Sales by Customer State
SELECT
    customer_state,
    ROUND(SUM(total_amount),2) AS total_sales
FROM retail_catalog.gold.fact_sales
GROUP BY customer_state
ORDER BY total_sales DESC;

-- Average Shipping Cost %

SELECT
    ROUND(AVG(shipping_cost_percentage),2) AS avg_shipping_percentage
FROM retail_catalog.gold.fact_sales;


-- Top 10 Most Expensive Products Sold


SELECT
    product_category_name,
    MAX(price) AS max_price
FROM retail_catalog.gold.fact_sales
GROUP BY product_category_name
ORDER BY max_price DESC
LIMIT 10;