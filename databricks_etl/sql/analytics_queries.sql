-- Databricks SQL / Spark SQL Analytics Queries
-- Assumes Delta tables are registered as `silver_transactions` and `gold_customer_rfm`
-- (or queried directly via delta.`<path>`).

-- 1. Executive KPIs (matches Tableau Dashboard KPIs)
SELECT
    COUNT(transaction_id) AS total_transactions,
    ROUND(SUM(amount), 2) AS total_revenue,
    ROUND(SUM(amount) / COUNT(transaction_id), 2) AS avg_order_value,
    COUNT(DISTINCT customer_id) AS unique_customers,
    ROUND(COUNT(DISTINCT customer_id) * 100.0 / COUNT(transaction_id), 2) AS engagement_rate_pct
FROM silver_transactions;

-- 2. Monthly Revenue Trend
SELECT
    purchase_month,
    COUNT(transaction_id) AS total_transactions,
    COUNT(DISTINCT customer_id) AS active_customers,
    ROUND(SUM(amount), 2) AS total_revenue,
    ROUND(AVG(amount), 2) AS avg_order_value
FROM silver_transactions
GROUP BY purchase_month
ORDER BY purchase_month;

-- 3. Revenue by City
SELECT
    city,
    COUNT(transaction_id) AS total_transactions,
    COUNT(DISTINCT customer_id) AS unique_customers,
    ROUND(SUM(amount), 2) AS total_revenue,
    ROUND(AVG(amount), 2) AS avg_order_value
FROM silver_transactions
GROUP BY city
ORDER BY total_revenue DESC;

-- 4. Top 10 Customers by Revenue
SELECT
    customer_id,
    city,
    membership_type,
    frequency AS total_transactions,
    recency AS days_since_reference_date,
    monetary AS total_spend,
    segment_name,
    aligned_cluster AS cluster_id
FROM gold_customer_rfm
ORDER BY monetary DESC
LIMIT 10;

-- 5. Discount Impact Analysis
SELECT
    discount_applied,
    discount_label,
    COUNT(transaction_id) AS total_transactions,
    ROUND(SUM(amount), 2) AS total_revenue,
    ROUND(AVG(amount), 2) AS avg_order_value
FROM silver_transactions
GROUP BY discount_applied, discount_label
ORDER BY discount_applied;

-- 6. Customer Segment Summary (RFM + K-Means)
SELECT
    aligned_cluster AS cluster_id,
    segment_name,
    COUNT(customer_id) AS customer_count,
    SUM(frequency) AS total_transactions,
    ROUND(AVG(recency), 2) AS avg_recency_days,
    ROUND(AVG(frequency), 2) AS avg_frequency,
    ROUND(AVG(monetary), 2) AS avg_monetary,
    ROUND(SUM(monetary), 2) AS segment_revenue,
    ROUND(SUM(monetary) * 100.0 / SUM(SUM(monetary)) OVER (), 2) AS revenue_share_pct
FROM gold_customer_rfm
GROUP BY aligned_cluster, segment_name
ORDER BY segment_revenue DESC;

