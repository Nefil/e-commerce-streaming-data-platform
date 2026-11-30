SELECT order_hour, orders_count, revenue, aov, cancellations FROM lake.gold.hourly_sales ORDER BY order_hour DESC;
SELECT CAST(order_hour AS date) AS day, sum(revenue) AS revenue FROM lake.gold.hourly_sales GROUP BY 1 ORDER BY 1;
SELECT date_trunc('month',order_hour) AS month, sum(revenue) AS revenue FROM lake.gold.hourly_sales GROUP BY 1 ORDER BY 1;
SELECT p.name, sum(i.quantity) AS units, sum(i.line_amount) AS revenue FROM lake.gold.fact_order_items i JOIN lake.gold.fact_orders o USING(order_id) JOIN lake.gold.dim_product p USING(product_key) WHERE o.counted_sale GROUP BY p.product_key,p.name ORDER BY units DESC LIMIT 10;
SELECT count_if(status='FAILED') AS failed, 100.0*count_if(status='SUCCESS')/nullif(count(*),0) AS success_pct FROM lake.gold.fact_payments;
SELECT 100.0*count_if(order_status='CANCELLED')/nullif(count(*),0) AS cancelled_pct, avg(date_diff('second',order_timestamp,first_shipped_at)) AS avg_seconds_to_ship FROM lake.gold.fact_orders;
SELECT CAST(created_at AS date) AS day, count(*) AS new_customers FROM lake.gold.dim_customer GROUP BY 1 ORDER BY 1;