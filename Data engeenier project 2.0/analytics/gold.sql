CREATE NAMESPACE IF NOT EXISTS lake.gold;
CREATE OR REPLACE TABLE lake.gold.dim_customer USING iceberg AS
SELECT id AS customer_key, first_name, last_name, created_at FROM lake.silver.customers WHERE NOT deleted;
CREATE OR REPLACE TABLE lake.gold.dim_product USING iceberg AS
SELECT id AS product_key, name, category, price AS catalog_price, active FROM lake.silver.products WHERE NOT deleted;
CREATE OR REPLACE TABLE lake.gold.dim_payment_method USING iceberg AS
SELECT DISTINCT method FROM lake.silver.payments WHERE NOT deleted;
CREATE OR REPLACE TABLE lake.gold.dim_date USING iceberg AS
SELECT d AS date_key, year(d) AS year_number, month(d) AS month_number, dayofmonth(d) AS day_number
FROM (SELECT explode(sequence(min(CAST(created_at AS date)), max(CAST(created_at AS date)), interval 1 day)) AS d FROM lake.silver.orders WHERE NOT deleted);
CREATE OR REPLACE TABLE lake.gold.fact_orders USING iceberg AS
SELECT o.id AS order_id, o.customer_id AS customer_key, CAST(o.created_at AS date) AS date_key,
	   o.created_at AS order_timestamp, o.total_amount, o.status AS order_status,
	   o.status IN ('PAID','SHIPPED','DELIVERED') AS counted_sale, s.first_shipped_at, s.completed_at
FROM lake.silver.orders o LEFT JOIN
(SELECT order_id, min(shipped_at) AS first_shipped_at, CASE WHEN count(delivered_at)=count(*) THEN max(delivered_at) END AS completed_at FROM lake.silver.shipments WHERE NOT deleted GROUP BY order_id) s
ON o.id=s.order_id WHERE NOT o.deleted;
CREATE OR REPLACE TABLE lake.gold.fact_order_items USING iceberg AS
SELECT id AS item_id, order_id, product_id AS product_key, quantity, unit_price, quantity*unit_price AS line_amount
FROM lake.silver.order_items WHERE NOT deleted;
CREATE OR REPLACE TABLE lake.gold.fact_payments USING iceberg AS
SELECT id AS payment_id, order_id, method, amount, status, created_at FROM lake.silver.payments WHERE NOT deleted;
CREATE OR REPLACE TABLE lake.gold.hourly_sales USING iceberg AS
SELECT date_trunc('hour',order_timestamp) AS order_hour, count(*) AS orders_count,
	   sum(CASE WHEN counted_sale THEN total_amount ELSE 0 END) AS revenue,
	   avg(CASE WHEN counted_sale THEN total_amount END) AS aov,
	   sum(CASE WHEN order_status='CANCELLED' THEN 1 ELSE 0 END) AS cancellations
FROM lake.gold.fact_orders GROUP BY date_trunc('hour',order_timestamp);