-- ════════════════════════════════════════════════════════════════════════════
-- StreamLens — useful queries (run in pgAdmin's Query Tool or with psql)
--     psql -U postgres -d streamlens -f database/queries.sql
-- ════════════════════════════════════════════════════════════════════════════

-- ── Row counts per table ────────────────────────────────────────────────────
SELECT 'categories' AS table_name, COUNT(*) FROM categories
UNION ALL SELECT 'products',    COUNT(*) FROM products
UNION ALL SELECT 'customers',   COUNT(*) FROM customers
UNION ALL SELECT 'addresses',   COUNT(*) FROM addresses
UNION ALL SELECT 'companies',   COUNT(*) FROM companies
UNION ALL SELECT 'orders',      COUNT(*) FROM orders
UNION ALL SELECT 'order_items', COUNT(*) FROM order_items;

-- ── Business KPIs ───────────────────────────────────────────────────────────
SELECT COUNT(*)                          AS orders,
       COUNT(DISTINCT customer_id)       AS customers,
       SUM(gross_amount)                 AS gross_revenue,
       SUM(net_amount)                   AS net_revenue,
       SUM(discount_amount)              AS discounts_given,
       ROUND(AVG(net_amount), 2)         AS avg_order_value,
       SUM(total_quantity)               AS units_sold
FROM orders;

-- ── Revenue by category (analytics view) ────────────────────────────────────
SELECT category_name, products_count, units_sold, net_revenue, avg_rating, low_stock_products
FROM mv_category_sales
ORDER BY net_revenue DESC;

-- ── Top 10 products by net revenue ──────────────────────────────────────────
SELECT title, category_name, brand, units_sold, orders_count, net_revenue
FROM mv_product_sales
ORDER BY net_revenue DESC
LIMIT 10;

-- ── Stock alerts ────────────────────────────────────────────────────────────
SELECT p.title, c.category_name, p.stock, p.stock_status, p.availability_status
FROM products p JOIN categories c USING (category_slug)
WHERE p.stock_status <> 'In Stock'
ORDER BY p.stock;

-- ── Full order detail: customer → order → lines → product ───────────────────
SELECT o.order_id, cu.full_name, a.city, a.state,
       oi.line_number, p.title, oi.quantity, oi.unit_price, oi.line_net
FROM orders o
JOIN customers cu   ON cu.customer_id = o.customer_id
JOIN addresses a    ON a.customer_id = cu.customer_id
JOIN order_items oi ON oi.order_id = o.order_id
JOIN products p     ON p.product_id = oi.product_id
ORDER BY o.order_id, oi.line_number
LIMIT 50;

-- ── Integrity checks (each should return 0) ─────────────────────────────────
SELECT COUNT(*) AS orders_whose_total_differs_from_lines
FROM orders o
JOIN (SELECT order_id, SUM(line_gross) s FROM order_items GROUP BY order_id) i USING (order_id)
WHERE ABS(o.gross_amount - i.s) > 0.05;

SELECT COUNT(*) AS customers_without_address
FROM customers c LEFT JOIN addresses a USING (customer_id)
WHERE a.customer_id IS NULL;

-- ── Pipeline monitoring ─────────────────────────────────────────────────────
SELECT run_id, trigger_type, status, started_at, duration_sec,
       total_extracted, total_valid, total_rejected, total_loaded, rejection_rate_pct
FROM v_etl_run_summary
ORDER BY started_at DESC
LIMIT 10;

-- Rejection reasons in the most recent run that rejected anything
SELECT entity, split_part(reason, '(', 1) AS reason, COUNT(*) AS records
FROM etl_rejected_records,
     LATERAL unnest(string_to_array(rejection_reason, '; ')) AS reason
WHERE etl_run_id = (SELECT etl_run_id FROM etl_rejected_records ORDER BY rejected_at DESC LIMIT 1)
GROUP BY 1, 2
ORDER BY records DESC;

-- Data-quality results of the latest run
SELECT check_name, severity, status, observed_value, details
FROM data_quality_results
WHERE etl_run_id = (SELECT run_id FROM etl_run_log ORDER BY started_at DESC LIMIT 1)
ORDER BY severity, check_name;
