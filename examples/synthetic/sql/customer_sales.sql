SELECT customer_id, customer_name, count(DISTINCT order_id) AS order_count,
       count(*) AS line_count, sum(net_amount) AS revenue
FROM silver_order_items
GROUP BY customer_id, customer_name;
