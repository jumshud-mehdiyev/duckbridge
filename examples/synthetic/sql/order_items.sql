SELECT items.order_id, items.line_no, customers.id AS customer_id,
       customers.name AS customer_name, items.product_id, orders.ordered_at,
       items.quantity, items.quantity * products.price AS line_total
FROM raw_order_items AS items
JOIN raw_orders AS orders ON orders.id = items.order_id
JOIN raw_customers AS customers ON customers.id = orders.customer_id
JOIN raw_products AS products ON products.id = items.product_id;
