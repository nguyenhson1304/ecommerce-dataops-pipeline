\echo '=============================================='
\echo ' OLIST HISTORICAL DATA BOOTSTRAP'
\echo '=============================================='

-- ---------------------------------------------------------
-- Safety check
-- Bootstrap is only allowed when source tables are empty.
-- ---------------------------------------------------------

SELECT EXISTS (
    SELECT 1 FROM customers LIMIT 1
) OR EXISTS (
    SELECT 1 FROM geolocation LIMIT 1
) OR EXISTS (
    SELECT 1 FROM orders LIMIT 1
) OR EXISTS (
    SELECT 1 FROM order_items LIMIT 1
) OR EXISTS (
    SELECT 1 FROM order_payments LIMIT 1
) OR EXISTS (
    SELECT 1 FROM order_reviews LIMIT 1
) OR EXISTS (
    SELECT 1 FROM products LIMIT 1
) OR EXISTS (
    SELECT 1 FROM sellers LIMIT 1
) OR EXISTS (
    SELECT 1 FROM product_category_translation LIMIT 1
) AS has_existing_data
\gset

\if :has_existing_data
    \echo 'ERROR: Source database already contains data.'
    \echo 'Bootstrap aborted to prevent duplicate historical loading.'
    \quit 1
\endif


\echo 'Loading customers...'

COPY customers
FROM '/data/olist_customers_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading geolocation...'

COPY geolocation
FROM '/data/olist_geolocation_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading orders...'

COPY orders
FROM '/data/olist_orders_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading order_items...'

COPY order_items
FROM '/data/olist_order_items_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading order_payments...'

COPY order_payments
FROM '/data/olist_order_payments_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading order_reviews...'

COPY order_reviews
FROM '/data/olist_order_reviews_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading products...'

COPY products
FROM '/data/olist_products_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading sellers...'

COPY sellers
FROM '/data/olist_sellers_dataset.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo 'Loading product_category_translation...'

COPY product_category_translation
FROM '/data/product_category_name_translation.csv'
WITH (
    FORMAT csv,
    HEADER true,
    ENCODING 'UTF8'
);


\echo ''
\echo '=============================================='
\echo ' OLIST BOOTSTRAP COMPLETED'
\echo '=============================================='


SELECT 'customers' AS table_name, COUNT(*) AS row_count
FROM customers

UNION ALL

SELECT 'geolocation', COUNT(*)
FROM geolocation

UNION ALL

SELECT 'orders', COUNT(*)
FROM orders

UNION ALL

SELECT 'order_items', COUNT(*)
FROM order_items

UNION ALL

SELECT 'order_payments', COUNT(*)
FROM order_payments

UNION ALL

SELECT 'order_reviews', COUNT(*)
FROM order_reviews

UNION ALL

SELECT 'products', COUNT(*)
FROM products

UNION ALL

SELECT 'sellers', COUNT(*)
FROM sellers

UNION ALL

SELECT 'product_category_translation', COUNT(*)
FROM product_category_translation;