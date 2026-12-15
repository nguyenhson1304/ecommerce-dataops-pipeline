-- =========================================================
-- OLIST DATA REPLAY SIMULATOR SETUP
-- Phân loại:
-- A. Static Reference (nạp 1 lần): geolocation, product_category_translation
-- B. Dynamic/Incremental (nạp theo dòng thời gian thực tế):
--    customers, sellers, products, orders, order_items, order_payments, order_reviews
-- =========================================================

-- 1. Đổi tên các bảng gốc sang _raw làm kho lưu trữ lịch sử
DO $$
BEGIN
    -- Nhóm bảng Transactional
    IF EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'orders') 
       AND NOT EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'orders_raw') THEN
        ALTER TABLE orders RENAME TO orders_raw;
        ALTER TABLE order_items RENAME TO order_items_raw;
        ALTER TABLE order_payments RENAME TO order_payments_raw;
        ALTER TABLE order_reviews RENAME TO order_reviews_raw;
    END IF;

    -- Nhóm Master Data động đi kèm đơn hàng
    IF EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'customers') 
       AND NOT EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'customers_raw') THEN
        ALTER TABLE customers RENAME TO customers_raw;
    END IF;

    IF EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'products') 
       AND NOT EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'products_raw') THEN
        ALTER TABLE products RENAME TO products_raw;
    END IF;

    IF EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'sellers') 
       AND NOT EXISTS (SELECT FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'sellers_raw') THEN
        ALTER TABLE sellers RENAME TO sellers_raw;
    END IF;
END $$;

-- 2. Tạo lại các bảng hoạt động rỗng (Active OLTP tables)
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS order_items;
DROP TABLE IF EXISTS order_payments;
DROP TABLE IF EXISTS order_reviews;
DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS products;
DROP TABLE IF EXISTS sellers;

CREATE TABLE customers (LIKE customers_raw INCLUDING ALL);
CREATE TABLE products (LIKE products_raw INCLUDING ALL);
CREATE TABLE sellers (LIKE sellers_raw INCLUDING ALL);
CREATE TABLE orders (LIKE orders_raw INCLUDING ALL);
CREATE TABLE order_items (LIKE order_items_raw INCLUDING ALL);
CREATE TABLE order_payments (LIKE order_payments_raw INCLUDING ALL);
CREATE TABLE order_reviews (LIKE order_reviews_raw INCLUDING ALL);
