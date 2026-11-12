# -*- coding: utf-8 -*-
"""
Data Quality Requirements Matrix for Olist E-Commerce Lakehouse
(Dựa trên 6 chiều chất lượng chuẩn DAMA-DMBOK & Ràng buộc nghiệp vụ Olist)
"""

SILVER_EXPECTATIONS = {
    "orders": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "customer_id"}},
        {
            "type": "expect_column_values_to_be_in_set",
            "kwargs": {
                "column": "order_status",
                "value_set": [
                    "delivered", "shipped", "canceled", "invoiced",
                    "processing", "created", "approved", "unavailable"
                ],
            },
        },
    ],
    "order_items": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_item_id"}},
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "product_id"}},
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "seller_id"}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "price", "min_value": 0.01}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "freight_value", "min_value": 0.0}},
    ],
    "order_payments": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "payment_value", "min_value": 0.0}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "payment_installments", "min_value": 0}},
    ],
    "order_reviews": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "review_id"}},
        # =========================================================================================
        # [NOTE ĐÃ SỬA - 2026-11-12]:
        # - SỬ DỤNG COMPOSITE KEY THEO CHUẨN GREAT EXPECTATIONS:
        #   Trong dữ liệu gốc Olist, 1 khách hàng có thể dùng chung 1 'review_id' cho nhiều 'order_id'
        #   (thực tế có 1.603 dòng trùng review_id nhưng khác order_id).
        # - Khóa chính thực tế ở tầng Silver (02_transform_silver.py) là cặp: (review_id, order_id).
        # - Dùng luật 'expect_compound_columns_to_be_unique' trên cặp ['review_id', 'order_id'] để bảo đảm
        #   tính toàn vẹn tuyệt đối của Composite Primary Key mà không làm mất dữ liệu đánh giá.
        # =========================================================================================
        {"type": "expect_compound_columns_to_be_unique", "kwargs": {"column_list": ["review_id", "order_id"]}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "review_score", "min_value": 1, "max_value": 5}},
    ],
    "customers": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "customer_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "customer_id"}},
        {"type": "expect_column_value_lengths_to_equal", "kwargs": {"column": "customer_zip_code_prefix", "value": 5}},
    ],
    "sellers": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "seller_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "seller_id"}},
        {"type": "expect_column_value_lengths_to_equal", "kwargs": {"column": "seller_zip_code_prefix", "value": 5}},
    ],
    "products": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "product_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "product_id"}},
    ],
    "geolocation": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "geolocation_zip_code_prefix"}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "geolocation_lat", "min_value": -90.0, "max_value": 90.0}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "geolocation_lng", "min_value": -180.0, "max_value": 180.0}},
    ],
    "product_category_translation": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "product_category_name"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "product_category_name"}},
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "product_category_name_english"}},
    ],
}

GOLD_EXPECTATIONS = {
    "dim_customers": [
        # =========================================================================================
        # [NOTE ĐÃ SỬA - 2026-11-12]:
        # - NGUYÊN NHÂN: Schema thực tế trong 03_transform_gold.py dùng 'customer_id' làm khóa chính,
        #   không sinh cột surrogate key 'customer_key' (trước đó gây lỗi UNRESOLVED_COLUMN).
        # - Cũ: "customer_key" -> Mới: "customer_id"
        # =========================================================================================
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "customer_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "customer_id"}},
    ],
    "dim_products": [
        # =========================================================================================
        # [NOTE ĐÃ SỬA - 2026-11-12]:
        # - NGUYÊN NHÂN: Schema thực tế trong 03_transform_gold.py dùng 'product_id' làm khóa chính,
        #   không sinh cột surrogate key 'product_key'.
        # - Cũ: "product_key" -> Mới: "product_id"
        # =========================================================================================
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "product_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "product_id"}},
    ],
    "dim_sellers": [
        # =========================================================================================
        # [NOTE ĐÃ SỬA - 2026-11-12]:
        # - NGUYÊN NHÂN: Schema thực tế trong 03_transform_gold.py dùng 'seller_id' làm khóa chính,
        #   không sinh cột surrogate key 'seller_key'.
        # - Cũ: "seller_key" -> Mới: "seller_id"
        # =========================================================================================
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "seller_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "seller_id"}},
    ],
    "dim_date": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "date_key"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "date_key"}},
    ],
    "fact_orders": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "total_payment_value", "min_value": 0.0}},
    ],
    "fact_order_items": [
        # =========================================================================================
        # [NOTE ĐÃ SỬA - 2026-11-12]:
        # - NGUYÊN NHÂN: Schema thực tế trong 03_transform_gold.py dùng khóa tự nhiên 'order_id'
        #   và 'order_item_id', không sinh cột surrogate key 'order_item_sk'.
        # - Cũ: "order_item_sk" -> Mới: kiểm tra NOT NULL cho "order_id" và "order_item_id"
        # =========================================================================================
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_item_id"}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "price", "min_value": 0.01}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "total_item_value", "min_value": 0.01}},
    ],
}
