# -*- coding: utf-8 -*-
"""
Data Quality Requirements Matrix for Olist E-Commerce Lakehouse
(Dua tren 6 chieu chat luong chuan DAMA-DMBOK & Rang buoc nghiep vu Olist)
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
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "review_id"}},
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
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "customer_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "customer_id"}},
    ],
    "dim_products": [
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "product_id"}},
        {"type": "expect_column_values_to_be_unique", "kwargs": {"column": "product_id"}},
    ],
    "dim_sellers": [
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
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_item_id"}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "price", "min_value": 0.01}},
        {"type": "expect_column_values_to_be_between", "kwargs": {"column": "total_item_value", "min_value": 0.01}},
    ],
}