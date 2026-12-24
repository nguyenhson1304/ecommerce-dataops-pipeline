# -*- coding: utf-8 -*-
"""
Data Quality Configuration for Olist E-Commerce Lakehouse (Silver Gate).

Gồm 3 nhóm quy tắc chạy sau tầng Silver:
1. SILVER_EXPECTATIONS: 30 quy tắc Great Expectations trên 9 bảng Silver (schema/domain/uniqueness).
2. HARD_GATE_INVARIANTS: 2 bất biến thời gian tuyệt đối (baseline = 0 trên 99.441 đơn Olist).
   Vi phạm >= 1 dòng ở nhóm (1) hoặc (2) sẽ FAIL Hard Gate và dừng pipeline.
3. BUSINESS_ANOMALY_CATALOG: 6 mã lỗi nghiệp vụ có thật trên dữ liệu Olist.
   KHÔNG đặt ngưỡng dừng cứng — chỉ gắn cờ tại Silver và đo lường/giám sát.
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
                    "processing", "created", "approved", "unavailable",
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
        # Composite PK in Olist (1,603 duplicate review_ids across different order_ids)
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

HARD_GATE_INVARIANTS = [
    {
        "rule_id": "approved_not_before_purchase",
        "flag_col": "_violates_approved_before_purchase",
        "description": (
            "Thời điểm duyệt thanh toán không được trước thời điểm đặt hàng "
            "(order_approved_at >= order_purchase_timestamp)"
        ),
        "baseline_count": 0,
    },
    {
        "rule_id": "delivered_not_before_purchase",
        "flag_col": "_violates_delivered_before_purchase",
        "description": (
            "Thời điểm giao khách hàng không được trước thời điểm đặt hàng "
            "(order_delivered_customer_date >= order_purchase_timestamp)"
        ),
        "baseline_count": 0,
    },
]

HARD_GATE_RULES = ["table_not_empty"] + [item["rule_id"] for item in HARD_GATE_INVARIANTS]

BUSINESS_ANOMALY_CATALOG = {
    "DELIVERED_NO_DATE": {
        "description": "Đơn delivered nhưng thiếu ngày giao khách hàng",
        "baseline_count": 8,
    },
    "CARRIER_BEFORE_APPROVED": {
        "description": "Bàn giao đơn vị vận chuyển trước khi duyệt thanh toán",
        "baseline_count": 1359,
    },
    "CARRIER_BEFORE_PURCHASE": {
        "description": "Bàn giao đơn vị vận chuyển trước khi đặt hàng",
        "baseline_count": 166,
    },
    "CUSTOMER_BEFORE_CARRIER": {
        "description": "Ngày giao khách trước ngày bàn giao vận chuyển",
        "baseline_count": 23,
    },
    "CANCELED_HAS_DELIVERED": {
        "description": "Đơn canceled nhưng vẫn có ngày giao khách hàng",
        "baseline_count": 6,
    },
    "PAYMENT_MISMATCH": {
        "description": (
            "Đơn có cả order_items và order_payments nhưng "
            "|SUM(payment) - SUM(price+freight)| > 0.01 BRL "
            "(tính bằng Decimal(18,2), dung sai 1 centavo do làm tròn trả góp/split payment)"
        ),
        "baseline_count": 303,
    },
}

# Đồng bộ danh sách mã lỗi nghiệp vụ với spark_scripts/metrics_pusher.py
BUSINESS_ANOMALY_CODES = list(BUSINESS_ANOMALY_CATALOG.keys())