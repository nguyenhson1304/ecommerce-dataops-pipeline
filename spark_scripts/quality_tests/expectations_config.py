# -*- coding: utf-8 -*-
"""
Data Quality Configuration for Olist E-Commerce Lakehouse (Silver Gate).

Cổng DQ chỉ chạy duy nhất 1 lần sau tầng Silver trên bảng `silver.orders`:
1. HARD_GATE_INVARIANTS: 2 bất biến thời gian tuyệt đối (baseline = 0 trên 99.441 đơn Olist).
   Vi phạm >= 1 dòng sẽ FAIL Hard Gate và dừng pipeline.
2. BUSINESS_ANOMALY_CATALOG: 6 mã lỗi nghiệp vụ có thật trên dữ liệu Olist.
   KHÔNG đặt ngưỡng dừng cứng — chỉ gắn cờ tại Silver và đo lường/giám sát.
"""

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
