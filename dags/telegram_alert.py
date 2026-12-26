# -*- coding: utf-8 -*-
"""
=============================================================================
TELEGRAM ALERTING MODULE CHO APACHE AIRFLOW (DATAOPS OBSERVABILITY)
Cung cấp các hàm Callback thông báo tức thời khi Pipeline gặp sự cố (Failure)
hoặc khi toàn bộ chu trình Medallion hoàn tất thành công (Success).
=============================================================================
"""
import os
import re
import glob
import json
import urllib.request
import urllib.parse
from datetime import datetime, timezone

def _load_telegram_config():
    """Lấy Telegram Bot Token và Chat ID từ biến môi trường hoặc file .env."""
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")

    # Fallback đọc từ .env nếu biến môi trường chưa có
    if not token or not chat_id:
        env_paths = [
            "/opt/airflow/.env",
            os.path.join(os.path.dirname(__file__), "../.env"),
            os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".env")),
        ]
        for p in env_paths:
            if os.path.exists(p):
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line and not line.startswith("#") and "=" in line:
                                k, v = line.split("=", 1)
                                if k.strip() == "TELEGRAM_BOT_TOKEN" and not token:
                                    token = v.strip()
                                elif k.strip() == "TELEGRAM_CHAT_ID" and not chat_id:
                                    chat_id = v.strip()
                except Exception:
                    pass
            if token and chat_id:
                break

    return token, chat_id

def send_telegram_message(message: str, parse_mode: str = "Markdown") -> bool:
    """Gửi một tin nhắn bất kỳ tới Telegram bot."""
    token, chat_id = _load_telegram_config()
    if not token or not chat_id:
        print("[TELEGRAM ALERT] Warning: Missing token or chat_id, skipped sending alert.")
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": message,
        "parse_mode": parse_mode,
        "disable_web_page_preview": True,
    }

    try:
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status == 200
    except Exception as e:
        print(f"[TELEGRAM ALERT] Error sending message to Telegram: {e}")
        return False

def _extract_failure_details_from_log(ti, default_msg: str) -> tuple:
    """
    Tự động đọc và phân tích file log gần nhất của TaskInstance để trích xuất
    nguyên nhân lỗi chi tiết (bảng, luật vi phạm, số dòng sai đối với Data Quality
    hoặc Exception đối với lỗi hệ thống/Spark).
    """
    if not ti:
        return "Lỗi thực thi", f"`{default_msg}`"

    dag_id = getattr(ti, "dag_id", "")
    task_id = getattr(ti, "task_id", "")

    candidate_roots = [
        "/opt/airflow/logs",
        os.path.abspath(os.path.join(os.path.dirname(__file__), "../logs")),
    ]

    log_files = []
    for root in candidate_roots:
        if os.path.isdir(root):
            pattern = os.path.join(root, f"dag_id={dag_id}", "*", f"task_id={task_id}", "*.log")
            matches = glob.glob(pattern)
            if matches:
                log_files.extend(matches)

    if not log_files:
        return "Lỗi thực thi", f"`{default_msg}`"

    try:
        latest_log = max(log_files, key=os.path.getmtime)
        with open(latest_log, "r", encoding="utf-8", errors="ignore") as f:
            lines = f.readlines()
    except Exception:
        return "Lỗi thực thi", f"`{default_msg}`"

    recent_lines = lines[-150:]

    # 1. Kiểm tra lỗi Data Quality (Great Expectations)
    dq_violations = []
    current_table = None
    for raw_line in recent_lines:
        line = raw_line.strip()
        m_tbl = re.search(r"Table:\s+([\w\.]+)\s+.*?Status:\s+\[FAIL\]", line)
        if m_tbl:
            current_table = m_tbl.group(1)
        m_viol = re.search(r"\[\!\]\s+Violated:\s+(.+)", line)
        if m_viol:
            detail = m_viol.group(1).strip().replace("`", "'")
            tbl_str = f"• *Bảng vi phạm:* `{current_table}`\n" if current_table else ""
            dq_violations.append(f"{tbl_str}  ⚠️ *Luật:* `{detail}`")

    if dq_violations:
        dq_content = "\n".join(dq_violations[:5])
        return "Vi phạm Data Quality Gate", dq_content

    # 2. Kiểm tra lỗi Runtime / Spark / Database / Network
    meaningful_errors = []
    for raw_line in recent_lines:
        clean = re.sub(r"^\[\d{4}-\d{2}-\d{2}[^\]]+\]\s+\{[^\}]+\}\s+(INFO|ERROR|WARNING)\s+-\s+", "", raw_line).strip()
        if not clean:
            continue
        if any(bp in clean for bp in [
            "Command exited with return code",
            "Task failed with exception",
            "Marking task as FAILED",
            "Failed to execute job",
            "Task exited with return code",
            "Subprocess returned exit code",
            "airflow.exceptions.AirflowException"
        ]):
            continue
        if any(kw in clean for kw in ["Traceback", "Exception:", "Error:", "Caused by:", "FAILED", "OperationalError", "AnalysisException", "Py4JJavaError"]):
            meaningful_errors.append(clean)

    if meaningful_errors:
        tail_err = "\n".join("• `" + e[:200].replace("`", "'") + "`" for e in meaningful_errors[-3:])
        return "Lỗi tiến trình thực thi", tail_err

    return "Lỗi thực thi", f"`{default_msg}`"

def send_telegram_failure_alert(context) -> None:
    """Callback được Airflow tự động kích hoạt khi có Task bị FAILED."""
    ti = context.get("task_instance")

    # [CHỐNG SPAM / GỬI LẶP 2 LẦN]:
    # Chỉ gửi tin nhắn khi task đã hết toàn bộ số lần retry (lần thử cuối cùng)
    if ti and hasattr(ti, "max_tries") and ti.try_number < ti.max_tries:
        print(f"[TELEGRAM ALERT] Task {ti.task_id} con luot thu lai ({ti.try_number}/{ti.max_tries}). Bo qua de tranh gui lap.")
        return
    dag_id = ti.dag_id if ti else context.get("dag", {}).dag_id
    task_id = ti.task_id if ti else "Unknown_Task"
    execution_date = context.get("logical_date") or context.get("execution_date") or datetime.utcnow()
    try_number = ti.try_number if ti else 1
    max_tries = ti.max_tries if ti else 1
    exception = context.get("exception")

    error_msg = str(exception).strip() if exception else "Tác vụ trả về mã lỗi không thành công (Non-zero exit code)."
    if len(error_msg) > 300:
        error_msg = error_msg[:300] + "..."

    # Trích xuất chi tiết lỗi từ file log
    category, detail_content = _extract_failure_details_from_log(ti, error_msg)

    message = (
        "🚨 *[DATAOPS ALERT] TASK PIPELINE THẤT BẠI!*\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"• *DAG:* `{dag_id}`\n"
        f"• *Task:* `{task_id}`\n"
        f"• *Lần thử:* `{try_number}/{max_tries}`\n"
        f"• *Thời gian:* `{execution_date.strftime('%Y-%m-%d %H:%M:%S')} UTC`\n"
        f"• *Phân loại:* `{category}`\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "📋 *CHI TIẾT LỖI GHI NHẬN:*\n"
        f"{detail_content}"
    )
    send_telegram_message(message)

def _get_execution_duration(context) -> tuple:
    """
    Tính toán tổng thời gian thực thi của DAG Run.
    Trả về (duration_seconds: float, formatted_string: str).
    """
    dag_run = context.get("dag_run")
    start_date = None
    if dag_run and getattr(dag_run, "start_date", None):
        start_date = dag_run.start_date
    else:
        ti = context.get("task_instance")
        if ti and getattr(ti, "start_date", None):
            start_date = ti.start_date

    now = datetime.now(timezone.utc)
    if not start_date:
        return 0.0, "Không xác định"

    if start_date.tzinfo is None:
        start_date = start_date.replace(tzinfo=timezone.utc)

    duration_sec = max(1.0, (now - start_date).total_seconds())
    total_sec = int(duration_sec)
    hours = total_sec // 3600
    minutes = (total_sec % 3600) // 60
    seconds = total_sec % 60

    if hours > 0:
        duration_str = f"{hours} giờ {minutes} phút {seconds} giây"
    elif minutes > 0:
        duration_str = f"{minutes} phút {seconds} giây"
    else:
        duration_str = f"{seconds} giây"

    return duration_sec, duration_str

def _query_prometheus_metric(query: str, timeout: int = 5):
    """
    Truy vấn số liệu tức thời hoặc tổng hợp từ Prometheus HTTP API.
    Hỗ trợ kết nối cả trong mạng Docker (prometheus:9090) lẫn host (localhost:9090).
    """
    prom_hosts = [
        os.getenv("PROMETHEUS_URL", "http://prometheus:9090"),
        "http://prometheus:9090",
        "http://localhost:9090",
    ]
    seen = set()
    candidate_hosts = []
    for h in prom_hosts:
        if h and h not in seen:
            seen.add(h)
            candidate_hosts.append(h)

    for host in candidate_hosts:
        url = f"{host.rstrip('/')}/api/v1/query?query={urllib.parse.quote(query)}"
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status == 200:
                    payload = json.loads(resp.read().decode("utf-8"))
                    results = payload.get("data", {}).get("result", [])
                    if results and "value" in results[0]:
                        return float(results[0]["value"][1])
        except Exception:
            continue
    return None

def _check_docker_resource_red_alerts(duration_sec: float) -> list:
    """
    Kiểm tra chỉ số Container CPU và Docker Memory trong suốt chu trình chạy của DAG.
    Chỉ trả về danh sách cảnh báo khi chỉ số chạm mức đỏ (ngưỡng Grafana Dashboard >= 85%).
    Lấy giá trị cao nhất (Peak Max) mà hệ thống chạm tới.
    """
    window_sec = max(60, int(duration_sec))
    red_threshold = 85.0
    alerts = []

    # 1. Truy vấn Đỉnh CPU Usage (%) theo Panel 12 trên Grafana
    cpu_query = (
        f'max_over_time(((rate(container_cpu_usage_seconds_total{{id="/docker"}}[1m]) '
        f'/ on() group_left() machine_cpu_cores) * 100)[{window_sec}s:15s])'
    )
    peak_cpu = _query_prometheus_metric(cpu_query)
    # Fallback nếu id="/docker" không có kết quả trên một số cấu hình cgroup
    if peak_cpu is None:
        fallback_cpu = (
            f'max_over_time(((sum(rate(container_cpu_usage_seconds_total{{container_label_com_docker_compose_project=~".+"}}[1m])) '
            f'/ on() group_left() machine_cpu_cores) * 100)[{window_sec}s:15s])'
        )
        peak_cpu = _query_prometheus_metric(fallback_cpu)

    # 2. Truy vấn Đỉnh Memory Working Set (%) khớp 100% với Panel trên Grafana (loại bỏ page cache)
    mem_query = (
        f'max_over_time(((container_memory_working_set_bytes{{id="/docker"}} '
        f'/ on() group_left() machine_memory_bytes) * 100)[{window_sec}s:15s])'
    )
    peak_mem = _query_prometheus_metric(mem_query)
    # Fallback nếu id="/docker" không có kết quả
    if peak_mem is None:
        fallback_mem = (
            f'max_over_time(((sum(container_memory_working_set_bytes{{container_label_com_docker_compose_project=~".+"}}) '
            f'/ on() group_left() machine_memory_bytes) * 100)[{window_sec}s:15s])'
        )
        peak_mem = _query_prometheus_metric(fallback_mem)

    # Chỉ ghi nhận khi chạm mức ĐỎ (>= 85.0%) và lấy số cao nhất nó chạm
    if peak_cpu is not None and peak_cpu >= red_threshold:
        alerts.append(f"• 🔴 *Đỉnh CPU Docker:* `{peak_cpu:.1f}%` (Chạm ngưỡng đỏ ≥ 85%)")
    if peak_mem is not None and peak_mem >= red_threshold:
        alerts.append(f"• 🔴 *Đỉnh RAM Docker:* `{peak_mem:.1f}%` (Chạm ngưỡng đỏ ≥ 85%)")

    return alerts

def _get_dq_business_summary():
    """
    Truy vấn Prometheus lấy tỷ lệ đơn sạch nghiệp vụ và số đơn có cờ bất thường ở tầng Silver.
    Trả về dòng tóm tắt định dạng Markdown, hoặc None nếu chưa có metric.
    """
    rate = _query_prometheus_metric('dataops_dq_verified_rate{layer="silver"}')
    unverified = _query_prometheus_metric('dataops_dq_unverified_orders{layer="silver"}')
    if rate is None or unverified is None:
        return None
    return f"• *Tỷ lệ đơn sạch nghiệp vụ:* `{rate:.2f}%` ({int(unverified):,} đơn có cờ bất thường)"

def send_telegram_success_alert(context) -> None:
    """Callback kích hoạt khi toàn bộ Pipeline hoàn thành thành công 100%."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "olist_medallion_lakehouse_pipeline"
    now_utc = datetime.now(timezone.utc)
    completion_time_str = now_utc.strftime("%Y-%m-%d %H:%M:%S") + " UTC"

    # Tính tổng thời gian thực thi của pipeline
    duration_sec, duration_str = _get_execution_duration(context)

    # Lấy tóm tắt chất lượng dữ liệu nghiệp vụ từ Prometheus (nếu có)
    dq_summary_line = _get_dq_business_summary()

    # Kiểm tra xem tài nguyên CPU/RAM Docker có chạm ngưỡng đỏ (>= 85%) hay không
    red_resource_alerts = _check_docker_resource_red_alerts(duration_sec)

    msg_lines = [
        "✅ *[DATAOPS PIPELINE THÀNH CÔNG RỰC RỠ]*",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━",
        f"• *DAG:* `{dag_id}`",
        "• *Chu trình:* `Bronze ➔ Silver ➔ DQ Audit ➔ Gold ➔ Trino Sync`",
        f"• *Thời gian hoàn tất:* `{completion_time_str}`",
        f"• *Thời gian chạy:* `{duration_str}`",
    ]

    if dq_summary_line:
        msg_lines.append(dq_summary_line)

    # Bổ sung số liệu CPU / RAM Docker khi chạm mức đỏ
    if red_resource_alerts:
        msg_lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━")
        msg_lines.append("⚠️ *CẢNH BÁO TẢI HỆ THỐNG ĐỈNH ĐIỂM (NGƯỠNG ĐỎ ≥ 85%):*")
        msg_lines.extend(red_resource_alerts)

    message = "\n".join(msg_lines)
    send_telegram_message(message)
