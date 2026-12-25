import ipaddress
import json
import logging
import queue
import re
import threading
from typing import Any, Dict, List, Optional

from psycopg2.extras import execute_values

from .config import settings
from .db import get_db_cursor

logger = logging.getLogger("c360_api.audit")

_audit_queue: queue.Queue = queue.Queue(maxsize=10000)
_stop_event: threading.Event = threading.Event()
_flusher_thread: Optional[threading.Thread] = None

_DYNAMIC_SINGLE_ENDPOINT = re.compile(r"^(/api/v1/ca-nhan/)(?!tra-cuu-lo$|tim-kiem$|thay-doi$)[^/?]+$")
_SAFE_PARAM_KEYS = {
    "page",
    "page_size",
    "limit",
    "tong_so_yeu_cau",
    "so_khong_dat",
    "so_tim_thay",
    "so_xung_dot",
    "so_khong_thay",
}


def sanitize_audit_endpoint(endpoint: str) -> str:
    """Chuẩn hóa route động để mã cá nhân không nằm trong audit endpoint."""
    return _DYNAMIC_SINGLE_ENDPOINT.sub(r"\1{ma}", endpoint)


def sanitize_audit_params(params: Dict[str, Any]) -> Dict[str, Any]:
    """Chỉ giữ metric vận hành; giá trị định danh/PII chỉ ghi nhận có hay không."""
    sanitized: Dict[str, Any] = {"_redacted": True}
    for key, value in params.items():
        if key in _SAFE_PARAM_KEYS and (
            value is None or isinstance(value, (bool, int, float))
        ):
            sanitized[key] = value
            continue

        if key == "ngay_sinh":
            clean = str(value).strip() if value is not None else ""
            sanitized[key] = {
                "provided": bool(clean),
                "precision": len(clean) if len(clean) in (4, 6, 8) else None,
            }
            continue

        if isinstance(value, (list, tuple, set)):
            sanitized[key] = {"provided": bool(value), "count": len(value)}
        else:
            sanitized[key] = {
                "provided": value is not None and bool(str(value).strip())
            }
    return sanitized


def anonymize_client_ip(client_ip: str) -> str:
    """Giữ subnet phục vụ vận hành nhưng không lưu đầy đủ địa chỉ client."""
    try:
        address = ipaddress.ip_address(client_ip)
        prefix = 24 if address.version == 4 else 64
        return str(ipaddress.ip_network(f"{address}/{prefix}", strict=False).network_address)
    except ValueError:
        return "unknown"


def init_audit_logger():
    """Khởi động background daemon thread gom và ghi batch audit log."""
    global _flusher_thread
    if _flusher_thread is None or not _flusher_thread.is_alive():
        _stop_event.clear()
        _flusher_thread = threading.Thread(
            target=_audit_flusher_loop,
            name="c360-audit-flusher",
            daemon=True,
        )
        _flusher_thread.start()
        logger.info("Background audit worker đã khởi động.")


def stop_audit_logger():
    """Dừng flusher thread và xả bản ghi còn lại xuống DB."""
    global _flusher_thread
    _stop_event.set()
    if _flusher_thread is not None and _flusher_thread.is_alive():
        _flusher_thread.join(timeout=5.0)
    remaining = _drain_queue(max_items=10000)
    if remaining:
        _flush_batch_to_db(remaining)
    logger.info("Background audit worker đã dừng.")


def log_request_audit(
    key_hash: Optional[str],
    client_name: str,
    endpoint: str,
    http_method: str,
    status_code: int,
    so_ban_ghi: int,
    thoi_gian_ms: float,
    client_ip: str,
    params: Dict[str, Any],
):
    """Đẩy audit đã khử PII vào queue, không chặn request nghiệp vụ."""
    entry = (
        key_hash,
        client_name,
        sanitize_audit_endpoint(endpoint),
        http_method,
        status_code,
        so_ban_ghi,
        round(thoi_gian_ms, 2),
        anonymize_client_ip(client_ip),
        json.dumps(sanitize_audit_params(params), ensure_ascii=False),
    )
    try:
        _audit_queue.put_nowait(entry)
    except queue.Full:
        logger.warning("Audit queue đầy; bỏ qua log để bảo vệ hiệu năng API.")


def _drain_queue(max_items: int) -> List[tuple]:
    batch = []
    while len(batch) < max_items:
        try:
            batch.append(_audit_queue.get_nowait())
        except queue.Empty:
            break
    return batch


def _audit_flusher_loop():
    while not _stop_event.wait(timeout=settings.AUDIT_FLUSH_INTERVAL):
        try:
            batch = _drain_queue(settings.AUDIT_BATCH_SIZE)
            if batch:
                _flush_batch_to_db(batch)
        except Exception as exc:
            logger.error("Lỗi trong audit flusher loop: %s", exc)


def _flush_batch_to_db(batch: List[tuple]):
    try:
        with get_db_cursor(commit=True) as cur:
            query = """
                INSERT INTO c360.api_audit_log (
                    key_hash, client_name, endpoint, http_method,
                    status_code, so_ban_ghi_tra_ve, thoi_gian_xu_ly_ms, client_ip, params
                ) VALUES %s;
            """
            execute_values(cur, query, batch)
    except Exception as exc:
        logger.error("Không thể ghi batch audit log vào DB: %s", exc)
