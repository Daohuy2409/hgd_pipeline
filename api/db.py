import logging
import threading
import time
from contextlib import contextmanager
from typing import Optional

from psycopg2 import errors
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

from .config import settings

logger = logging.getLogger("c360_api.db")


class DatabasePoolTimeout(RuntimeError):
    """Không lấy được connection trong thời gian giới hạn."""


class DatabaseStatementTimeout(RuntimeError):
    """PostgreSQL hủy câu lệnh do vượt statement_timeout."""


_pool: Optional[ThreadedConnectionPool] = None
_pool_slots: Optional[threading.BoundedSemaphore] = None
_pool_init_lock = threading.Lock()


def init_db_pool():
    global _pool, _pool_slots
    if _pool is not None:
        return
    with _pool_init_lock:
        if _pool is not None:
            return
        logger.info(
            "Khởi tạo DB pool %s:%s/%s (min=%s, max=%s)",
            settings.DB_HOST,
            settings.DB_PORT,
            settings.DB_NAME,
            settings.DB_POOL_MIN,
            settings.DB_POOL_MAX,
        )
        options = (
            f"-c statement_timeout={settings.DB_STATEMENT_TIMEOUT_MS} "
            f"-c lock_timeout={settings.DB_LOCK_TIMEOUT_MS}"
        )
        _pool = ThreadedConnectionPool(
            minconn=settings.DB_POOL_MIN,
            maxconn=settings.DB_POOL_MAX,
            host=settings.DB_HOST,
            port=settings.DB_PORT,
            user=settings.DB_USER,
            password=settings.DB_PASS,
            dbname=settings.DB_NAME,
            connect_timeout=settings.DB_CONNECT_TIMEOUT_SECONDS,
            application_name="c360_rest_api",
            options=options,
        )
        _pool_slots = threading.BoundedSemaphore(settings.DB_POOL_MAX)
        logger.info("DB pool đã sẵn sàng.")


def close_db_pool():
    global _pool, _pool_slots
    with _pool_init_lock:
        if _pool is not None:
            logger.info("Đóng toàn bộ DB pool...")
            _pool.closeall()
            _pool = None
            _pool_slots = None


@contextmanager
def get_db_cursor(commit: bool = False):
    """Cấp cursor có giới hạn chờ và luôn trả connection về pool an toàn."""
    global _pool, _pool_slots
    if _pool is None:
        init_db_pool()

    wait_started = time.monotonic()
    acquired = _pool_slots.acquire(timeout=settings.DB_POOL_ACQUIRE_TIMEOUT_SECONDS)
    wait_ms = (time.monotonic() - wait_started) * 1000
    if not acquired:
        raise DatabasePoolTimeout(
            f"DB pool bận quá {settings.DB_POOL_ACQUIRE_TIMEOUT_SECONDS:.1f}s"
        )
    if wait_ms >= settings.DB_POOL_WAIT_WARN_MS:
        logger.warning("Chờ DB connection %.2fms", wait_ms)

    conn = None
    cur = None
    try:
        conn = _pool.getconn()
        cur = conn.cursor(cursor_factory=RealDictCursor)
        yield cur
        if commit:
            conn.commit()
    except errors.QueryCanceled as exc:
        if conn is not None:
            conn.rollback()
        raise DatabaseStatementTimeout(
            f"Câu lệnh DB vượt {settings.DB_STATEMENT_TIMEOUT_MS}ms"
        ) from exc
    except Exception:
        if conn is not None:
            conn.rollback()
        raise
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            _pool.putconn(conn)
        _pool_slots.release()
