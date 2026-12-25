import os
from typing import List

from pydantic import BaseModel, validator


def _required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Biến môi trường bắt buộc '{name}' chưa được cấu hình.")
    return value


def _csv_env(name: str, default: str = "") -> List[str]:
    return [item.strip() for item in os.getenv(name, default).split(",") if item.strip()]


class Settings(BaseModel):
    # Database settings. Mật khẩu không có giá trị mặc định để tránh lọt secret vào source.
    DB_HOST: str = os.getenv("DB_HOST", "localhost")
    DB_PORT: int = int(os.getenv("DB_PORT", "5432"))
    DB_USER: str = os.getenv("DB_USER", "vss_admin")
    DB_PASS: str = _required_env("DB_PASS")
    DB_NAME: str = os.getenv("DB_NAME", "datahub")
    DB_CONNECT_TIMEOUT_SECONDS: int = int(os.getenv("DB_CONNECT_TIMEOUT_SECONDS", "5"))
    DB_STATEMENT_TIMEOUT_MS: int = int(os.getenv("DB_STATEMENT_TIMEOUT_MS", "10000"))
    DB_LOCK_TIMEOUT_MS: int = int(os.getenv("DB_LOCK_TIMEOUT_MS", "2000"))

    # DB pool (mỗi Uvicorn worker có một pool riêng).
    DB_POOL_MIN: int = int(os.getenv("DB_POOL_MIN", "3"))
    DB_POOL_MAX: int = int(os.getenv("DB_POOL_MAX", "12"))
    DB_POOL_ACQUIRE_TIMEOUT_SECONDS: float = float(
        os.getenv("DB_POOL_ACQUIRE_TIMEOUT_SECONDS", "3")
    )
    DB_POOL_WAIT_WARN_MS: float = float(os.getenv("DB_POOL_WAIT_WARN_MS", "250"))

    # Application settings
    APP_NAME: str = "C360 Citizen Information REST API"
    APP_VERSION: str = "1.1.0"
    API_PREFIX: str = "/api/v1"
    API_WORKERS: int = int(os.getenv("API_WORKERS", "2"))
    API_MAX_CONCURRENCY: int = int(os.getenv("API_MAX_CONCURRENCY", "40"))
    CORS_ORIGINS: List[str] = _csv_env("CORS_ORIGINS")

    # Tìm kiếm: bảo vệ DB khỏi OFFSET sâu; client dùng cursor_ma_cd cho trang sâu.
    SEARCH_MAX_OFFSET: int = int(os.getenv("SEARCH_MAX_OFFSET", "1000"))

    # Near real-time safety delay (seconds)
    SAFE_MARGIN_SECONDS: int = int(os.getenv("SAFE_MARGIN_SECONDS", "120"))

    # Audit log settings
    AUDIT_BATCH_SIZE: int = int(os.getenv("AUDIT_BATCH_SIZE", "50"))
    AUDIT_FLUSH_INTERVAL: float = float(os.getenv("AUDIT_FLUSH_INTERVAL", "2.0"))

    @validator("DB_POOL_MAX")
    def validate_pool_range(cls, value: int, values):
        minimum = values.get("DB_POOL_MIN", 1)
        if value < minimum:
            raise ValueError("DB_POOL_MAX phải lớn hơn hoặc bằng DB_POOL_MIN")
        return value

    @validator(
        "DB_CONNECT_TIMEOUT_SECONDS",
        "DB_STATEMENT_TIMEOUT_MS",
        "DB_LOCK_TIMEOUT_MS",
        "DB_POOL_MIN",
        "API_WORKERS",
        "API_MAX_CONCURRENCY",
        "SEARCH_MAX_OFFSET",
    )
    def validate_positive_int(cls, value: int):
        if value <= 0:
            raise ValueError("Giá trị cấu hình phải lớn hơn 0")
        return value


settings = Settings()
