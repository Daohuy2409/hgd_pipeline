import os

import uvicorn

from .config import settings


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    host = os.getenv("HOST", "0.0.0.0")
    print(
        f"[*] Khởi động C360 API trên {host}:{port} "
        f"với {settings.API_WORKERS} worker..."
    )
    uvicorn.run(
        "streaming_pipeline.api.main:app",
        host=host,
        port=port,
        workers=settings.API_WORKERS,
        reload=False,
        limit_concurrency=settings.API_MAX_CONCURRENCY,
        timeout_keep_alive=5,
        # Access log mặc định ghi raw URL (có thể chứa mã định danh).
        # Middleware trong main.py đã ghi route template và timing an toàn.
        access_log=False,
    )
