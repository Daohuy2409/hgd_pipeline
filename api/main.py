import math
import logging
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse

from .audit import init_audit_logger, log_request_audit, stop_audit_logger
from .auth import ClientAuth, get_current_client
from .config import settings
from .db import (
    DatabasePoolTimeout,
    DatabaseStatementTimeout,
    close_db_pool,
    get_db_cursor,
    init_db_pool,
)
from .models import (
    BatchLookupRequest,
    BatchLookupResponse,
    CandidateModel,
    ChangeStreamItem,
    ChangeStreamResponse,
    ConflictResponse,
    CongDanModel,
    NextCursor,
    SearchResponse,
    SingleLookupResult,
)
from .utils import remove_vietnamese_diacritics

CODE_MAX_LEN = 30
CODE_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
DOB_PATTERN = re.compile(r"^(\d{4}|\d{6}|\d{8})$")
PROVINCE_PATTERN = re.compile(r"^\d{3}$")
CONG_DAN_FIELDS = set(CongDanModel.__fields__.keys())
# Dùng logger đã được Uvicorn cấu hình để structured route log luôn được phát.
logger = logging.getLogger("uvicorn.error")

app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="Hệ thống REST API tra cứu thông tin cá nhân C360 độ trễ thấp (< 5ms) từ Gold Layer.",
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Accept", "Content-Type", "X-API-Key"],
)
app.add_middleware(GZipMiddleware, minimum_size=1024)


@app.middleware("http")
async def add_end_to_end_timing(request: Request, call_next):
    """Đo toàn bộ thời gian request, không ghi query string/PII vào log."""
    started = time.perf_counter()
    response = await call_next(request)
    elapsed_ms = (time.perf_counter() - started) * 1000
    response.headers["Server-Timing"] = f"app;dur={elapsed_ms:.2f}"
    route = request.scope.get("route")
    route_path = getattr(route, "path", request.url.path)
    logger.info(
        "method=%s route=%s status=%s duration_ms=%.2f",
        request.method,
        route_path,
        response.status_code,
        elapsed_ms,
    )
    return response


@app.exception_handler(DatabasePoolTimeout)
async def database_pool_timeout_handler(_request: Request, _exc: DatabasePoolTimeout):
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": "Hệ thống đang bận, vui lòng thử lại sau."},
        headers={"Retry-After": "1"},
    )


@app.exception_handler(DatabaseStatementTimeout)
async def database_statement_timeout_handler(_request: Request, _exc: DatabaseStatementTimeout):
    return JSONResponse(
        status_code=status.HTTP_504_GATEWAY_TIMEOUT,
        content={"detail": "Truy vấn vượt thời gian xử lý cho phép."},
    )


@app.on_event("startup")
def startup_event():
    init_db_pool()
    init_audit_logger()


@app.on_event("shutdown")
def shutdown_event():
    stop_audit_logger()
    close_db_pool()


# =============================================================================
# Helpers dùng chung cho toàn bộ API
# =============================================================================
def _get_client_ip(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def _enforce_scope(
    client: ClientAuth,
    required_scope: str,
    endpoint: str,
    http_method: str,
    client_ip: str,
    params: Dict[str, Any],
    t0: float,
) -> None:
    if not client.has_scope(required_scope):
        log_request_audit(
            key_hash=client.key_hash,
            client_name=client.client_name,
            endpoint=endpoint,
            http_method=http_method,
            status_code=status.HTTP_403_FORBIDDEN,
            so_ban_ghi=0,
            thoi_gian_ms=(time.time() - t0) * 1000,
            client_ip=client_ip,
            params=params,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"API Key không có quyền '{required_scope}'.",
        )


def _build_candidate(row: Dict[str, Any]) -> CandidateModel:
    return CandidateModel(
        ma_cd=row["ma_cd"],
        so_dinh_danh=row["so_dinh_danh"],
        ho_ten=row["ho_ten"],
        ngay_sinh=row["ngay_sinh"],
        dia_chi_day_du=row["dia_chi_day_du"],
    )


def _row_to_cong_dan(row: Dict[str, Any]) -> CongDanModel:
    return CongDanModel(**{k: row[k] for k in CONG_DAN_FIELDS if k in row})


def _validate_single_code_format(raw_code: str) -> Tuple[Optional[str], Optional[str]]:
    code = raw_code.strip()
    if not code:
        return None, "Mã tra cứu rỗng hoặc chỉ chứa khoảng trắng"
    if len(code) > CODE_MAX_LEN:
        return None, f"Mã tra cứu vượt quá {CODE_MAX_LEN} ký tự cho phép"
    if not CODE_PATTERN.fullmatch(code):
        return None, "Mã tra cứu chứa khoảng trắng hoặc ký tự không hợp lệ"
    return code, None


def _parse_iso_naive_utc(raw_ts: str, field_name: str) -> datetime:
    try:
        dt = datetime.fromisoformat(raw_ts)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Định dạng '{field_name}' không hợp lệ. Vui lòng dùng chuẩn ISO 8601 (vd: 2026-11-12T10:00:00).",
        )
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _build_dob_condition(clean_dob: str) -> Tuple[str, List[str]]:
    if not DOB_PATTERN.fullmatch(clean_dob):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Định dạng 'ngay_sinh' phải gồm 4 chữ số (YYYY), 6 chữ số (YYYYMM) hoặc 8 chữ số (YYYYMMDD).",
        )
    year = int(clean_dob[:4])
    if year < 1850 or year > 2100:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Năm sinh trong tham số 'ngay_sinh' không hợp lệ (1850..2100).",
        )
    if len(clean_dob) == 4:
        next_prefix = f"{year + 1:04d}"
        return "(ngay_sinh >= %s AND ngay_sinh < %s)", [clean_dob, next_prefix]
    if len(clean_dob) == 6:
        try:
            month_start = datetime.strptime(clean_dob, "%Y%m")
        except ValueError:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Tháng sinh trong tham số 'ngay_sinh' không hợp lệ.",
            )
        if month_start.month == 12:
            next_prefix = f"{month_start.year + 1:04d}01"
        else:
            next_prefix = f"{month_start.year:04d}{month_start.month + 1:02d}"
        return "(ngay_sinh >= %s AND ngay_sinh < %s)", [clean_dob, next_prefix]
    try:
        datetime.strptime(clean_dob, "%Y%m%d")
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Ngày sinh trong tham số 'ngay_sinh' không hợp lệ.",
        )
    return "ngay_sinh = %s", [clean_dob]


def _validate_province_code(raw_province: str) -> str:
    clean_province = raw_province.strip()
    if not PROVINCE_PATTERN.fullmatch(clean_province):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Tham số 'ma_tinh' phải gồm đúng 3 chữ số.",
        )
    return clean_province


def _batch_lookup_tier(
    cur,
    column: str,
    tier: str,
    keys: List[str],
    lookup_map: Dict[str, SingleLookupResult],
    remaining_keys: set,
) -> None:
    cur.execute(
        f"SELECT * FROM c360.thong_tin_ca_nhan WHERE {column} = ANY(%s);",
        (keys,),
    )
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for row in cur.fetchall():
        grouped.setdefault(row[column], []).append(row)

    for key_val, rows in grouped.items():
        if len(rows) == 1:
            lookup_map[key_val] = SingleLookupResult(
                ma_tra_cuu=key_val,
                status="FOUND",
                matched_tier=tier,
                data=_row_to_cong_dan(rows[0]),
            )
        else:
            lookup_map[key_val] = SingleLookupResult(
                ma_tra_cuu=key_val,
                status="CONFLICT",
                matched_tier=tier,
                candidates=[_build_candidate(r) for r in rows],
            )
        remaining_keys.discard(key_val)


def _single_lookup_multi_tier(
    cur,
    column: str,
    tier: str,
    tier_desc: str,
    code: str,
) -> Tuple[Optional[CongDanModel], Optional[JSONResponse]]:
    cur.execute(f"SELECT * FROM c360.thong_tin_ca_nhan WHERE {column} = %s;", (code,))
    rows = cur.fetchall()
    if len(rows) == 1:
        return _row_to_cong_dan(rows[0]), None
    if len(rows) > 1:
        candidates = [_build_candidate(r) for r in rows]
        resp = JSONResponse(
            status_code=status.HTTP_409_CONFLICT,
            content={
                "status_code": 409,
                "detail": f"Xung đột định danh: Phát hiện {len(candidates)} công dân cùng có {tier_desc} '{code}'",
                "tier_xung_dot": tier,
                "ma_tim_kiem": code,
                "candidates": [c.dict() for c in candidates],
            },
        )
        return None, resp
    return None, None


# =============================================================================
# HEALTH CHECK
# =============================================================================
@app.get("/health", tags=["Hệ thống"])
def health_check():
    """Kiểm tra tình trạng sống của API và kết nối Database."""
    try:
        with get_db_cursor() as cur:
            cur.execute("SELECT 1;")
            cur.fetchone()
        return {"status": "UP", "database": "CONNECTED", "timestamp": datetime.now().isoformat()}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Database connection error: {str(e)}")


# =============================================================================
# API 2: TRA CỨU THEO LÔ (POST /api/v1/ca-nhan/tra-cuu-lo) - Tối đa 1,000 mã
# Đặt trước /ca-nhan/{ma} để tránh xung đột routing
# =============================================================================
@app.post(
    f"{settings.API_PREFIX}/ca-nhan/tra-cuu-lo",
    response_model=BatchLookupResponse,
    tags=["Tra cứu cá nhân"],
)
def tra_cuu_theo_lo(
    req: BatchLookupRequest,
    request: Request,
    client: ClientAuth = Depends(get_current_client),
):
    t0 = time.time()
    client_ip = _get_client_ip(request)
    endpoint = f"{settings.API_PREFIX}/ca-nhan/tra-cuu-lo"
    raw_count = len(req.ma_danh_sach)

    _enforce_scope(
        client,
        "READ_BATCH",
        endpoint,
        "POST",
        client_ip,
        {"tong_so_yeu_cau": raw_count},
        t0,
    )

    if raw_count == 0:
        dur_ms = (time.time() - t0) * 1000
        log_request_audit(
            key_hash=client.key_hash,
            client_name=client.client_name,
            endpoint=endpoint,
            http_method="POST",
            status_code=200,
            so_ban_ghi=0,
            thoi_gian_ms=dur_ms,
            client_ip=client_ip,
            params={"tong_so_yeu_cau": 0, "so_khong_dat": 0, "so_tim_thay": 0},
        )
        return BatchLookupResponse(
            tong_so_yeu_cau=0,
            so_khong_dat=0,
            so_hop_le=0,
            so_tim_thay=0,
            so_xung_dot=0,
            so_khong_thay=0,
            thoi_gian_xu_ly_ms=round(dur_ms, 2),
            results=[],
        )

    # Thẩm định từng phần tử 1-1: giữ đúng thứ tự và bắt trùng từ lần xuất hiện thứ 2
    seen_valid = set()
    valid_keys: List[str] = []
    parsed_slots: List[Tuple[str, Optional[str], Optional[str]]] = []

    for raw_item in req.ma_danh_sach:
        clean_k, err_reason = _validate_single_code_format(raw_item)
        if err_reason is not None:
            parsed_slots.append((raw_item, None, err_reason))
        elif clean_k in seen_valid:
            parsed_slots.append((raw_item, None, "Mã bị trùng lặp trong lô (tính từ lần xuất hiện thứ 2)"))
        else:
            seen_valid.add(clean_k)
            valid_keys.append(clean_k)
            parsed_slots.append((raw_item, clean_k, None))

    lookup_map: Dict[str, SingleLookupResult] = {}
    remaining_keys = set(valid_keys)

    if valid_keys:
        with get_db_cursor() as cur:
            # TẦNG 1: ma_cd = ANY(...)
            cur.execute(
                "SELECT * FROM c360.thong_tin_ca_nhan WHERE ma_cd = ANY(%s);",
                (valid_keys,),
            )
            for row in cur.fetchall():
                k = row["ma_cd"]
                lookup_map[k] = SingleLookupResult(
                    ma_tra_cuu=k,
                    status="FOUND",
                    matched_tier="MA_CD",
                    data=_row_to_cong_dan(row),
                )
                remaining_keys.discard(k)

            # TẦNG 2: ma_cd_old = ANY(...)
            if remaining_keys:
                _batch_lookup_tier(cur, "ma_cd_old", "MA_CD_OLD", list(remaining_keys), lookup_map, remaining_keys)

            # TẦNG 3: so_dinh_danh = ANY(...)
            if remaining_keys:
                _batch_lookup_tier(cur, "so_dinh_danh", "SO_DINH_DANH", list(remaining_keys), lookup_map, remaining_keys)

        for missing_k in remaining_keys:
            lookup_map[missing_k] = SingleLookupResult(ma_tra_cuu=missing_k, status="NOT_FOUND")

    ordered_results: List[SingleLookupResult] = []
    so_khong_dat = 0
    so_tim_thay = 0
    so_xung_dot = 0
    so_khong_thay = 0

    for raw_item, clean_k, err_reason in parsed_slots:
        if err_reason is not None:
            so_khong_dat += 1
            ordered_results.append(
                SingleLookupResult(ma_tra_cuu=raw_item, status="INVALID", ly_do=err_reason)
            )
        else:
            res_item = lookup_map[clean_k]
            ordered_results.append(res_item)
            if res_item.status == "FOUND":
                so_tim_thay += 1
            elif res_item.status == "CONFLICT":
                so_xung_dot += 1
            else:
                so_khong_thay += 1

    dur_ms = (time.time() - t0) * 1000
    log_request_audit(
        key_hash=client.key_hash,
        client_name=client.client_name,
        endpoint=endpoint,
        http_method="POST",
        status_code=200,
        so_ban_ghi=so_tim_thay,
        thoi_gian_ms=dur_ms,
        client_ip=client_ip,
        params={
            "tong_so_yeu_cau": raw_count,
            "so_khong_dat": so_khong_dat,
            "so_tim_thay": so_tim_thay,
            "so_xung_dot": so_xung_dot,
            "so_khong_thay": so_khong_thay,
        },
    )

    return BatchLookupResponse(
        tong_so_yeu_cau=raw_count,
        so_khong_dat=so_khong_dat,
        so_hop_le=len(valid_keys),
        so_tim_thay=so_tim_thay,
        so_xung_dot=so_xung_dot,
        so_khong_thay=so_khong_thay,
        thoi_gian_xu_ly_ms=round(dur_ms, 2),
        results=ordered_results,
    )


# =============================================================================
# API 3: TÌM KIẾM THEO HỌ TÊN + NGÀY SINH (GET /api/v1/ca-nhan/tim-kiem)
# Bắt buộc ho_ten đầy đủ; lọc ngay_sinh bằng khoảng >= / < để tối ưu Index
# =============================================================================
@app.get(
    f"{settings.API_PREFIX}/ca-nhan/tim-kiem",
    response_model=SearchResponse,
    tags=["Tìm kiếm & Tra cứu"],
)
def tim_kiem_cong_dan(
    request: Request,
    ho_ten: str = Query(..., description="Họ tên đầy đủ có dấu hoặc không dấu (bắt buộc)"),
    ngay_sinh: Optional[str] = Query(None, description="Năm sinh (YYYY), tháng sinh (YYYYMM) hoặc ngày sinh (YYYYMMDD)"),
    ma_tinh: Optional[str] = Query(None, description="Mã tỉnh chuẩn 3 số (vd: '001', '079')"),
    page: int = Query(1, ge=1, description="Số trang"),
    page_size: int = Query(20, ge=1, le=100, description="Số bản ghi mỗi trang (max 100)"),
    cursor_ma_cd: Optional[str] = Query(
        None,
        description="Cursor ma_cd của dòng cuối trang trước; dùng thay OFFSET cho trang sâu",
    ),
    client: ClientAuth = Depends(get_current_client),
):
    t0 = time.time()
    client_ip = _get_client_ip(request)
    endpoint = f"{settings.API_PREFIX}/ca-nhan/tim-kiem"
    status_code = 200
    returned_cnt = 0

    _enforce_scope(
        client,
        "SEARCH",
        endpoint,
        "GET",
        client_ip,
        {
            "ho_ten": ho_ten,
            "ngay_sinh": ngay_sinh,
            "ma_tinh": ma_tinh,
            "page": page,
            "page_size": page_size,
            "cursor_ma_cd": cursor_ma_cd,
        },
        t0,
    )

    try:
        unsigned_name = remove_vietnamese_diacritics(ho_ten)
        if not unsigned_name:
            status_code = status.HTTP_400_BAD_REQUEST
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Tham số 'ho_ten' là bắt buộc và không được để trống.",
            )

        base_conditions = ["ho_ten_unsigned = %s"]
        base_params: List[Any] = [unsigned_name]

        if ngay_sinh is not None and ngay_sinh.strip():
            dob_sql, dob_params = _build_dob_condition(ngay_sinh.strip())
            base_conditions.append(dob_sql)
            base_params.extend(dob_params)

        if ma_tinh is not None and ma_tinh.strip():
            base_conditions.append("ma_tinh = %s")
            base_params.append(_validate_province_code(ma_tinh))

        clean_cursor = cursor_ma_cd.strip() if cursor_ma_cd is not None else ""
        if clean_cursor:
            if page != 1:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Khi dùng 'cursor_ma_cd', tham số 'page' phải bằng 1.",
                )
            validated_cursor, cursor_error = _validate_single_code_format(clean_cursor)
            if cursor_error is not None:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"'cursor_ma_cd' không hợp lệ: {cursor_error}",
                )
            pagination_mode = "cursor"
            offset = 0
        else:
            validated_cursor = None
            pagination_mode = "page"
            offset = (page - 1) * page_size
            if offset > settings.SEARCH_MAX_OFFSET:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=(
                        f"OFFSET tối đa là {settings.SEARCH_MAX_OFFSET}. "
                        "Vui lòng dùng 'cursor_ma_cd' để lấy trang sâu."
                    ),
                )

        base_where_clause = " AND ".join(base_conditions)
        query_conditions = list(base_conditions)
        query_params = list(base_params)
        if validated_cursor is not None:
            query_conditions.append("ma_cd > %s")
            query_params.append(validated_cursor)
        query_where_clause = " AND ".join(query_conditions)

        with get_db_cursor() as cur:
            cur.execute(
                f"SELECT count(*) FROM c360.thong_tin_ca_nhan WHERE {base_where_clause};",
                tuple(base_params),
            )
            total = cur.fetchone()["count"]

            cur.execute(
                f"""
                SELECT * FROM c360.thong_tin_ca_nhan
                WHERE {query_where_clause}
                ORDER BY ma_cd ASC
                LIMIT %s OFFSET %s;
                """,
                tuple(query_params + [page_size + 1, offset]),
            )
            fetched_rows = cur.fetchall()

        has_more = len(fetched_rows) > page_size
        rows = fetched_rows[:page_size]
        returned_cnt = len(rows)
        total_pages = math.ceil(total / page_size) if total > 0 else 0
        return SearchResponse(
            total=total,
            page=page,
            page_size=page_size,
            total_pages=total_pages,
            pagination_mode=pagination_mode,
            has_more=has_more,
            next_cursor_ma_cd=rows[-1]["ma_cd"] if has_more and rows else None,
            items=[_row_to_cong_dan(r) for r in rows],
        )
    except HTTPException as exc:
        status_code = exc.status_code
        raise
    except DatabasePoolTimeout:
        status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        raise
    except DatabaseStatementTimeout:
        status_code = status.HTTP_504_GATEWAY_TIMEOUT
        raise
    finally:
        log_request_audit(
            key_hash=client.key_hash,
            client_name=client.client_name,
            endpoint=endpoint,
            http_method="GET",
            status_code=status_code,
            so_ban_ghi=returned_cnt,
            thoi_gian_ms=(time.time() - t0) * 1000,
            client_ip=client_ip,
            params={
                "ho_ten": ho_ten,
                "ngay_sinh": ngay_sinh,
                "ma_tinh": ma_tinh,
                "page": page,
                "page_size": page_size,
                "cursor_ma_cd": cursor_ma_cd,
            },
        )


# =============================================================================
# API 4: LẤY BẢN GHI THAY ĐỔI (GET /api/v1/ca-nhan/thay-doi) - CURSOR PAGINATION
# Hỗ trợ mốc thời gian bắt đầu (tùy chọn), bắt lỗi nửa cursor, và tombstone Xóa ('D')
# =============================================================================
@app.get(
    f"{settings.API_PREFIX}/ca-nhan/thay-doi",
    response_model=ChangeStreamResponse,
    tags=["Đồng bộ dữ liệu (CDC Stream)"],
)
def lay_ban_ghi_thay_doi(
    request: Request,
    tu_thoi_diem: Optional[str] = Query(
        None,
        description="Mốc thời gian bắt đầu đồng bộ (tùy chọn, ISO 8601, vd: 2026-11-12T10:00:00)",
    ),
    cursor_sync_date: Optional[str] = Query(
        None,
        description="Con trỏ thời điểm đồng bộ trang trước (ISO 8601)",
    ),
    cursor_ma_cd: Optional[str] = Query(
        None,
        description="Con trỏ mã công dân trang trước",
    ),
    limit: int = Query(100, ge=1, le=1000, description="Số lượng bản ghi tối đa (max 1000)"),
    client: ClientAuth = Depends(get_current_client),
):
    t0 = time.time()
    client_ip = _get_client_ip(request)
    endpoint = f"{settings.API_PREFIX}/ca-nhan/thay-doi"
    status_code = 200
    returned_cnt = 0

    _enforce_scope(
        client,
        "CDC_STREAM",
        endpoint,
        "GET",
        client_ip,
        {"tu_thoi_diem": tu_thoi_diem, "cursor_sync_date": cursor_sync_date, "limit": limit},
        t0,
    )

    try:
        # Bắt buộc có đủ cặp cursor hoặc bỏ trống cả hai
        c_date = cursor_sync_date.strip() if cursor_sync_date is not None else None
        c_macd = cursor_ma_cd.strip() if cursor_ma_cd is not None else None
        if (cursor_sync_date is not None or cursor_ma_cd is not None) and (not c_date or not c_macd):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Phải cung cấp đầy đủ cả 'cursor_sync_date' và 'cursor_ma_cd', hoặc bỏ trống cả hai.",
            )

        parsed_since: Optional[datetime] = None
        if tu_thoi_diem is not None:
            clean_since = tu_thoi_diem.strip()
            if not clean_since:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Tham số 'tu_thoi_diem' không được là chuỗi rỗng.",
                )
            parsed_since = _parse_iso_naive_utc(clean_since, "tu_thoi_diem")

        parsed_cursor_dt: Optional[datetime] = None
        if c_date and c_macd:
            parsed_cursor_dt = _parse_iso_naive_utc(c_date, "cursor_sync_date")
            validated_cursor_ma, cursor_error = _validate_single_code_format(c_macd)
            if cursor_error is not None:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"'cursor_ma_cd' không hợp lệ: {cursor_error}",
                )
            c_macd = validated_cursor_ma

        query_params: List[Any] = [settings.SAFE_MARGIN_SECONDS]
        extra_filters: List[str] = []

        if parsed_since is not None:
            extra_filters.append("AND l.sync_date >= %s")
            query_params.append(parsed_since)

        if parsed_cursor_dt is not None and c_macd:
            extra_filters.append("AND (l.sync_date, l.ma_cd) > (%s, %s)")
            query_params.extend([parsed_cursor_dt, c_macd])

        query_params.append(limit + 1)
        filters_sql = "\n              ".join(extra_filters)

        with get_db_cursor() as cur:
            sql = f"""
                SELECT c.*,
                       l.ma_cd     AS log_ma_cd,
                       l.thao_tac  AS log_thao_tac,
                       l.sync_date AS log_sync_date
                FROM c360.c360_change_log l
                LEFT JOIN c360.thong_tin_ca_nhan c ON c.ma_cd = l.ma_cd
                WHERE l.sync_date <= (clock_timestamp() - (%s || ' seconds')::INTERVAL)
                  {filters_sql}
                ORDER BY l.sync_date ASC, l.ma_cd ASC
                LIMIT %s;
            """
            cur.execute(sql, tuple(query_params))
            rows = cur.fetchall()

        has_more = len(rows) > limit
        items_to_return = rows[:limit]
        returned_cnt = len(items_to_return)

        next_cursor = None
        if items_to_return:
            last_row = items_to_return[-1]
            next_cursor = NextCursor(
                cursor_sync_date=last_row["log_sync_date"].isoformat(),
                cursor_ma_cd=last_row["log_ma_cd"],
            )

        stream_items: List[ChangeStreamItem] = []
        for row in items_to_return:
            thao_tac = row["log_thao_tac"]
            has_gold_row = row["ma_cd"] is not None
            if thao_tac == "U" and has_gold_row:
                stream_items.append(
                    ChangeStreamItem(
                        ma_cd=row["log_ma_cd"],
                        thao_tac="U",
                        sync_date=row["log_sync_date"],
                        data=_row_to_cong_dan(row),
                    )
                )
            else:
                stream_items.append(
                    ChangeStreamItem(
                        ma_cd=row["log_ma_cd"],
                        thao_tac="D",
                        sync_date=row["log_sync_date"],
                        data=None,
                    )
                )

        return ChangeStreamResponse(
            so_ban_ghi=returned_cnt,
            safe_margin_seconds=settings.SAFE_MARGIN_SECONDS,
            tu_thoi_diem=parsed_since,
            has_more=has_more,
            next_cursor=next_cursor,
            items=stream_items,
        )
    except HTTPException as exc:
        status_code = exc.status_code
        raise
    except DatabasePoolTimeout:
        status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        raise
    except DatabaseStatementTimeout:
        status_code = status.HTTP_504_GATEWAY_TIMEOUT
        raise
    finally:
        log_request_audit(
            key_hash=client.key_hash,
            client_name=client.client_name,
            endpoint=endpoint,
            http_method="GET",
            status_code=status_code,
            so_ban_ghi=returned_cnt,
            thoi_gian_ms=(time.time() - t0) * 1000,
            client_ip=client_ip,
            params={
                "tu_thoi_diem": tu_thoi_diem,
                "cursor_sync_date": cursor_sync_date,
                "cursor_ma_cd": cursor_ma_cd,
                "limit": limit,
            },
        )


# =============================================================================
# API 1: TRA CỨU CÁ NHÂN THEO MÃ (GET /api/v1/ca-nhan/{ma})
# Thứ tự ưu tiên: ma_cd -> ma_cd_old -> so_dinh_danh
# (Đặt ở cuối cùng để các đường dẫn tĩnh như tra-cuu-lo, tim-kiem, thay-doi không bị nuốt)
# =============================================================================
@app.get(
    f"{settings.API_PREFIX}/ca-nhan/{{ma}}",
    response_model=CongDanModel,
    responses={
        200: {"description": "Tìm thấy công dân"},
        400: {"description": "Mã định danh không hợp lệ"},
        404: {"description": "Không tìm thấy công dân với mã cung cấp"},
        409: {"model": ConflictResponse, "description": "Xung đột định danh: nhiều công dân trùng mã cũ hoặc số CCCD"},
    },
    tags=["Tra cứu cá nhân"],
)
def tra_cuu_ca_nhan(
    ma: str,
    request: Request,
    client: ClientAuth = Depends(get_current_client),
):
    t0 = time.time()
    clean_ma = ma.strip()
    status_code = 200
    returned_cnt = 0
    client_ip = _get_client_ip(request)
    endpoint = f"{settings.API_PREFIX}/ca-nhan/{clean_ma}"

    _enforce_scope(
        client,
        "READ_SINGLE",
        endpoint,
        "GET",
        client_ip,
        {"ma": clean_ma},
        t0,
    )

    try:
        validated_ma, err_reason = _validate_single_code_format(ma)
        if err_reason is not None:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=err_reason)

        with get_db_cursor() as cur:
            # TẦNG 1: ma_cd - Khóa chính O(1)
            cur.execute("SELECT * FROM c360.thong_tin_ca_nhan WHERE ma_cd = %s;", (validated_ma,))
            row = cur.fetchone()
            if row:
                returned_cnt = 1
                return _row_to_cong_dan(row)

            # TẦNG 2: ma_cd_old - Partial Index
            found_old, conflict_old = _single_lookup_multi_tier(
                cur, "ma_cd_old", "MA_CD_OLD", "mã cũ", validated_ma
            )
            if found_old is not None:
                returned_cnt = 1
                return found_old
            if conflict_old is not None:
                status_code = status.HTTP_409_CONFLICT
                return conflict_old

            # TẦNG 3: so_dinh_danh - Partial Index
            found_dd, conflict_dd = _single_lookup_multi_tier(
                cur, "so_dinh_danh", "SO_DINH_DANH", "số định danh", validated_ma
            )
            if found_dd is not None:
                returned_cnt = 1
                return found_dd
            if conflict_dd is not None:
                status_code = status.HTTP_409_CONFLICT
                return conflict_dd

        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Không tìm thấy công dân với mã '{validated_ma}' trên cả 3 tầng định danh (ma_cd, ma_cd_old, so_dinh_danh).",
        )
    except HTTPException as exc:
        status_code = exc.status_code
        raise
    except DatabasePoolTimeout:
        status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        raise
    except DatabaseStatementTimeout:
        status_code = status.HTTP_504_GATEWAY_TIMEOUT
        raise
    finally:
        log_request_audit(
            key_hash=client.key_hash,
            client_name=client.client_name,
            endpoint=endpoint,
            http_method="GET",
            status_code=status_code,
            so_ban_ghi=returned_cnt,
            thoi_gian_ms=(time.time() - t0) * 1000,
            client_ip=client_ip,
            params={"ma": clean_ma},
        )
