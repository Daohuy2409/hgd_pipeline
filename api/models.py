from typing import Optional, List, Dict, Any
from datetime import datetime
from pydantic import BaseModel, Field, StrictStr, validator

# -----------------------------------------------------------------------------
# 1. Models Thông tin công dân (C360)
# -----------------------------------------------------------------------------
class CongDanModel(BaseModel):
    ma_cd: str
    ma_cd_old: Optional[str] = None
    so_dinh_danh: Optional[str] = None
    ho_ten: Optional[str] = None
    ho_ten_unsigned: Optional[str] = None
    gioi_tinh: Optional[str] = None
    ngay_sinh: Optional[str] = None
    noi_sinh: Optional[str] = None
    noi_ks: Optional[str] = None
    phone_number: Optional[str] = None
    email_acc: Optional[str] = None
    ma_tinh: Optional[str] = None
    ten_tinh: Optional[str] = None
    ma_xa: Optional[str] = None
    ten_xa: Optional[str] = None
    dia_chi_day_du: Optional[str] = None
    ma_quoc_tich: Optional[str] = None
    ten_quoc_tich: Optional[str] = None
    ma_dan_toc: Optional[str] = None
    ten_dan_toc: Optional[str] = None
    ma_ho_gd_moi_nhat: Optional[str] = None
    qh_chu_ho: Optional[str] = None
    ischu_ho: Optional[str] = None
    dq_flags: Optional[str] = None
    sync_date: Optional[datetime] = None

class CandidateModel(BaseModel):
    ma_cd: str
    so_dinh_danh: Optional[str] = None
    ho_ten: Optional[str] = None
    ngay_sinh: Optional[str] = None
    dia_chi_day_du: Optional[str] = None

class ConflictResponse(BaseModel):
    status_code: int = 409
    detail: str = "Xung đột định danh: Phát hiện nhiều công dân cùng sử dụng mã này"
    tier_xung_dot: str
    ma_tim_kiem: str
    candidates: List[CandidateModel]

# -----------------------------------------------------------------------------
# 2. Models Tra cứu theo lô
# -----------------------------------------------------------------------------
class BatchLookupRequest(BaseModel):
    ma_danh_sach: List[StrictStr] = Field(
        ...,
        max_items=1000,
        description="Danh sách tối đa 1,000 mã cần tra cứu",
    )

    @validator("ma_danh_sach")
    def validate_max_batch_size(cls, value: List[str]) -> List[str]:
        if len(value) > 1000:
            raise ValueError("Số lượng mã tra cứu tối đa là 1,000 mã mỗi lần gọi.")
        return value

class SingleLookupResult(BaseModel):
    ma_tra_cuu: str
    status: str  # 'FOUND', 'NOT_FOUND', 'CONFLICT', 'INVALID'
    matched_tier: Optional[str] = None  # 'MA_CD', 'MA_CD_OLD', 'SO_DINH_DANH'
    ly_do: Optional[str] = None         # Mô tả lý do nếu status = 'INVALID'
    data: Optional[CongDanModel] = None
    candidates: Optional[List[CandidateModel]] = None

class BatchLookupResponse(BaseModel):
    tong_so_yeu_cau: int
    so_khong_dat: int
    so_hop_le: int
    so_tim_thay: int
    so_xung_dot: int
    so_khong_thay: int
    thoi_gian_xu_ly_ms: float
    results: List[SingleLookupResult]

# -----------------------------------------------------------------------------
# 3. Models Tìm kiếm Họ tên + Ngày sinh
# -----------------------------------------------------------------------------
class SearchResponse(BaseModel):
    total: int
    page: int
    page_size: int
    total_pages: int
    pagination_mode: str = "page"
    has_more: bool = False
    next_cursor_ma_cd: Optional[str] = None
    items: List[CongDanModel]

# -----------------------------------------------------------------------------
# 4. Models Phân trang Thay đổi (CDC Stream Cursor)
# -----------------------------------------------------------------------------
class NextCursor(BaseModel):
    cursor_sync_date: str
    cursor_ma_cd: str

class ChangeStreamItem(BaseModel):
    ma_cd: str
    thao_tac: str  # 'U' (UPSERT) hoặc 'D' (DELETE - xóa cứng do giảm/mất)
    sync_date: datetime
    data: Optional[CongDanModel] = None

class ChangeStreamResponse(BaseModel):
    so_ban_ghi: int
    safe_margin_seconds: int
    tu_thoi_diem: Optional[datetime] = None
    has_more: bool
    next_cursor: Optional[NextCursor] = None
    items: List[ChangeStreamItem]

