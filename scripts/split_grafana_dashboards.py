"""Split the mixed C360 Grafana dashboard into three focused dashboards.

The script reads the current dashboard as the source of panel styling, writes a
local backup and generated dashboard JSON files, and only updates Grafana when
``--apply`` is supplied. Credentials are read from environment variables and
are never stored in the generated artifacts.
"""

from __future__ import annotations

import argparse
import base64
import copy
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


SOURCE_UID = "adrnk99"
PERSONAL_UID = SOURCE_UID
QUALITY_UID = "c360-dq-gold"
MONITORING_UID = "c360-sync-gold"

DATASOURCE_UID = "ag44vd5cvssu8a"
DATASOURCE = {
    "type": "grafana-postgresql-datasource",
    "uid": DATASOURCE_UID,
}

# Shared visual language tuned for Grafana's light theme: darker cool colors
# retain contrast on white panels; semantic colors are reserved for status.
COLOR_PRIMARY = "#1E40AF"
COLOR_NAVY = "#172554"
COLOR_TEAL = "#0F766E"
COLOR_SKY = "#0284C7"
COLOR_SLATE = "#475569"
COLOR_MUTED = "#64748B"
COLOR_GOOD = "#15803D"
COLOR_WARNING = "#B45309"
COLOR_DANGER = "#B91C1C"

ROOT = Path(__file__).resolve().parent.parent
BACKUP_DIR = ROOT / "grafana" / "backups"
GENERATED_DIR = ROOT / "grafana" / "generated"


def request_json(
    base_url: str,
    username: str,
    password: str,
    path: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    not_found_ok: bool = False,
) -> dict[str, Any]:
    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    body = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = Request(
        f"{base_url.rstrip('/')}{path}",
        data=body,
        method=method,
        headers={
            "Authorization": f"Basic {token}",
            "Accept": "application/json",
            "Content-Type": "application/json; charset=utf-8",
        },
    )
    try:
        with urlopen(request, timeout=30) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        if exc.code == 404 and not_found_ok:
            return {}
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Grafana API {method} {path} failed: HTTP {exc.code}: {detail}") from exc
    except URLError as exc:
        raise RuntimeError(f"Grafana API {method} {path} failed: {exc.reason}") from exc


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def panel_map(source: dict[str, Any]) -> dict[int, dict[str, Any]]:
    return {panel["id"]: panel for panel in source.get("panels", [])}


def is_complete_template(source: dict[str, Any]) -> bool:
    required_ids = {
        101,
        102,
        103,
        104,
        105,
        106,
        201,
        202,
        203,
        204,
        205,
        206,
        301,
        302,
        303,
        304,
        401,
        402,
        403,
        404,
    }
    panels = panel_map(source)
    return required_ids.issubset(panels) and any(
        panel.get("type") == "row" for panel in panels.values()
    )


def load_latest_complete_template() -> tuple[dict[str, Any], Path]:
    for path in sorted(BACKUP_DIR.glob(f"{SOURCE_UID}-v*.json"), reverse=True):
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        dashboard = value.get("dashboard", value)
        if isinstance(dashboard, dict) and is_complete_template(dashboard):
            return dashboard, path
    raise RuntimeError(
        "The live source dashboard has already been split and no complete mixed-dashboard backup was found"
    )


def clone_panel(
    panels: dict[int, dict[str, Any]],
    panel_id: int,
    *,
    new_id: int | None = None,
    title: str | None = None,
    description: str | None = None,
    grid: tuple[int, int, int, int] | None = None,
    sql: str | None = None,
) -> dict[str, Any]:
    panel = copy.deepcopy(panels[panel_id])
    if new_id is not None:
        panel["id"] = new_id
    if title is not None:
        panel["title"] = title
    if description is not None:
        panel["description"] = description
    if grid is not None:
        x, y, w, h = grid
        panel["gridPos"] = {"x": x, "y": y, "w": w, "h": h}
    if sql is not None:
        target = panel.setdefault("targets", [{}])[0]
        target["rawSql"] = sql.strip()
        target["datasource"] = copy.deepcopy(DATASOURCE)
        target["editorMode"] = "code"
        panel["datasource"] = copy.deepcopy(DATASOURCE)
    return panel


def row_panel(
    panels: dict[int, dict[str, Any]], panel_id: int, title: str, y: int
) -> dict[str, Any]:
    try:
        template_id = next(
            current_id
            for current_id, candidate in panels.items()
            if candidate.get("type") == "row"
        )
    except StopIteration as exc:
        raise ValueError("Source dashboard does not contain a row panel template") from exc
    panel = clone_panel(
        panels,
        template_id,
        new_id=panel_id,
        title=title,
        grid=(0, y, 24, 1),
    )
    panel["collapsed"] = False
    return panel


def configure_stat(
    panel: dict[str, Any],
    *,
    unit: str = "locale",
    color: str = "blue",
    thresholds: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    defaults = panel.setdefault("fieldConfig", {}).setdefault("defaults", {})
    defaults["unit"] = unit
    defaults["decimals"] = 0 if unit != "percent" else 2
    defaults["color"] = (
        {"mode": "thresholds"}
        if thresholds
        else {"mode": "fixedColor", "fixedColor": color}
    )
    defaults["thresholds"] = {
        "mode": "absolute",
        "steps": thresholds or [{"color": color, "value": None}],
    }
    options = panel.setdefault("options", {})
    options.update(
        {
            "colorMode": "value",
            "graphMode": "none",
            "justifyMode": "auto",
            "orientation": "horizontal",
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "textMode": "auto",
            "wideLayout": True,
        }
    )
    return panel


def set_series_colors(
    panel: dict[str, Any],
    colors: dict[str, str],
    *,
    default_color: str | None = None,
) -> dict[str, Any]:
    """Replace inherited ad-hoc series colors with the shared dashboard palette."""
    field_config = panel.setdefault("fieldConfig", {})
    defaults = field_config.setdefault("defaults", {})
    if default_color is not None:
        defaults["color"] = {"mode": "fixedColor", "fixedColor": default_color}

    kept_overrides: list[dict[str, Any]] = []
    for override in field_config.get("overrides", []):
        properties = [
            prop for prop in override.get("properties", []) if prop.get("id") != "color"
        ]
        if properties:
            item = copy.deepcopy(override)
            item["properties"] = properties
            kept_overrides.append(item)

    for field_name, color in colors.items():
        kept_overrides.append(
            {
                "matcher": {"id": "byName", "options": field_name},
                "properties": [
                    {
                        "id": "color",
                        "value": {"mode": "fixed", "fixedColor": color},
                    }
                ],
            }
        )
    field_config["overrides"] = kept_overrides
    return panel


def recolor_thresholds(panel: dict[str, Any]) -> dict[str, Any]:
    """Map inherited semantic threshold names to the shared semantic palette."""
    color_map = {
        "green": COLOR_GOOD,
        "orange": COLOR_WARNING,
        "yellow": COLOR_WARNING,
        "red": COLOR_DANGER,
        "blue": COLOR_PRIMARY,
    }

    def walk(value: Any) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                if key == "color" and isinstance(item, str):
                    value[key] = color_map.get(item, item)
                else:
                    walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(panel)
    return panel


def location_variable(source: dict[str, Any]) -> dict[str, Any]:
    variable = copy.deepcopy(source["templating"]["list"][0])
    sql = """SELECT ten_tinh AS __text, ma_tinh AS __value
FROM (
    SELECT 'Toàn quốc'::text AS ten_tinh, 'ALL'::text AS ma_tinh, 0 AS thu_tu
    UNION ALL
    SELECT ten_tinh::text, ma_tinh::text, 1
    FROM c360.bi_dia_ban_tinh
) s
ORDER BY thu_tu, __text;"""
    variable.update(
        {
            "name": "ma_tinh",
            "label": "Phạm vi địa bàn",
            "description": "Chọn Toàn quốc hoặc một tỉnh/thành phố để lọc các chỉ tiêu có hỗ trợ địa bàn.",
            "current": {"selected": True, "text": "Toàn quốc", "value": "ALL"},
            "includeAll": False,
            "multi": False,
            "hide": 0,
            "refresh": 1,
        }
    )
    query = variable.get("query")
    if isinstance(query, dict):
        query["query"] = sql
        query["rawSql"] = sql
        query["rawQuery"] = True
        query["editorMode"] = "code"
    else:
        variable["query"] = sql
    variable["datasource"] = copy.deepcopy(DATASOURCE)
    variable["options"] = []
    return variable


def dashboard_links() -> list[dict[str, Any]]:
    return [
        {
            "asDropdown": False,
            "icon": "dashboard",
            "includeVars": True,
            "keepTime": True,
            "targetBlank": False,
            "title": "Thông tin cá nhân",
            "tooltip": "Nhân khẩu, định danh và địa bàn",
            "type": "link",
            "url": f"/d/{PERSONAL_UID}/thong-tin-ca-nhan-gold",
        },
        {
            "asDropdown": False,
            "icon": "check-circle",
            "includeVars": True,
            "keepTime": True,
            "targetBlank": False,
            "title": "Chất lượng dữ liệu",
            "tooltip": "DQ flags, tỷ lệ sạch và xếp hạng địa bàn",
            "type": "link",
            "url": f"/d/{QUALITY_UID}/chat-luong-du-lieu-c360",
        },
        {
            "asDropdown": False,
            "icon": "heartbeat",
            "includeVars": False,
            "keepTime": True,
            "targetBlank": False,
            "title": "Giám sát đồng bộ",
            "tooltip": "Queue, micro-batch và đối soát ba tầng",
            "type": "link",
            "url": f"/d/{MONITORING_UID}/giam-sat-dong-bo-c360",
        },
    ]


def base_dashboard(
    source: dict[str, Any],
    *,
    uid: str,
    title: str,
    description: str,
    tags: list[str],
    variables: list[dict[str, Any]],
    refresh: str,
) -> dict[str, Any]:
    dashboard = copy.deepcopy(source)
    dashboard.update(
        {
            "id": source.get("id") if uid == source.get("uid") else None,
            "uid": uid,
            "title": title,
            "description": description,
            "tags": tags,
            "editable": True,
            "links": dashboard_links(),
            "templating": {"list": variables},
            "refresh": refresh,
            "timezone": "browser",
            "time": {"from": "now-24h", "to": "now"},
            "version": source.get("version", 0) if uid == source.get("uid") else 0,
            "weekStart": "monday",
        }
    )
    dashboard.pop("iteration", None)
    return dashboard


def build_personal(source: dict[str, Any]) -> dict[str, Any]:
    p = panel_map(source)
    scope_cte = """WITH scope AS (
  SELECT
    CASE WHEN '$ma_tinh' = 'ALL' THEN k.tong_so_nguoi ELSE COALESCE(t.so_thuong_tru, 0) END AS tong_so,
    CASE WHEN '$ma_tinh' = 'ALL' THEN k.so_co_cccd_12 ELSE COALESCE(t.so_co_cccd_12, 0) END AS cccd,
    CASE WHEN '$ma_tinh' = 'ALL' THEN k.so_chi_co_cmnd_9 ELSE COALESCE(t.so_chi_cmnd_9, 0) END AS cmnd,
    CASE WHEN '$ma_tinh' = 'ALL' THEN k.so_chua_co_dinh_danh ELSE COALESCE(t.so_chua_co_dd, 0) END AS chua_dd
  FROM c360.bi_kpi_tong_hop k
  LEFT JOIN c360.bi_dia_ban_tinh t ON t.ma_tinh = '$ma_tinh'
)"""
    panels: list[dict[str, Any]] = [
        row_panel(p, 100, "Tổng quan địa bàn đang chọn", 0),
        configure_stat(
            clone_panel(
                p,
                101,
                title="Tổng số công dân",
                description="Số công dân trong phạm vi địa bàn đang chọn.",
                grid=(0, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT tong_so AS value FROM scope;",
            ),
            color=COLOR_PRIMARY,
        ),
        configure_stat(
            clone_panel(
                p,
                102,
                title="Đã có CCCD 12 số",
                description="Số công dân đã có số định danh 12 số trong phạm vi đang chọn.",
                grid=(6, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT cccd AS value FROM scope;",
            ),
            color=COLOR_PRIMARY,
        ),
        configure_stat(
            clone_panel(
                p,
                103,
                title="Chỉ có CMND 9 số",
                description="Số công dân chưa có CCCD nhưng còn CMND 9 số.",
                grid=(12, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT cmnd AS value FROM scope;",
            ),
            color=COLOR_PRIMARY,
        ),
        configure_stat(
            clone_panel(
                p,
                104,
                title="Chưa có định danh",
                description="Không có cả CCCD 12 số và CMND 9 số trong phạm vi đang chọn.",
                grid=(18, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT chua_dd AS value FROM scope;",
            ),
            color=COLOR_WARNING,
        ),
        row_panel(p, 200, "Cơ cấu nhân khẩu và định danh", 5),
        clone_panel(
            p,
            201,
            title="Cơ cấu giấy tờ định danh · ${ma_tinh:text}",
            description="Áp dụng phạm vi địa bàn đang chọn.",
            grid=(0, 6, 8, 8),
            sql=f"""{scope_cte}
SELECT 'CCCD 12 số' AS loai_giay_to, cccd AS so_nguoi FROM scope
UNION ALL SELECT 'Chỉ CMND 9 số', cmnd FROM scope
UNION ALL SELECT 'Chưa có định danh', chua_dd FROM scope;""",
        ),
        clone_panel(
            p,
            203,
            title="Nhóm tuổi và giới tính · Toàn quốc",
            description="Mart nhóm tuổi hiện có grain toàn quốc; không áp dụng bộ lọc tỉnh.",
            grid=(8, 6, 16, 8),
        ),
        row_panel(p, 210, "Dân tộc và địa bàn cư trú", 14),
        clone_panel(
            p,
            202,
            title="Cơ cấu nhóm dân tộc · Toàn quốc",
            description="Mart dân tộc tổng hợp toàn quốc; không áp dụng bộ lọc tỉnh.",
            grid=(0, 15, 8, 8),
        ),
        clone_panel(
            p,
            204,
            title="Top dân tộc thiểu số · Toàn quốc",
            description="Top nhóm dân tộc thiểu số theo tổng số người trên toàn quốc.",
            grid=(8, 15, 8, 8),
        ),
        clone_panel(
            p,
            206,
            title="Top xã/phường · ${ma_tinh:text}",
            description="Top 15 xã/phường theo số công dân; khi chọn Toàn quốc, kết quả xếp hạng trên tất cả địa bàn.",
            grid=(16, 15, 8, 8),
            sql="""SELECT
  CASE WHEN '$ma_tinh' = 'ALL' THEN ten_xa || ' · ' || ma_tinh ELSE ten_xa END AS "Xã / Phường",
  so_co_cccd_12 AS "Đã có CCCD 12 số",
  (so_cong_dan - so_co_cccd_12) AS "Chưa có CCCD 12 số"
FROM c360.bi_dia_ban_xa
WHERE '$ma_tinh' = 'ALL' OR ma_tinh = '$ma_tinh'
ORDER BY so_cong_dan DESC
LIMIT 15;""",
        ),
        clone_panel(
            p,
            205,
            title="Tình trạng định danh theo tỉnh/thành phố",
            description="Bảng so sánh tất cả tỉnh/thành phố; dùng để nhận diện địa bàn cần ưu tiên.",
            grid=(0, 23, 24, 9),
        ),
    ]
    panels[6].setdefault("options", {})["pieType"] = "donut"
    panels[9].setdefault("options", {})["pieType"] = "donut"
    set_series_colors(
        panels[6],
        {
            "CCCD 12 số": COLOR_TEAL,
            "Chỉ CMND 9 số": COLOR_PRIMARY,
            "Chưa có định danh": COLOR_WARNING,
        },
    )
    set_series_colors(
        panels[7],
        {"Nam": COLOR_NAVY, "Nữ": COLOR_TEAL, "Khác": COLOR_MUTED},
    )
    set_series_colors(
        panels[9],
        {
            "Kinh": COLOR_PRIMARY,
            "Dân tộc thiểu số": COLOR_TEAL,
            "Chưa xác định": COLOR_MUTED,
        },
    )
    set_series_colors(panels[10], {}, default_color=COLOR_TEAL)
    set_series_colors(
        panels[11],
        {
            "Đã có CCCD 12 số": COLOR_PRIMARY,
            "Chưa có CCCD 12 số": COLOR_SKY,
        },
    )
    set_series_colors(
        panels[12],
        {
            "Đã có CCCD 12 số": COLOR_TEAL,
            "Chỉ CMND 9 số": COLOR_PRIMARY,
            "Chưa có định danh": COLOR_WARNING,
        },
    )
    for panel in panels:
        recolor_thresholds(panel)
    dashboard = base_dashboard(
        source,
        uid=PERSONAL_UID,
        title="C360 Gold · Thông tin cá nhân & Nhân khẩu",
        description=(
            "Dashboard khai thác nhân khẩu, giấy tờ định danh, dân tộc và địa bàn từ các BI mart Gold. "
            "Phạm vi của từng panel được ghi rõ để tránh trộn số liệu địa bàn với số liệu toàn quốc."
        ),
        tags=["c360", "gold", "nhan-khau", "dinh-danh"],
        variables=[location_variable(source)],
        refresh="1m",
    )
    dashboard["panels"] = panels
    return dashboard


def build_quality(source: dict[str, Any]) -> dict[str, Any]:
    p = panel_map(source)
    scope_cte = """WITH scope AS (
  SELECT
    CASE WHEN '$ma_tinh' = 'ALL' THEN k.tong_so_nguoi ELSE COALESCE(t.tong_so_cong_dan, 0) END AS tong_so,
    CASE WHEN '$ma_tinh' = 'ALL' THEN k.so_sach_hoan_toan ELSE COALESCE(t.so_sach_hoan_toan, 0) END AS sach,
    CASE WHEN '$ma_tinh' = 'ALL' THEN k.so_co_loi ELSE COALESCE(t.so_co_loi, 0) END AS co_loi
  FROM c360.bi_kpi_tong_hop k
  LEFT JOIN c360.bi_chat_luong_theo_tinh t ON t.ma_tinh = '$ma_tinh'
)"""
    breakdown_sql = """SELECT ten_loi AS "Nhóm lỗi chất lượng", so_ban_ghi AS "Số bản ghi"
FROM c360.bi_chat_luong_tong_quan
WHERE '$ma_tinh' = 'ALL'
UNION ALL
SELECT v.ten_loi, v.so_ban_ghi
FROM c360.bi_chat_luong_theo_tinh b
CROSS JOIN LATERAL (
  VALUES
    ('Xã thường trú không có trong danh mục', b.loi_xa_khong_map),
    ('Xã mơ hồ sau sáp nhập', b.loi_xa_mo_ho),
    ('Tỉnh thường trú lệch xã', b.loi_tinh_lech_xa),
    ('Tỉnh thường trú không có trong danh mục', b.loi_tinh_khong_map),
    ('Thiếu CCCD 12 số', b.loi_cccd_thieu_12),
    ('Số điện thoại không hợp lệ', b.loi_phone),
    ('Quốc tịch không có trong danh mục', b.loi_quoc_tich),
    ('Ngày sinh không hợp lệ', b.loi_ngay_sinh),
    ('Dân tộc không có trong danh mục', b.loi_dan_toc)
) AS v(ten_loi, so_ban_ghi)
WHERE '$ma_tinh' <> 'ALL' AND b.ma_tinh = '$ma_tinh'
ORDER BY 2 DESC;"""
    panels: list[dict[str, Any]] = [
        row_panel(p, 300, "Tổng quan chất lượng dữ liệu", 0),
        configure_stat(
            clone_panel(
                p,
                101,
                new_id=311,
                title="Tổng số bản ghi",
                description="Mẫu số đánh giá DQ trong phạm vi đang chọn.",
                grid=(0, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT tong_so AS value FROM scope;",
            ),
            color=COLOR_PRIMARY,
        ),
        configure_stat(
            clone_panel(
                p,
                102,
                new_id=312,
                title="Dữ liệu sạch",
                description="Bản ghi không có DQ_FLAGS.",
                grid=(6, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT sach AS value FROM scope;",
            ),
            color=COLOR_TEAL,
        ),
        configure_stat(
            clone_panel(
                p,
                103,
                new_id=313,
                title="Bản ghi có lỗi",
                description="Bản ghi có ít nhất một DQ_FLAG.",
                grid=(12, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT co_loi AS value FROM scope;",
            ),
            color=COLOR_DANGER,
        ),
        configure_stat(
            clone_panel(
                p,
                104,
                new_id=314,
                title="Tỷ lệ dữ liệu sạch",
                description="Dữ liệu sạch / tổng số bản ghi trong phạm vi đang chọn.",
                grid=(18, 1, 6, 4),
                sql=f"{scope_cte}\nSELECT ROUND(sach * 100.0 / NULLIF(tong_so, 0), 2)::double precision AS value FROM scope;",
            ),
            unit="percent",
            color=COLOR_GOOD,
            thresholds=[
                {"color": COLOR_DANGER, "value": None},
                {"color": COLOR_WARNING, "value": 90},
                {"color": COLOR_GOOD, "value": 98},
            ],
        ),
        row_panel(p, 320, "Phân tích lỗi theo địa bàn", 5),
        clone_panel(
            p,
            301,
            title="Dữ liệu sạch và có lỗi · ${ma_tinh:text}",
            description="Áp dụng phạm vi địa bàn đang chọn.",
            grid=(0, 6, 8, 8),
            sql=f"""{scope_cte}
SELECT 'Dữ liệu sạch' AS trang_thai, sach AS so_ban_ghi FROM scope
UNION ALL SELECT 'Có lỗi DQ', co_loi FROM scope;""",
        ),
        clone_panel(
            p,
            302,
            title="Cơ cấu 9 nhóm lỗi · ${ma_tinh:text}",
            description="Mỗi bản ghi có thể mang nhiều DQ_FLAGS, vì vậy tổng nhóm lỗi có thể lớn hơn số bản ghi lỗi.",
            grid=(8, 6, 16, 8),
            sql=breakdown_sql,
        ),
        clone_panel(
            p,
            303,
            title="Xếp hạng tỷ lệ lỗi theo tỉnh/thành phố",
            description="Khi chọn một tỉnh, chỉ hiển thị tỉnh đó; chọn Toàn quốc để so sánh tất cả địa bàn.",
            grid=(0, 14, 24, 8),
            sql="""SELECT
  ten_tinh,
  ROUND(so_co_loi * 100.0 / NULLIF(tong_so_cong_dan, 0), 2)::double precision AS "Tỷ lệ lỗi (%)"
FROM c360.bi_chat_luong_theo_tinh
WHERE '$ma_tinh' = 'ALL' OR ma_tinh = '$ma_tinh'
ORDER BY 2 DESC;""",
        ),
        clone_panel(
            p,
            304,
            title="Ma trận chi tiết lỗi theo tỉnh/thành phố",
            description="Chi tiết số bản ghi theo từng nhóm lỗi DQ; có thể lọc theo địa bàn.",
            grid=(0, 22, 24, 10),
            sql="""SELECT
  ten_tinh AS "Tỉnh / Thành phố",
  tong_so_cong_dan AS "Tổng công dân",
  so_sach_hoan_toan AS "Dữ liệu sạch",
  so_co_loi AS "Có lỗi",
  ROUND(so_co_loi * 100.0 / NULLIF(tong_so_cong_dan, 0), 2)::double precision AS "Tỷ lệ lỗi (%)",
  loi_tinh_lech_xa AS "Tỉnh lệch xã",
  loi_xa_khong_map AS "Xã không map",
  loi_cccd_thieu_12 AS "Thiếu CCCD 12",
  loi_phone AS "Lỗi SĐT",
  loi_ngay_sinh AS "Lỗi ngày sinh",
  loi_xa_mo_ho AS "Xã mơ hồ",
  loi_quoc_tich AS "Quốc tịch",
  loi_tinh_khong_map AS "Tỉnh không map",
  loi_dan_toc AS "Dân tộc"
FROM c360.bi_chat_luong_theo_tinh
WHERE '$ma_tinh' = 'ALL' OR ma_tinh = '$ma_tinh'
ORDER BY "Tỷ lệ lỗi (%)" DESC;""",
        ),
    ]
    panels[6].setdefault("options", {})["pieType"] = "donut"
    set_series_colors(
        panels[6],
        {"Dữ liệu sạch": COLOR_TEAL, "Có lỗi DQ": COLOR_DANGER},
    )
    set_series_colors(panels[7], {}, default_color=COLOR_PRIMARY)
    for panel in panels:
        recolor_thresholds(panel)
    dashboard = base_dashboard(
        source,
        uid=QUALITY_UID,
        title="C360 Gold · Chất lượng dữ liệu",
        description=(
            "Dashboard theo dõi độ sạch dữ liệu và 9 nhóm DQ_FLAGS trên toàn quốc hoặc theo tỉnh/thành phố. "
            "Tổng nhóm lỗi không phải số bản ghi duy nhất vì một bản ghi có thể mang nhiều cờ lỗi."
        ),
        tags=["c360", "gold", "data-quality", "dq"],
        variables=[location_variable(source)],
        refresh="1m",
    )
    dashboard["panels"] = panels
    return dashboard


def build_monitoring(source: dict[str, Any]) -> dict[str, Any]:
    p = panel_map(source)
    panels: list[dict[str, Any]] = [
        row_panel(p, 400, "Sức khỏe đồng bộ và đối soát", 0),
        configure_stat(
            clone_panel(
                p,
                105,
                new_id=411,
                title="Queue đang chờ",
                description="Số sự kiện CDC chưa được consumer C360 xử lý.",
                grid=(0, 1, 6, 4),
                sql="SELECT COUNT(*) AS value FROM c360.c360_change_queue;",
            ),
            color=COLOR_WARNING,
            thresholds=[
                {"color": COLOR_GOOD, "value": None},
                {"color": COLOR_WARNING, "value": 1},
                {"color": COLOR_DANGER, "value": 5000},
            ],
        ),
        configure_stat(
            clone_panel(
                p,
                106,
                new_id=412,
                title="BI mart cập nhật lần cuối",
                description="Thời điểm cập nhật KPI mart gần nhất, hiển thị theo múi giờ trình duyệt.",
                grid=(6, 1, 6, 4),
                sql="SELECT (EXTRACT(EPOCH FROM updated_at) * 1000)::double precision AS value FROM c360.bi_kpi_tong_hop WHERE id = 1;",
            ),
            unit="dateTimeAsIso",
            color=COLOR_PRIMARY,
        ),
        configure_stat(
            clone_panel(
                p,
                105,
                new_id=413,
                title="Batch thất bại trong khoảng xem",
                description="Số micro-batch có lỗi trong khoảng thời gian đang chọn.",
                grid=(12, 1, 6, 4),
                sql="""SELECT COUNT(*) AS value
FROM c360.v_bi_sync_monitoring
WHERE $__timeFilter(bat_dau) AND loi IS NOT NULL;""",
            ),
            color=COLOR_DANGER,
            thresholds=[
                {"color": COLOR_GOOD, "value": None},
                {"color": COLOR_DANGER, "value": 1},
            ],
        ),
        configure_stat(
            clone_panel(
                p,
                105,
                new_id=414,
                title="Độ lệch lần đối soát gần nhất",
                description="Tổng trị tuyệt đối chênh VSS–Mirror, Mirror–C360 và số bản ghi mồ côi.",
                grid=(18, 1, 6, 4),
                sql="""SELECT
  COALESCE(ABS(diff_vss_mirror), 0)
  + COALESCE(ABS(diff_mirror_c360), 0)
  + COALESCE(cnt_orphans, 0) AS value
FROM c360.v_bi_reconciliation_history
ORDER BY run_time DESC
LIMIT 1;""",
            ),
            color=COLOR_DANGER,
            thresholds=[
                {"color": COLOR_GOOD, "value": None},
                {"color": COLOR_DANGER, "value": 1},
            ],
        ),
        row_panel(p, 420, "Hiệu năng micro-batch", 5),
        clone_panel(
            p,
            401,
            title="Độ trễ xử lý theo batch",
            description="Thời gian xử lý của từng micro-batch trong khoảng thời gian đang chọn.",
            grid=(0, 6, 12, 8),
        ),
        clone_panel(
            p,
            402,
            title="Số bản ghi xử lý theo batch",
            description="So sánh số khóa queue, số upsert và số xóa C360 theo thời gian.",
            grid=(12, 6, 12, 8),
        ),
        row_panel(p, 430, "Nhật ký vận hành", 14),
        clone_panel(
            p,
            403,
            title="20 micro-batch gần nhất",
            description="Nhật ký gần nhất của consumer C360, gồm trạng thái và lỗi nếu có.",
            grid=(0, 15, 24, 9),
        ),
        row_panel(p, 440, "Đối soát ba tầng", 24),
        clone_panel(
            p,
            404,
            title="Lịch sử đối soát VSS – Mirror – C360",
            description="Theo dõi chênh lệch số lượng, bản ghi mồ côi, tỷ lệ sạch và thời lượng chạy.",
            grid=(0, 25, 24, 10),
        ),
    ]
    set_series_colors(
        panels[6], {"Độ trễ (ms)": COLOR_PRIMARY}, default_color=COLOR_PRIMARY
    )
    set_series_colors(
        panels[7],
        {
            "Khóa queue": COLOR_PRIMARY,
            "Upsert C360": COLOR_TEAL,
            "Xóa C360": COLOR_WARNING,
        },
    )
    for panel in panels:
        recolor_thresholds(panel)
    dashboard = base_dashboard(
        source,
        uid=MONITORING_UID,
        title="C360 Gold · Giám sát đồng bộ & Đối soát",
        description=(
            "Dashboard vận hành cho CDC queue, consumer C360, micro-batch và lịch sử đối soát VSS–Mirror–C360. "
            "Các biểu đồ thời gian tuân theo khoảng thời gian ở góc phải Grafana."
        ),
        tags=["c360", "gold", "monitoring", "cdc", "reconciliation"],
        variables=[],
        refresh="30s",
    )
    dashboard["panels"] = panels
    return dashboard


def validate(dashboards: list[dict[str, Any]]) -> None:
    expected = {PERSONAL_UID: 13, QUALITY_UID: 10, MONITORING_UID: 12}
    seen_uids: set[str] = set()
    for dashboard in dashboards:
        uid = dashboard["uid"]
        if uid in seen_uids:
            raise ValueError(f"Duplicate dashboard UID: {uid}")
        seen_uids.add(uid)
        panel_ids = [panel["id"] for panel in dashboard["panels"]]
        if len(panel_ids) != len(set(panel_ids)):
            raise ValueError(f"Duplicate panel ID in {uid}")
        if len(panel_ids) != expected[uid]:
            raise ValueError(
                f"Unexpected panel count for {uid}: {len(panel_ids)} != {expected[uid]}"
            )
        for panel in dashboard["panels"]:
            grid = panel.get("gridPos", {})
            if grid.get("x", 0) + grid.get("w", 0) > 24:
                raise ValueError(f"Panel exceeds 24-column grid in {uid}: {panel['title']}")
            for target in panel.get("targets", []):
                sql = target.get("rawSql")
                if sql and "c360.thong_tin_ca_nhan" in sql:
                    raise ValueError(
                        f"Dashboard query reads raw Gold table instead of BI mart: {uid}/{panel['title']}"
                    )


def validate_live_queries(
    base_url: str,
    username: str,
    password: str,
    dashboards: list[dict[str, Any]],
) -> int:
    """Execute panel SQL through the existing Grafana datasource in read-only mode."""
    now_ms = int(time.time() * 1000)
    from_ms = now_ms - 24 * 60 * 60 * 1000
    queries: list[dict[str, Any]] = []
    labels: dict[str, str] = {}
    counter = 0

    for dashboard in dashboards:
        for panel in dashboard["panels"]:
            for target in panel.get("targets", []):
                raw_sql = target.get("rawSql")
                if not raw_sql:
                    continue
                counter += 1
                ref_id = f"Q{counter}"
                test_sql = raw_sql.replace("$ma_tinh", "ALL")
                test_sql = test_sql.replace(
                    "$__timeFilter(bat_dau)",
                    "bat_dau BETWEEN NOW() - INTERVAL '24 hours' AND NOW()",
                )
                queries.append(
                    {
                        "refId": ref_id,
                        "datasource": copy.deepcopy(DATASOURCE),
                        "rawSql": test_sql,
                        "format": target.get("format", "table"),
                        "editorMode": "code",
                        "rawQuery": True,
                        "intervalMs": 60000,
                        "maxDataPoints": 1000,
                    }
                )
                labels[ref_id] = f"{dashboard['uid']} / {panel['title']}"

    response = request_json(
        base_url,
        username,
        password,
        "/api/ds/query",
        method="POST",
        payload={"from": str(from_ms), "to": str(now_ms), "queries": queries},
    )
    errors: list[str] = []
    results = response.get("results", {})
    for ref_id, label in labels.items():
        result = results.get(ref_id)
        if result is None:
            errors.append(f"{label}: missing datasource result")
            continue
        if result.get("error"):
            errors.append(f"{label}: {result['error']}")
        elif int(result.get("status", 200)) >= 400:
            errors.append(f"{label}: datasource status {result.get('status')}")
    if errors:
        raise RuntimeError("Live SQL validation failed:\n- " + "\n- ".join(errors))
    return counter


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="Update Grafana after generating JSON")
    args = parser.parse_args()

    base_url = os.getenv("GRAFANA_URL", "http://20.2.252.69:8088")
    username = os.getenv("GRAFANA_USER", "admin")
    password = os.getenv("GRAFANA_PASSWORD")
    if not password:
        print("ERROR: GRAFANA_PASSWORD environment variable is required", file=sys.stderr)
        return 2

    live_source_response = request_json(
        base_url, username, password, f"/api/dashboards/uid/{SOURCE_UID}"
    )
    live_source = live_source_response["dashboard"]
    folder_uid = live_source_response.get("meta", {}).get("folderUid", "")
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup_path = BACKUP_DIR / f"{SOURCE_UID}-v{live_source.get('version', 0)}-{timestamp}.json"
    if args.apply:
        write_json(backup_path, live_source_response)

    template_path: Path | None = None
    if is_complete_template(live_source):
        source = live_source
    else:
        source, template_path = load_latest_complete_template()

    dashboards = [
        build_personal(source),
        build_quality(source),
        build_monitoring(source),
    ]

    current_by_uid: dict[str, dict[str, Any]] = {}
    for dashboard in dashboards:
        uid = dashboard["uid"]
        current_response = request_json(
            base_url,
            username,
            password,
            f"/api/dashboards/uid/{uid}",
            not_found_ok=True,
        )
        if not current_response:
            continue
        current = current_response["dashboard"]
        current_by_uid[uid] = current_response
        dashboard["id"] = current.get("id")
        dashboard["version"] = current.get("version", 0)
        if args.apply and uid != SOURCE_UID:
            target_backup = (
                BACKUP_DIR / f"{uid}-v{current.get('version', 0)}-{timestamp}.json"
            )
            write_json(target_backup, current_response)

    validate(dashboards)
    validated_query_count = validate_live_queries(
        base_url, username, password, dashboards
    )

    for dashboard in dashboards:
        write_json(GENERATED_DIR / f"{dashboard['uid']}.json", dashboard)

    print(
        f"Live source: {live_source['title']} "
        f"(uid={live_source['uid']}, version={live_source.get('version')})"
    )
    if template_path is not None:
        print(f"Template: {template_path}")
    if args.apply:
        print(f"Backup: {backup_path}")
    for dashboard in dashboards:
        print(
            f"Prepared: {dashboard['title']} "
            f"(uid={dashboard['uid']}, panels={len(dashboard['panels'])})"
        )
    print(f"Validated: {validated_query_count} panel queries through Grafana datasource")

    if not args.apply:
        print("DRY RUN: generated files only; Grafana was not changed.")
        return 0

    for dashboard in dashboards:
        response = request_json(
            base_url,
            username,
            password,
            "/api/dashboards/db",
            method="POST",
            payload={
                "dashboard": dashboard,
                "folderUid": folder_uid,
                "message": "Tách dashboard C360 theo chức năng và chuẩn hóa visualization",
                "overwrite": True,
            },
        )
        print(
            f"Applied: uid={response.get('uid')} status={response.get('status')} "
            f"version={response.get('version')} url={response.get('url')}"
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
