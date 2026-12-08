"""
feature_engineering.py — Chuẩn trích xuất 20 đặc trưng dùng chung (Single Source of Truth) cho:
  1) Huấn luyện offline trên dữ liệu thật từ Data Lakehouse (ml/train_model.py)
  2) Đặc tả đặc trưng mà Java FeatureBolt / ScoringBolt tái lập 1-1 trên Apache Storm
     (xem FeatureSpec.java — thứ tự và công thức phải khớp tuyệt đối FEATURE_NAMES).
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Tuple

TZ_OFFSET_S = 7 * 3600       # Asia/Ho_Chi_Minh (UTC+7, không có DST)
SESSION_TIMEOUT_S = 180.0    # Im lặng quá 180s -> coi phiên đã kết thúc (khớp FeatureBolt)
TICK_S = 5.0                 # Bước chấm điểm định kỳ khi giỏ "nguội"
MIN_IDLE_TICK_S = 3.0        # Bắt đầu chấm điểm theo tick sau 3s im lặng

# ---------------------------------------------------------------------------
# Đặc tả 20 chiều đặc trưng — PHẢI KHỚP FeatureSpec.java
# ---------------------------------------------------------------------------
FEATURE_NAMES: List[str] = [
    "cart_value_log",     # log1p(tổng giá trị giỏ VNĐ)
    "item_count",         # số món đang trong giỏ
    "n_add",              # số lần add_to_cart trong phiên
    "n_remove",           # số lần remove_cart
    "n_view",             # số trang sản phẩm đã xem
    "n_search",           # số lần tìm kiếm
    "remove_ratio",       # n_remove / max(1, n_add)
    "n_view_after_add",   # số lần xem SAU lần add_to_cart gần nhất
    "idle_s",             # giây im lặng kể từ hành động cuối (cắt 600)
    "session_age_s",      # tuổi phiên (cắt 3600)
    "dwell_avg_s",        # dwell trung bình mỗi sự kiện (giây)
    "hour_sin",           # sin(2π·giờ/24) — giờ địa phương
    "hour_cos",           # cos(2π·giờ/24) — giờ địa phương
    "is_mobile",          # 1.0 nếu device == mobile, ngược lại 0.0
    "is_returning",       # 1.0 nếu user đã từng có phiên trước đó
    "ref_ads",            # 1.0 nếu referrer == ads
    "ref_email",          # 1.0 nếu referrer == email
    "ref_social",         # 1.0 nếu referrer == social
    "hist_conv_rate",     # (hist_orders + 1) / (hist_sessions + 3) — làm trơn Laplace
    "hist_sessions_log",  # log1p(số phiên trước đó)
]
N_FEATURES: int = len(FEATURE_NAMES)


@dataclass
class EventRecord:
    action: str
    product_id: str
    price_vnd: int
    t: float
    dwell_s: float
    search_query: str = ""


@dataclass
class SessionRecord:
    user_id: str
    session_id: str
    device: str
    referrer: str
    is_returning: int
    hist_sessions: int
    hist_orders: int
    start_epoch: float
    events: List[EventRecord] = field(default_factory=list)
    has_cart: bool = False
    checked_out: bool = False


def local_hour_of(epoch: float) -> float:
    """Chuyển Unix epoch (giây) sang giờ địa phương trong ngày [0, 24)."""
    return ((epoch + TZ_OFFSET_S) % 86400) / 3600.0


def features_from_state(s: dict) -> List[float]:
    """Chuyển trạng thái giỏ hàng thô (tương ứng CartState trong FeatureBolt.java) thành vector 20 chiều."""
    n_add = float(s["n_add"])
    hour = float(s["local_hour"])
    return [
        math.log1p(max(0.0, float(s["cart_value"]))),
        float(s["item_count"]),
        n_add,
        float(s["n_remove"]),
        float(s["n_view"]),
        float(s["n_search"]),
        float(s["n_remove"]) / max(1.0, n_add),
        float(s["n_view_after_add"]),
        min(600.0, max(0.0, float(s["idle_s"]))),
        min(3600.0, max(0.0, float(s["session_age_s"]))),
        float(s["dwell_sum_s"]) / max(1, int(s["dwell_cnt"])),
        math.sin(2.0 * math.pi * hour / 24.0),
        math.cos(2.0 * math.pi * hour / 24.0),
        1.0 if s["device"] == "mobile" else 0.0,
        float(s["is_returning"]),
        1.0 if s["referrer"] == "ads" else 0.0,
        1.0 if s["referrer"] == "email" else 0.0,
        1.0 if s["referrer"] == "social" else 0.0,
        (float(s["hist_orders"]) + 1.0) / (float(s["hist_sessions"]) + 3.0),
        math.log1p(float(s["hist_sessions"])),
    ]


def session_snapshots(
    sess: SessionRecord,
    tick_s: float = TICK_S,
    max_idle: float = SESSION_TIMEOUT_S,
) -> List[Tuple[float, dict]]:
    """
    Sinh chuỗi snapshot (t, state) nhân quả cho một phiên có giỏ hàng:
      - Ngay sau mỗi sự kiện khi giỏ hàng khác rỗng.
      - Theo mỗi chu kỳ tick_s giây im lặng (bắt đầu từ MIN_IDLE_TICK_S) cho đến sự kiện kế tiếp hoặc max_idle.
    Dừng trước sự kiện checkout để tránh rò rỉ nhãn tương lai.
    """
    out: List[Tuple[float, dict]] = []
    st = {
        "cart_value": 0,
        "item_count": 0,
        "n_add": 0,
        "n_remove": 0,
        "n_view": 0,
        "n_search": 0,
        "n_view_after_add": 0,
        "idle_s": 0.0,
        "session_age_s": 0.0,
        "dwell_sum_s": 0.0,
        "dwell_cnt": 0,
        "local_hour": 0.0,
        "device": sess.device,
        "is_returning": sess.is_returning,
        "referrer": sess.referrer,
        "hist_orders": sess.hist_orders,
        "hist_sessions": sess.hist_sessions,
    }
    cart: Dict[str, int] = {}
    evs = sess.events
    for i, e in enumerate(evs):
        if e.action == "checkout":
            break
        if e.action == "view":
            st["n_view"] += 1
            st["n_view_after_add"] += 1 if st["n_add"] > 0 else 0
        elif e.action == "search":
            st["n_search"] += 1
        elif e.action == "add_to_cart":
            st["n_add"] += 1
            st["n_view_after_add"] = 0
            cart[e.product_id] = e.price_vnd
        elif e.action == "remove_cart":
            st["n_remove"] += 1
            cart.pop(e.product_id, None)

        st["dwell_sum_s"] += e.dwell_s
        st["dwell_cnt"] += 1
        st["cart_value"] = sum(cart.values())
        st["item_count"] = len(cart)

        if not cart:
            continue

        st_e = dict(
            st,
            idle_s=0.0,
            session_age_s=e.t,
            local_hour=local_hour_of(sess.start_epoch + e.t),
        )
        out.append((e.t, st_e))

        nxt = evs[i + 1].t if i + 1 < len(evs) else e.t + max_idle
        if i + 1 < len(evs) and evs[i + 1].action == "checkout":
            nxt = evs[i + 1].t

        k = MIN_IDLE_TICK_S
        while e.t + k < nxt and k <= max_idle:
            tt = e.t + k
            out.append(
                (
                    tt,
                    dict(
                        st,
                        idle_s=k,
                        session_age_s=tt,
                        local_hour=local_hour_of(sess.start_epoch + tt),
                    ),
                )
            )
            k += tick_s
    return out
