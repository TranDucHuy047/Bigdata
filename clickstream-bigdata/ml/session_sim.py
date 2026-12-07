"""
session_sim.py — Bộ mô phỏng phiên mua sắm + định nghĩa đặc trưng DÙNG CHUNG cho:
  1) Huấn luyện offline           (ml/train_model.py, ml/train_spark.py)
  2) Sinh sự kiện thời gian thực  (data-generator/simulator_v2.py → Kafka)
  3) Đặc tả đặc trưng mà Java FeatureBolt/ScoringBolt phải tái lập Y HỆT
     (xem FeatureSpec.java — thứ tự & công thức phải khớp FEATURE_NAMES bên dưới).

Mô hình sinh dữ liệu (generative model) — mỗi phiên thuộc 1 LỚP ẨN:
  - buyer     : vào để mua; thêm giỏ rồi thanh toán, nhưng có thể "nghĩ lâu" (đuôi dài)
  - browser   : xem nhiều, so sánh, đôi khi thêm giỏ; phần lớn rời đi
  - abandoner : nhồi giỏ (thường giá trị cao) rồi rời đi; hiếm khi thanh toán

Các lớp CHỒNG LẤN có chủ đích về thời gian im lặng (think-time): người mua do dự
có thể im lặng lâu hơn người bỏ giỏ → luật "quá N giây là phát voucher" không thể
tách tốt; mô hình phải dùng đa tín hiệu (giá trị giỏ, remove, xem tiếp sau khi thêm,
thiết bị, nguồn truy cập, giờ trong ngày, lịch sử chuyển đổi của user...).

Phản ứng với voucher (dùng cho A/B offline và vòng lặp kín khi demo live):
  - buyer      : vốn đã mua → voucher là LÃNG PHÍ (vẫn bị trừ chi phí khi dùng mã)
  - browser    : P(chuyển đổi | thấy voucher trước khi rời) = 0.20
  - abandoner  : P(chuyển đổi | thấy voucher trước khi rời) = 0.35
  Voucher đến SAU khi khách đã rời trang → không có tác dụng.

Mọi ngẫu nhiên dùng numpy Generator có seed → tái lập được.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import numpy as np

# ---------------------------------------------------------------------------
# Danh mục sản phẩm (khớp web shop + Dim_Products)
# ---------------------------------------------------------------------------
PRODUCTS: Dict[str, Tuple[str, int, str]] = {
    "prod_5501": ("Tai nghe Gaming Pro", 500_000, "audio"),
    "prod_5502": ("Chuột không dây RGB", 250_000, "mouse"),
    "prod_5503": ("Bàn phím cơ Custom", 1_200_000, "keyboard"),
    "prod_5504": ("Webcam Full HD", 350_000, "camera"),
    "prod_5505": ('Màn hình 24" 100Hz', 2_490_000, "monitor"),
    "prod_5506": ("Lót chuột XXL", 150_000, "mouse"),
    "prod_5507": ("Ghế công thái học", 3_200_000, "furniture"),
    "prod_5508": ("Micro thu âm USB", 890_000, "audio"),
}
PRODUCT_IDS = list(PRODUCTS.keys())
PRICES = np.array([PRODUCTS[p][1] for p in PRODUCT_IDS], dtype=float)

SEARCH_TERMS = {
    "audio": ["tai nghe", "tai nghe gaming", "micro thu am", "headset"],
    "mouse": ["chuot khong day", "chuot gaming", "lot chuot"],
    "keyboard": ["ban phim co", "ban phim custom", "keycap"],
    "camera": ["webcam", "webcam full hd"],
    "monitor": ["man hinh 24 inch", "man hinh 100hz", "monitor"],
    "furniture": ["ghe cong thai hoc", "ghe gaming"],
}

ACTIONS = ["view", "search", "add_to_cart", "remove_cart", "checkout"]
DEVICES = ["desktop", "mobile", "tablet"]
REFERRERS = ["organic", "ads", "email", "social", "direct"]
LATENTS = ["buyer", "browser", "abandoner"]

# Tham số hành vi theo lớp ẩn — (mean, sd) giây, sinh qua lognormal
CLASS_PARAMS = {
    "buyer": dict(
        n_views=(1, 5), n_search=(0, 2), p_add=0.95, n_items=(1, 2), price_bias=-0.2,
        gap_view=(7.0, 4.0), dwell=(14.0, 7.0),
        n_view_after=(0, 2), p_remove=0.20,
        p_checkout=0.93,
        decide_gap=(22.0, 14.0), p_long_think=0.22, long_think=(70.0, 35.0),
        leave_gap=(40.0, 25.0),
    ),
    "browser": dict(
        n_views=(3, 10), n_search=(1, 4), p_add=0.35, n_items=(1, 2), price_bias=0.0,
        gap_view=(5.0, 3.0), dwell=(8.0, 5.0),
        n_view_after=(1, 5), p_remove=0.45,
        p_checkout=0.22,
        decide_gap=(35.0, 20.0), p_long_think=0.15, long_think=(80.0, 40.0),
        leave_gap=(30.0, 22.0),
    ),
    "abandoner": dict(
        n_views=(1, 5), n_search=(0, 2), p_add=0.90, n_items=(1, 4), price_bias=0.6,
        gap_view=(6.0, 3.5), dwell=(9.0, 5.0),
        n_view_after=(0, 3), p_remove=0.30,
        p_checkout=0.06,
        decide_gap=(45.0, 25.0), p_long_think=0.10, long_think=(90.0, 40.0),
        leave_gap=(38.0, 28.0),
    ),
}

CLASS_DEVICE_P = {
    "buyer":     [0.58, 0.32, 0.10],
    "browser":   [0.45, 0.45, 0.10],
    "abandoner": [0.30, 0.62, 0.08],
}
CLASS_REF_P = {   # organic, ads, email, social, direct
    "buyer":     [0.28, 0.10, 0.27, 0.05, 0.30],
    "browser":   [0.32, 0.22, 0.10, 0.24, 0.12],
    "abandoner": [0.22, 0.38, 0.08, 0.22, 0.10],
}

VOUCHER_UPLIFT = {"buyer": 0.0, "browser": 0.20, "abandoner": 0.35}

# Phân bố giờ truy cập trong ngày (giờ địa phương VN) — đỉnh trưa và tối
HOUR_WEIGHTS = np.array([1.0, 0.6, 0.4, 0.3, 0.3, 0.4, 0.8, 1.4, 2.0, 2.4, 2.6, 2.8,
                         3.2, 2.9, 2.5, 2.4, 2.5, 2.8, 3.2, 3.8, 4.4, 4.6, 3.6, 2.0])
HOUR_WEIGHTS = HOUR_WEIGHTS / HOUR_WEIGHTS.sum()
TZ_OFFSET_S = 7 * 3600  # Asia/Ho_Chi_Minh (UTC+7, không có DST)

SESSION_TIMEOUT_S = 180.0   # im lặng quá 180s → coi phiên đã kết thúc (khớp FeatureBolt)
TICK_S = 5.0                # bước chấm điểm định kỳ khi giỏ "nguội" (offline)
MIN_IDLE_TICK_S = 3.0       # bắt đầu chấm điểm theo tick sau 3s im lặng


# ---------------------------------------------------------------------------
# Cấu trúc dữ liệu
# ---------------------------------------------------------------------------
@dataclass
class SimUser:
    user_id: str
    class_p: np.ndarray          # xác suất lớp ẩn riêng của user (đa dạng giữa user)
    main_device: str
    hist_sessions: int = 0       # lịch sử (chỉ tính phiên TRƯỚC thời điểm hiện tại)
    hist_orders: int = 0


@dataclass
class SimEvent:
    action: str
    product_id: str
    price_vnd: int
    t: float                     # giây kể từ đầu phiên
    dwell_s: float
    search_query: str = ""


@dataclass
class SimSession:
    user_id: str
    session_id: str
    latent: str
    device: str
    referrer: str
    is_returning: int
    hist_sessions: int
    hist_orders: int
    start_epoch: float
    events: List[SimEvent] = field(default_factory=list)
    has_cart: bool = False
    checked_out: bool = False     # kết cục KHÔNG có voucher (ground truth)
    t_checkout: Optional[float] = None
    t_leave: Optional[float] = None   # thời điểm rời trang (nếu bỏ giỏ)
    cart_value_end: int = 0

    @property
    def t_end(self) -> float:
        """Thời điểm khách còn trên trang cuối cùng (checkout hoặc rời)."""
        if self.checked_out and self.t_checkout is not None:
            return self.t_checkout
        return self.t_leave if self.t_leave is not None else (self.events[-1].t if self.events else 0.0)


# ---------------------------------------------------------------------------
# Sinh dữ liệu
# ---------------------------------------------------------------------------
def _lognormal(rng: np.random.Generator, mean: float, sd: float, lo: float, hi: float) -> float:
    mean = max(mean, 0.3)
    mu = math.log(mean ** 2 / math.sqrt(sd ** 2 + mean ** 2))
    sigma = math.sqrt(math.log(1 + (sd ** 2) / (mean ** 2)))
    return float(min(max(rng.lognormal(mu, sigma), lo), hi))


def make_user_pool(rng: np.random.Generator, n_users: int, start_id: int = 1000) -> List[SimUser]:
    """User có 'tính cách' riêng: Dirichlet quanh prior lớp ẩn → lịch sử chuyển đổi có tín hiệu."""
    users = []
    archetypes = [np.array([0.62, 0.28, 0.10]),   # khách trung thành
                  np.array([0.22, 0.58, 0.20]),   # khách dạo xem
                  np.array([0.14, 0.38, 0.48])]   # khách hay bỏ giỏ
    arch_p = [0.30, 0.48, 0.22]
    for i in range(n_users):
        a = archetypes[rng.choice(3, p=arch_p)]
        cp = rng.dirichlet(a * 12.0)
        dev = str(rng.choice(DEVICES, p=[0.48, 0.44, 0.08]))
        users.append(SimUser(f"usr_{start_id + i}", cp, dev))
    return users


def simulate_session(rng: np.random.Generator, user: SimUser, session_idx: int,
                     start_epoch: float, drift: bool = False,
                     force_latent: Optional[str] = None) -> SimSession:
    """Sinh MỘT phiên hoàn chỉnh (chưa có voucher). drift=True mô phỏng chiến dịch quảng cáo
    tuần 4: tăng tỷ trọng mobile + ads (dùng để kiểm tra phát hiện trôi dữ liệu)."""
    local_hour = ((start_epoch + TZ_OFFSET_S) % 86400) / 3600.0
    cp = user.class_p.copy()
    if local_hour >= 23 or local_hour < 5:        # khuya: dễ bỏ giỏ hơn
        cp = cp * np.array([0.8, 1.0, 1.5])
    if drift:
        cp = cp * np.array([0.9, 1.05, 1.15])
    cp = cp / cp.sum()
    latent = force_latent or str(rng.choice(LATENTS, p=cp))
    P = CLASS_PARAMS[latent]

    dev_p = np.array(CLASS_DEVICE_P[latent], dtype=float)
    dev_p[DEVICES.index(user.main_device)] += 0.6
    if drift:
        dev_p[1] += 0.5
    dev_p /= dev_p.sum()
    device = str(rng.choice(DEVICES, p=dev_p))
    ref_p = np.array(CLASS_REF_P[latent], dtype=float)
    if drift:
        ref_p[1] += 0.25
    ref_p /= ref_p.sum()
    referrer = str(rng.choice(REFERRERS, p=ref_p))

    sid = f"sess_{session_idx:07d}_{int(rng.integers(0, 0xFFFF)):04x}"
    sess = SimSession(user.user_id, sid, latent, device, referrer,
                      int(user.hist_sessions > 0), user.hist_sessions, user.hist_orders, start_epoch)

    t = 0.0
    # chọn sản phẩm theo độ lệch giá của lớp (abandoner thích món đắt)
    w = np.exp(P["price_bias"] * (np.log(PRICES) - np.log(PRICES).mean()))
    w = w / w.sum()

    # 1) Tìm kiếm + xem
    n_views = int(rng.integers(P["n_views"][0], P["n_views"][1] + 1))
    n_search = int(rng.integers(P["n_search"][0], P["n_search"][1] + 1))
    viewed: List[str] = []
    steps = ["view"] * n_views + ["search"] * n_search
    rng.shuffle(steps)
    if steps and steps[0] != "search" and n_search > 0 and rng.random() < 0.5:
        steps.remove("search"); steps.insert(0, "search")
    for st in steps:
        if st == "search":
            pid = str(rng.choice(PRODUCT_IDS, p=w))
            q = str(rng.choice(SEARCH_TERMS[PRODUCTS[pid][2]]))
            sess.events.append(SimEvent("search", "", 0, t, _lognormal(rng, 4.0, 2.0, 1.0, 30.0), q))
            t += _lognormal(rng, 3.0, 2.0, 0.5, 20.0)
        else:
            pid = str(rng.choice(PRODUCT_IDS, p=w))
            viewed.append(pid)
            dw = _lognormal(rng, P["dwell"][0], P["dwell"][1], 1.0, 120.0)
            sess.events.append(SimEvent("view", pid, PRODUCTS[pid][1], t, dw))
            t += dw + _lognormal(rng, P["gap_view"][0] * 0.4, P["gap_view"][1] * 0.4, 0.3, 30.0)

    if not viewed:
        pid = str(rng.choice(PRODUCT_IDS, p=w))
        viewed.append(pid)
        dw = _lognormal(rng, P["dwell"][0], P["dwell"][1], 1.0, 120.0)
        sess.events.append(SimEvent("view", pid, PRODUCTS[pid][1], t, dw))
        t += dw

    # 2) Thêm giỏ?
    if rng.random() >= P["p_add"]:
        sess.t_leave = t + _lognormal(rng, 10.0, 8.0, 1.0, 60.0)
        return sess
    sess.has_cart = True
    cart: Dict[str, int] = {}
    n_items = int(rng.integers(P["n_items"][0], P["n_items"][1] + 1))
    uniq_viewed = list(dict.fromkeys(viewed))
    picks = list(rng.choice(uniq_viewed, size=min(n_items, len(uniq_viewed)), replace=False))
    while len(picks) < n_items:  # thêm món chưa xem (mua kèm)
        picks.append(str(rng.choice(PRODUCT_IDS, p=w)))
    for pid in picks:
        if pid in cart:
            continue
        dw = _lognormal(rng, 3.0, 2.0, 0.5, 30.0)
        sess.events.append(SimEvent("add_to_cart", pid, PRODUCTS[pid][1], t, dw))
        cart[pid] = PRODUCTS[pid][1]
        t += dw + _lognormal(rng, 4.0, 3.0, 0.5, 30.0)

    # 3) Xem tiếp sau khi thêm giỏ (so sánh giá/sản phẩm khác)
    for _ in range(int(rng.integers(P["n_view_after"][0], P["n_view_after"][1] + 1))):
        pid = str(rng.choice(PRODUCT_IDS, p=w))
        dw = _lognormal(rng, P["dwell"][0], P["dwell"][1], 1.0, 120.0)
        sess.events.append(SimEvent("view", pid, PRODUCTS[pid][1], t, dw))
        t += dw + _lognormal(rng, 2.0, 1.5, 0.3, 15.0)

    # 4) Xóa bớt
    if rng.random() < P["p_remove"] and len(cart) >= 1:
        pid = str(rng.choice(list(cart.keys())))
        if len(cart) > 1 or rng.random() < 0.3:
            sess.events.append(SimEvent("remove_cart", pid, PRODUCTS[pid][1], t, 2.0))
            cart.pop(pid, None)
            t += _lognormal(rng, 4.0, 3.0, 0.5, 30.0)

    sess.cart_value_end = int(sum(cart.values()))
    if not cart:
        sess.has_cart = True
        sess.t_leave = t + _lognormal(rng, 10.0, 8.0, 1.0, 60.0)
        return sess

    # 5) Kết cục (KHÔNG voucher)
    if rng.random() < P["p_checkout"]:
        if rng.random() < P["p_long_think"]:
            gap = _lognormal(rng, P["long_think"][0], P["long_think"][1], 20.0, 170.0)
        else:
            gap = _lognormal(rng, P["decide_gap"][0], P["decide_gap"][1], 2.0, 170.0)
        t += gap
        pid = next(iter(cart))
        sess.events.append(SimEvent("checkout", pid, PRODUCTS[pid][1], t, 3.0))
        sess.checked_out = True
        sess.t_checkout = t
    else:
        sess.t_leave = t + _lognormal(rng, P["leave_gap"][0], P["leave_gap"][1], 3.0, 170.0)
    return sess


def voucher_outcome(sess: SimSession, t_voucher: Optional[float], u: float) -> Tuple[bool, bool, bool]:
    """Kết cục khi có voucher tại t_voucher (giây trong phiên). u ~ U(0,1) cố định theo phiên
    để so sánh CẶP giữa các chính sách. Trả về (converted, voucher_seen, redeemed)."""
    if t_voucher is None or t_voucher >= sess.t_end:
        return sess.checked_out, False, False
    if sess.checked_out:
        return True, True, True                    # đằng nào cũng mua → lãng phí
    conv = u < VOUCHER_UPLIFT[sess.latent]
    return conv, True, conv


def simulate_history(n_users: int = 4000, days: int = 28, sessions_per_day: int = 1100,
                     seed: int = 42, start_epoch: float = 1790812800.0,
                     drift_last_week: bool = True) -> Tuple[List[SimSession], List[SimUser]]:
    """Mô phỏng nhiều tuần hoạt động của một cửa hàng; lịch sử user tích lũy theo thời gian
    (đặc trưng hist_* chỉ dùng phiên TRƯỚC đó → không rò rỉ nhãn)."""
    rng = np.random.default_rng(seed)
    users = make_user_pool(rng, n_users)
    activity = rng.pareto(1.6, n_users) + 0.2           # vài user rất năng động
    activity = activity / activity.sum()
    sessions: List[SimSession] = []
    idx = 0
    for d in range(days):
        n = int(rng.poisson(sessions_per_day))
        hours = rng.choice(24, size=n, p=HOUR_WEIGHTS)
        secs = np.sort(hours * 3600 + rng.uniform(0, 3600, size=n))
        uidx = rng.choice(n_users, size=n, p=activity)
        drift = drift_last_week and d >= days - 7
        for s, ui in zip(secs, uidx):
            idx += 1
            u = users[ui]
            ep = start_epoch + d * 86400 + s - TZ_OFFSET_S
            sess = simulate_session(rng, u, idx, ep, drift=drift)
            sessions.append(sess)
            u.hist_sessions += 1
            u.hist_orders += int(sess.checked_out)
    return sessions, users


# ---------------------------------------------------------------------------
# Đặc trưng — PHẢI KHỚP FeatureSpec.java
# ---------------------------------------------------------------------------
FEATURE_NAMES = [
    "cart_value_log",     # log1p(tổng giá trị giỏ VNĐ)
    "item_count",         # số món đang trong giỏ
    "n_add",              # số lần add_to_cart trong phiên
    "n_remove",           # số lần remove_cart
    "n_view",             # số trang sản phẩm đã xem
    "n_search",           # số lần tìm kiếm
    "remove_ratio",       # n_remove / max(1, n_add)
    "n_view_after_add",   # số lần xem SAU lần add_to_cart gần nhất (đang so sánh?)
    "idle_s",             # giây im lặng kể từ hành động cuối (cắt 600)
    "session_age_s",      # tuổi phiên (cắt 3600)
    "dwell_avg_s",        # dwell trung bình mỗi trang (giây)
    "hour_sin",           # sin(2π·giờ/24) — giờ địa phương
    "hour_cos",           # cos(2π·giờ/24)
    "is_mobile",
    "is_returning",
    "ref_ads",
    "ref_email",
    "ref_social",
    "hist_conv_rate",     # (orders+1)/(sessions+3) — lịch sử chuyển đổi đã làm trơn
    "hist_sessions_log",  # log1p(số phiên trước đó)
]
N_FEATURES = len(FEATURE_NAMES)


def features_from_state(s: dict) -> List[float]:
    """s: trạng thái thô (giống CartState trong FeatureBolt)."""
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
        math.sin(2 * math.pi * hour / 24.0),
        math.cos(2 * math.pi * hour / 24.0),
        1.0 if s["device"] == "mobile" else 0.0,
        float(s["is_returning"]),
        1.0 if s["referrer"] == "ads" else 0.0,
        1.0 if s["referrer"] == "email" else 0.0,
        1.0 if s["referrer"] == "social" else 0.0,
        (float(s["hist_orders"]) + 1.0) / (float(s["hist_sessions"]) + 3.0),
        math.log1p(float(s["hist_sessions"])),
    ]


def local_hour_of(epoch: float) -> float:
    return ((epoch + TZ_OFFSET_S) % 86400) / 3600.0


def session_snapshots(sess: SimSession, tick_s: float = TICK_S, max_idle: float = SESSION_TIMEOUT_S):
    """Sinh (t, state) tại: sau mỗi sự kiện khi giỏ có hàng + mỗi tick_s giây im lặng
    (từ MIN_IDLE_TICK_S) — đúng cơ chế FeatureBolt (event-driven + tick-driven).
    Trạng thái chỉ dùng dữ liệu ≤ t (không nhìn tương lai). Dừng tại checkout hoặc timeout."""
    out = []
    st = dict(cart_value=0, item_count=0, n_add=0, n_remove=0, n_view=0, n_search=0,
              n_view_after_add=0, idle_s=0.0, session_age_s=0.0, dwell_sum_s=0.0, dwell_cnt=0,
              local_hour=0.0, device=sess.device, is_returning=sess.is_returning,
              referrer=sess.referrer, hist_orders=sess.hist_orders, hist_sessions=sess.hist_sessions)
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
        # snapshot ngay sau sự kiện
        st_e = dict(st, idle_s=0.0, session_age_s=e.t,
                    local_hour=local_hour_of(sess.start_epoch + e.t))
        out.append((e.t, st_e))
        # tick khi im lặng tới sự kiện kế tiếp (hoặc tới timeout nếu là sự kiện cuối)
        nxt = evs[i + 1].t if i + 1 < len(evs) else e.t + max_idle
        if i + 1 < len(evs) and evs[i + 1].action == "checkout":
            nxt = evs[i + 1].t        # còn tick cho tới khi thanh toán
        k = MIN_IDLE_TICK_S
        while e.t + k < nxt and k <= max_idle:
            tt = e.t + k
            out.append((tt, dict(st, idle_s=k, session_age_s=tt,
                                 local_hour=local_hour_of(sess.start_epoch + tt))))
            k += tick_s
    return out