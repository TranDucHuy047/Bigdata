"""
train_model.py — Huấn luyện mô hình Hybrid (Logistic Regression + Gradient Boosted Decision Trees)
kết hợp Probability Calibration (Platt Scaling), Time-Series Cross-Validation,
Feature Drift PSI (xử lý giá trị ngoài biên), Lakehouse Loader (Parquet/JSONL) từ dữ liệu thật REES46
và tính động toàn bộ chỉ số đánh giá (Waste Rate Rule vs ML, Semi-Synthetic A/B Test).
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import glob
import json
import math
import os
import sys
import time
from typing import Dict, List, Optional, Sequence, Tuple
import numpy as np

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from feature_engineering import (
    FEATURE_NAMES,
    N_FEATURES,
    EventRecord,
    SessionRecord,
    features_from_state,
    session_snapshots,
)

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.model_selection import TimeSeriesSplit
from sklearn.metrics import (
    roc_curve,
    auc as sk_auc,
    average_precision_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    f1_score,
    brier_score_loss,
)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MODELS_DIR = os.path.join(ROOT, "models")
METRICS_DIR = os.path.join(ROOT, "tools", "metrics")
MLFLOW_DIR = os.path.join(ROOT, "runtime", "mlflow_registry")
DEFAULT_LAKEHOUSE_BRONZE_DIR = os.path.join(ROOT, "runtime", "lakehouse", "bronze_events")
os.makedirs(MODELS_DIR, exist_ok=True)
os.makedirs(METRICS_DIR, exist_ok=True)
os.makedirs(MLFLOW_DIR, exist_ok=True)

DEFAULT_MARGIN = 0.25
DEFAULT_VOUCHER_COST = 50_000
DEFAULT_ML_THRESHOLD = 0.40
DEFAULT_RULE_IDLE_S = 15.0

SPATIAL_3D_ACTIONS = {
    "3d_rotate",
    "3d_zoom_in",
    "3d_hotspot_click",
    "rgb_customizer_toggle",
    "switch_sound_test",
    "keycap_color_change",
}
IMPORTANT_DRIFT_FEATURES = [
    "cart_value_log",
    "idle_s",
    "remove_ratio",
    "n_view_after_add",
    "dwell_avg_s",
    "is_mobile",
    "ref_ads",
    "hist_conv_rate",
]

# Các cánh tay voucher khớp DecisionBolt.java
BANDIT_ARMS = [
    {"code": "GIAM20K", "cost_vnd": 20_000.0, "min_cart": 150_000.0, "prior_theta": 0.48},
    {"code": "GIAM50K", "cost_vnd": 50_000.0, "min_cart": 400_000.0, "prior_theta": 0.56},
    {"code": "GIAM100K", "cost_vnd": 100_000.0, "min_cart": 900_000.0, "prior_theta": 0.64},
    {"code": "GIAM200K", "cost_vnd": 200_000.0, "min_cart": 1_800_000.0, "prior_theta": 0.72},
]


def _sigmoid(z: np.ndarray) -> np.ndarray:
    z_clip = np.clip(z, -30.0, 30.0)
    return 1.0 / (1.0 + np.exp(-z_clip))


def _logit(p: np.ndarray) -> np.ndarray:
    p_clip = np.clip(p, 1e-6, 1.0 - 1e-6)
    return np.log(p_clip / (1.0 - p_clip))


def calculate_psi(expected: np.ndarray, actual: np.ndarray, num_buckets: int = 10) -> float:
    """
    Tính Population Stability Index (PSI) ổn định và xử lý các giá trị vượt ngoài biên [min, max]
    của tập huấn luyện (expected) bằng cách mở rộng hai biên thành [-inf, +inf].
    """
    exp_arr = np.asarray(expected, dtype=np.float64)
    act_arr = np.asarray(actual, dtype=np.float64)
    exp_arr = exp_arr[np.isfinite(exp_arr)]
    act_arr = act_arr[np.isfinite(act_arr)]
    if len(exp_arr) == 0 or len(act_arr) == 0:
        return 0.0

    percentiles = np.linspace(0, 100, num_buckets + 1)
    interior = np.unique(np.percentile(exp_arr, percentiles[1:-1])) if num_buckets > 1 else np.array([], dtype=np.float64)
    bins = np.concatenate(([-np.inf], interior, [np.inf]))
    if len(bins) < 3:
        mid = float(exp_arr[0])
        bins = np.array([-np.inf, mid + 1e-9, np.inf], dtype=np.float64)

    exp_counts = np.histogram(exp_arr, bins=bins)[0]
    act_counts = np.histogram(act_arr, bins=bins)[0]

    exp_pct = np.clip(exp_counts / max(1, len(exp_arr)), 1e-4, 1.0)
    act_pct = np.clip(act_counts / max(1, len(act_arr)), 1e-4, 1.0)

    psi = np.sum((act_pct - exp_pct) * np.log(act_pct / exp_pct))
    return float(psi)


def compute_feature_drift_psi(
    X_expected: np.ndarray,
    X_actual: np.ndarray,
    feature_names: List[str],
    important_features: Optional[List[str]] = None,
) -> Dict[str, object]:
    """Tính PSI cho các đặc trưng quan trọng để phát hiện Feature Drift sớm."""
    targets = important_features if important_features is not None else feature_names
    per_feature: Dict[str, float] = {}
    for idx, name in enumerate(feature_names):
        if name not in targets:
            continue
        psi_val = calculate_psi(X_expected[:, idx], X_actual[:, idx])
        per_feature[name] = round(psi_val, 4)

    max_psi = max(per_feature.values()) if per_feature else 0.0
    drifted = [k for k, v in per_feature.items() if v > 0.10]
    return {
        "per_feature_psi": per_feature,
        "max_feature_psi": round(float(max_psi), 4),
        "drifted_features": drifted,
    }


def export_gbdt_trees(gbt: GradientBoostingClassifier, max_trees: Optional[int] = None) -> list[dict]:
    """
    Xuất cấu trúc cây GBDT sang JSON để Java ScoringBolt suy luận in-process.
    Mặc định (max_trees=None) xuất toàn bộ `len(gbt.estimators_)` cây để triệt tiêu Train-Serving Skew.
    """
    trees_out = []
    total_estimators = len(gbt.estimators_)
    n_est = total_estimators if max_trees is None else min(int(max_trees), total_estimators)
    for i in range(n_est):
        tree = gbt.estimators_[i, 0].tree_
        trees_out.append({
            "feature": [int(x) if x >= 0 else -1 for x in tree.feature],
            "threshold": [round(float(x), 8) for x in tree.threshold],
            "left": [int(x) for x in tree.children_left],
            "right": [int(x) for x in tree.children_right],
            "value": [round(float(v[0][0]), 8) for v in tree.value],
        })
    return trees_out


def fit_platt_calibrator(raw_probs: np.ndarray, y_true: np.ndarray) -> Tuple[float, float]:
    """
    Hiệu chuẩn xác suất đầu ra (Platt Scaling trên miền logit) để đưa xác suất từ mô hình
    đã dùng `class_weight='balanced'` về đúng phân phối hậu nghiệm thực tế trước khi tính EV.
    """
    if len(raw_probs) < 20 or len(np.unique(y_true)) < 2:
        return 1.0, 0.0
    logits = _logit(np.asarray(raw_probs, dtype=np.float64)).reshape(-1, 1)
    cal = LogisticRegression(C=10.0, max_iter=500, random_state=42)
    cal.fit(logits, np.asarray(y_true, dtype=np.int32))
    return float(cal.coef_[0][0]), float(cal.intercept_[0])


def predict_from_artifact(model_artifact: dict, X_raw: np.ndarray) -> np.ndarray:
    """
    Hàm suy luận trên Python tái lập 100% công thức của `ScoringBolt.LoadedModel.predictProbability`
    để kiểm chứng không có sai lệch giữa offline Python và online Java Storm.
    """
    X_arr = np.asarray(X_raw, dtype=np.float64).copy()
    if X_arr.ndim == 1:
        X_arr = X_arr.reshape(1, -1)

    means = np.asarray(model_artifact["means"], dtype=np.float64)
    stds = np.asarray(model_artifact["stds"], dtype=np.float64)
    stds = np.where(stds > 1e-6, stds, 1.0)
    coef = np.asarray(model_artifact["coef"], dtype=np.float64)
    intercept = float(model_artifact.get("intercept", 0.0))

    if "feature_mins" in model_artifact and "feature_maxs" in model_artifact:
        f_mins = np.asarray(model_artifact["feature_mins"], dtype=np.float64)
        f_maxs = np.asarray(model_artifact["feature_maxs"], dtype=np.float64)
        X_arr = np.clip(X_arr, f_mins, f_maxs)

    Z = (X_arr - means) / stds
    p_linear = _sigmoid(intercept + Z @ coef)

    trees = model_artifact.get("trees", [])
    blend_w = float(model_artifact.get("tree_blend_weight", 0.45))
    if trees:
        init_lo = float(model_artifact.get("gbdt_init_log_odds", 0.0))
        lr_gbdt = float(model_artifact.get("gbdt_learning_rate", 0.12))
        tree_sum = np.full(len(Z), init_lo, dtype=np.float64)
        for t in trees:
            feat = t["feature"]
            thr = t["threshold"]
            left = t["left"]
            right = t["right"]
            val = t["value"]
            for row_idx in range(len(Z)):
                node = 0
                guard = 0
                while 0 <= node < len(feat) and guard < 64:
                    f_idx = feat[node]
                    if f_idx < 0:
                        tree_sum[row_idx] += lr_gbdt * val[node]
                        break
                    f_val = Z[row_idx, f_idx] if f_idx < Z.shape[1] else 0.0
                    node = left[node] if f_val <= thr[node] else right[node]
                    guard += 1
        p_tree = _sigmoid(tree_sum)
        p_raw = (1.0 - blend_w) * p_linear + blend_w * p_tree
    else:
        p_raw = p_linear

    cal = model_artifact.get("calibration")
    if isinstance(cal, dict) and cal.get("enabled", False):
        scale = float(cal.get("scale", 1.0))
        shift = float(cal.get("shift", 0.0))
        return _sigmoid(scale * _logit(p_raw) + shift)
    return p_raw


def compute_waste_rates(
    y_test: np.ndarray,
    p_test_serving: np.ndarray,
    idle_test: np.ndarray,
    threshold: float = DEFAULT_ML_THRESHOLD,
    rule_idle_s: float = DEFAULT_RULE_IDLE_S,
    session_ids: Optional[Sequence[str]] = None,
    ml_fire_mask: Optional[np.ndarray] = None,
) -> Dict[str, object]:
    """
    Tính tỷ lệ phát nhầm voucher (Waste Rate = 1 - Precision) cho Rule 15s và mô hình ML
    trực tiếp từ dữ liệu kiểm thử thật:
      - `waste_rate_rule`: tỷ lệ người mua tự nhiên (`y == 0`) bị Rule (`idle >= 15s`) phát nhầm
        trên tổng số lần Rule kích hoạt.
      - `waste_rate_ml`: tỷ lệ người mua tự nhiên (`y == 0`) bị mô hình ML kích hoạt nhầm
        trên tổng số lần ML kích hoạt.
    Khi truyền `session_ids`, mỗi phiên chỉ được kích hoạt tối đa 1 lần (đúng cơ chế SET NX của DecisionBolt).
    """
    y_arr = np.asarray(y_test, dtype=np.int32)
    p_arr = np.asarray(p_test_serving, dtype=np.float64)
    idle_arr = np.asarray(idle_test, dtype=np.float64)
    ml_mask = (
        np.asarray(ml_fire_mask, dtype=bool)
        if ml_fire_mask is not None
        else (p_arr >= threshold)
    )

    if len(y_arr) == 0:
        return {
            "waste_rate_ml": 0.0,
            "waste_rate_rule": 0.0,
            "rule_triggers": 0,
            "rule_false_positives": 0,
            "ml_triggers": 0,
            "ml_false_positives": 0,
            "unit": "empty",
        }

    if session_ids is not None and len(session_ids) == len(y_arr):
        sess_rule_fire: Dict[str, bool] = {}
        sess_ml_fire: Dict[str, bool] = {}
        sess_label: Dict[str, int] = {}
        for idx, sid in enumerate(session_ids):
            key = str(sid)
            if key not in sess_label:
                sess_label[key] = int(y_arr[idx])
                sess_rule_fire[key] = False
                sess_ml_fire[key] = False
            if idle_arr[idx] >= rule_idle_s:
                sess_rule_fire[key] = True
            if ml_mask[idx]:
                sess_ml_fire[key] = True

        rule_triggers = sum(1 for k, fired in sess_rule_fire.items() if fired)
        rule_fp = sum(1 for k, fired in sess_rule_fire.items() if fired and sess_label[k] == 0)
        ml_triggers = sum(1 for k, fired in sess_ml_fire.items() if fired)
        ml_fp = sum(1 for k, fired in sess_ml_fire.items() if fired and sess_label[k] == 0)
        unit = "session"
    else:
        rule_mask = idle_arr >= rule_idle_s
        rule_triggers = int(np.sum(rule_mask))
        rule_fp = int(np.sum(rule_mask & (y_arr == 0)))
        ml_triggers = int(np.sum(ml_mask))
        ml_fp = int(np.sum(ml_mask & (y_arr == 0)))
        unit = "snapshot"

    waste_rule = float(rule_fp / rule_triggers) if rule_triggers > 0 else 0.0
    waste_ml = float(ml_fp / ml_triggers) if ml_triggers > 0 else 0.0
    return {
        "waste_rate_ml": round(waste_ml, 4),
        "waste_rate_rule": round(waste_rule, 4),
        "rule_triggers": int(rule_triggers),
        "rule_false_positives": int(rule_fp),
        "ml_triggers": int(ml_triggers),
        "ml_false_positives": int(ml_fp),
        "unit": unit,
    }


def _select_best_bandit_arm_ev(p_abandon: float, cart_value: float, margin_rate: float) -> Optional[dict]:
    """Chọn cánh tay Bandit tối đa hóa Kỳ vọng Lợi ích EV > 0 trên giỏ hàng thật."""
    best_arm = None
    best_ev = 0.0
    for arm in BANDIT_ARMS:
        if cart_value < arm["min_cart"]:
            continue
        ev = p_abandon * arm["prior_theta"] * cart_value * margin_rate - arm["cost_vnd"]
        if ev > best_ev:
            best_ev = ev
            best_arm = arm
    return best_arm


def _semi_synthetic_rescue_probability(feat_row: np.ndarray, cart_value: float, voucher_cost: float) -> float:
    """
    Mô hình phản hồi bán mô phỏng (Semi-Synthetic Response Model) cho phiên bỏ giỏ (`y == 1`)
    dựa hoàn toàn trên đặc trưng thật của tập test:
      - `discount_ratio`: voucher_cost / max(1, cart_value)
      - `hist_conv_rate`: index 18 (lịch sử chuyển đổi user)
      - `is_returning`: index 14
      - `n_view_after_add`: index 7 (mức độ cân nhắc sau khi thêm giỏ)
      - `remove_ratio`: index 6 (tỷ lệ xóa bớt giỏ)
      - `cart_value_log`: index 0
    """
    discount_ratio = min(0.45, max(0.0, voucher_cost / max(1.0, cart_value)))
    remove_ratio = float(feat_row[6])
    n_view_after = min(10.0, float(feat_row[7]))
    is_returning = float(feat_row[14])
    hist_conv = float(feat_row[18])
    cart_log = float(feat_row[0])

    # Logit dựa trên mức giảm giá tương đối, ý định cân nhắc & lịch sử mua của phiên thật
    logit_rescue = (
        -1.05
        + 4.20 * discount_ratio
        + 0.90 * hist_conv
        + 0.22 * is_returning
        + 0.08 * min(5.0, n_view_after)
        - 0.65 * min(1.0, remove_ratio)
        - 0.04 * max(0.0, cart_log - 13.5)
    )
    prob = float(1.0 / (1.0 + math.exp(-max(-20.0, min(20.0, logit_rescue)))))
    return min(0.85, max(0.05, prob))


def evaluate_semi_synthetic_ab_test(
    X_test: np.ndarray,
    y_test: np.ndarray,
    p_test_serving: np.ndarray,
    cv_test: np.ndarray,
    session_ids: Optional[Sequence[str]] = None,
    threshold: float = DEFAULT_ML_THRESHOLD,
    margin_rate: float = DEFAULT_MARGIN,
    seed: int = 42,
) -> Dict[str, object]:
    """
    Đánh giá A/B Test & Bandit bán mô phỏng (Semi-Synthetic Evaluation) trực tiếp trên tập Test thật:
      - Tập phiên Test được chia thành Control (50%) và Treatment (50%) theo seed cố định
        (nếu tổng số phiên < 6 thì đánh giá đối chứng cặp trên toàn bộ phiên).
      - Nhóm Control: không phát voucher -> tỷ lệ chuyển đổi bằng đúng tỷ lệ buyer thật (`y == 0`).
      - Nhóm Treatment: nếu trong chuỗi thời gian phiên xuất hiện `p_abandon >= threshold` và tồn tại
        cánh tay Bandit cho `EV > 0`, hệ thống phát đúng 1 voucher.
          + Nếu vốn là buyer (`y == 0`): vẫn chuyển đổi và bị tính chi phí lãng phí voucher.
          + Nếu vốn là abandoner (`y == 1`): được cứu với xác suất `_semi_synthetic_rescue_probability(...)`.
    """
    X_arr = np.asarray(X_test, dtype=np.float64)
    y_arr = np.asarray(y_test, dtype=np.int32)
    p_arr = np.asarray(p_test_serving, dtype=np.float64)
    cv_arr = np.asarray(cv_test, dtype=np.float64)

    if len(y_arr) == 0:
        return {
            "cr_treatment": 0.0,
            "cr_control": 0.0,
            "uplift_pct": 0.0,
            "cost_per_incremental_vnd": 0.0,
            "n_control_sessions": 0,
            "n_treatment_sessions": 0,
            "vouchers_issued": 0,
            "method": "semi_synthetic_rees46_test",
        }

    # Gom snapshot theo từng phiên giữ nguyên thứ tự thời gian
    sess_indices: Dict[str, List[int]] = defaultdict(list)
    ordered_sids: List[str] = []
    for idx in range(len(y_arr)):
        sid = str(session_ids[idx]) if session_ids is not None else f"row_{idx}"
        if sid not in sess_indices:
            ordered_sids.append(sid)
        sess_indices[sid].append(idx)

    rng = np.random.default_rng(seed)
    n_sess = len(ordered_sids)
    paired_mode = n_sess < 6
    if paired_mode:
        ctrl_sids = ordered_sids
        treat_sids = ordered_sids
    else:
        perm = rng.permutation(n_sess)
        half = max(1, n_sess // 2)
        ctrl_sids = [ordered_sids[i] for i in perm[:half]]
        treat_sids = [ordered_sids[i] for i in perm[half:]]

    # 1) Control: không can thiệp -> chuyển đổi đúng nhãn thật (y == 0 là checkout)
    ctrl_conversions = sum(1 for sid in ctrl_sids if y_arr[sess_indices[sid][0]] == 0)
    cr_control = float(ctrl_conversions / max(1, len(ctrl_sids)))

    # 2) Treatment: mô phỏng kích hoạt DecisionBolt trên dữ liệu thật + Semi-Synthetic Response
    treat_conversions = 0
    total_voucher_cost = 0.0
    vouchers_issued = 0

    for sid in treat_sids:
        idxs = sess_indices[sid]
        true_abandon = int(y_arr[idxs[0]])

        chosen_arm = None
        chosen_row = None
        chosen_cv = 0.0
        for row_i in idxs:
            p_val = float(p_arr[row_i])
            if p_val < threshold:
                continue
            cart_val = float(cv_arr[row_i])
            arm = _select_best_bandit_arm_ev(p_val, cart_val, margin_rate)
            if arm is not None:
                chosen_arm = arm
                chosen_row = X_arr[row_i]
                chosen_cv = cart_val
                break

        if true_abandon == 0:
            # Buyer tự nhiên: luôn mua hàng; nếu bị phát nhầm voucher vẫn tốn chi phí phát hành
            treat_conversions += 1
            if chosen_arm is not None:
                vouchers_issued += 1
                total_voucher_cost += chosen_arm["cost_vnd"]
        else:
            if chosen_arm is not None and chosen_row is not None:
                vouchers_issued += 1
                p_rescue = _semi_synthetic_rescue_probability(chosen_row, chosen_cv, chosen_arm["cost_vnd"])
                if float(rng.random()) < p_rescue:
                    treat_conversions += 1
                    total_voucher_cost += chosen_arm["cost_vnd"]

    cr_treatment = float(treat_conversions / max(1, len(treat_sids)))
    uplift_pct = (cr_treatment - cr_control) * 100.0
    expected_incremental_orders = max(0.0, (cr_treatment - cr_control) * len(treat_sids))
    cost_per_inc = (
        total_voucher_cost / expected_incremental_orders
        if expected_incremental_orders > 1e-6
        else float(total_voucher_cost)
    )

    return {
        "cr_treatment": round(cr_treatment, 4),
        "cr_control": round(cr_control, 4),
        "uplift_pct": round(uplift_pct, 2),
        "cost_per_incremental_vnd": round(cost_per_inc, 1),
        "n_control_sessions": len(ctrl_sids),
        "n_treatment_sessions": len(treat_sids),
        "vouchers_issued": int(vouchers_issued),
        "method": "semi_synthetic_paired_test" if paired_mode else "semi_synthetic_split_test",
    }


def _read_raw_events_from_lakehouse(lakehouse_dir: str) -> List[dict]:
    """
    Đọc sự kiện thô từ các file Parquet hoặc JSONL ở tầng Bronze/Silver Lakehouse.
    Nếu cùng tên gốc tồn tại cả `.parquet` và `.jsonl`, ưu tiên đọc `.parquet` trước để tránh I/O dư thừa;
    vẫn đọc các `.jsonl` khác (ví dụ event live từ Web Gateway) và khử trùng lặp qua `event_id`.
    """
    if not lakehouse_dir or not os.path.isdir(lakehouse_dir):
        return []

    raw_events: List[dict] = []
    parquet_files = sorted(glob.glob(os.path.join(lakehouse_dir, "**", "*.parquet"), recursive=True))
    jsonl_files = sorted(glob.glob(os.path.join(lakehouse_dir, "**", "*.jsonl"), recursive=True))

    loaded_parquet_stems = set()
    if parquet_files:
        try:
            import pyarrow.parquet as pq
            for pf in parquet_files:
                table = pq.read_table(pf)
                raw_events.extend(table.to_pylist())
                loaded_parquet_stems.add(os.path.splitext(os.path.abspath(pf))[0])
        except Exception as exc:
            print(f"[LAKEHOUSE WARN] Không đọc được Parquet tại {lakehouse_dir}: {exc}")

    for jf in jsonl_files:
        stem = os.path.splitext(os.path.abspath(jf))[0]
        if stem in loaded_parquet_stems:
            continue
        try:
            with open(jf, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        raw_events.append(json.loads(line))
                    except Exception:
                        continue
        except Exception as exc:
            print(f"[LAKEHOUSE WARN] Không đọc được JSONL {jf}: {exc}")

    return raw_events


def load_training_samples_from_lakehouse(
    lakehouse_dir: str,
) -> Tuple[List[List[float]], List[int], List[float], List[float], List[float], List[str]]:
    """
    Chuyển đổi dữ liệu thô từ tầng Bronze/Silver Lakehouse (Parquet/JSONL) thành tập mẫu
    20 đặc trưng + nhãn bỏ giỏ + `session_ids` (khớp chuẩn `feature_engineering.py` và `FeatureSpec.java`).
    """
    raw_events = _read_raw_events_from_lakehouse(lakehouse_dir)
    if not raw_events:
        return [], [], [], [], [], []

    seen_event_ids = set()
    sessions_grouped: Dict[Tuple[str, str], List[dict]] = defaultdict(list)

    for ev in raw_events:
        if not isinstance(ev, dict):
            continue
        eid = str(ev.get("event_id") or "")
        if eid:
            if eid in seen_event_ids:
                continue
            seen_event_ids.add(eid)
        uid = str(ev.get("user_id") or "").strip()
        sid = str(ev.get("session_id") or "").strip()
        act = str(ev.get("action") or "").strip().lower()
        if not uid or not sid or not act:
            continue
        price = float(ev.get("price_vnd") or 0.0)
        if not math.isfinite(price) or price < 0:
            continue
        ts = float(ev.get("timestamp") or 0.0)
        if not math.isfinite(ts) or ts <= 0:
            continue
        dwell_ms = float(ev.get("dwell_ms") or 3500.0)
        dwell_ms = min(300_000.0, max(100.0, dwell_ms if math.isfinite(dwell_ms) else 3500.0))

        normalized_act = "view" if act in SPATIAL_3D_ACTIONS else act
        if normalized_act not in {"view", "search", "add_to_cart", "remove_cart", "checkout"}:
            continue

        sessions_grouped[(uid, sid)].append({
            "user_id": uid,
            "session_id": sid,
            "action": normalized_act,
            "product_id": str(ev.get("product_id") or ""),
            "price_vnd": int(round(price)),
            "timestamp": ts,
            "dwell_s": dwell_ms / 1000.0,
            "device": str(ev.get("device") or "desktop").lower(),
            "referrer": str(ev.get("referrer") or "direct").lower(),
            "is_returning": int(ev.get("is_returning") or 0),
            "search_query": str(ev.get("search_query") or ""),
        })

    # Sắp xếp phiên theo thời điểm bắt đầu để tích lũy hist_sessions / hist_orders không rò rỉ tương lai
    ordered_sessions = sorted(
        sessions_grouped.items(),
        key=lambda kv: min(e["timestamp"] for e in kv[1]),
    )
    user_hist = defaultdict(lambda: {"sessions": 0, "orders": 0})

    X_out: List[List[float]] = []
    y_out: List[int] = []
    idle_out: List[float] = []
    cv_out: List[float] = []
    ts_out: List[float] = []
    sids_out: List[str] = []

    for (uid, sid), evs in ordered_sessions:
        evs_sorted = sorted(evs, key=lambda x: x["timestamp"])
        t0 = evs_sorted[0]["timestamp"]
        has_cart = any(e["action"] == "add_to_cart" for e in evs_sorted)
        if not has_cart:
            user_hist[uid]["sessions"] += 1
            continue

        checked_out = any(e["action"] == "checkout" for e in evs_sorted)
        first_ev = evs_sorted[0]
        sess_rec = SessionRecord(
            user_id=uid,
            session_id=sid,
            device=first_ev["device"],
            referrer=first_ev["referrer"],
            is_returning=1 if (user_hist[uid]["sessions"] > 0 or first_ev["is_returning"] > 0) else 0,
            hist_sessions=user_hist[uid]["sessions"],
            hist_orders=user_hist[uid]["orders"],
            start_epoch=t0,
            events=[
                EventRecord(
                    action=e["action"],
                    product_id=e["product_id"],
                    price_vnd=e["price_vnd"],
                    t=max(0.0, e["timestamp"] - t0),
                    dwell_s=e["dwell_s"],
                    search_query=e["search_query"],
                )
                for e in evs_sorted
            ],
            has_cart=True,
            checked_out=checked_out,
        )

        snaps = session_snapshots(sess_rec)
        label = 0 if checked_out else 1
        session_key = f"{uid}|{sid}"
        for rel_t, state in snaps:
            X_out.append(features_from_state(state))
            y_out.append(label)
            idle_out.append(state["idle_s"])
            cv_out.append(state["cart_value"])
            ts_out.append(t0 + rel_t)
            sids_out.append(session_key)

        user_hist[uid]["sessions"] += 1
        if checked_out:
            user_hist[uid]["orders"] += 1

    return X_out, y_out, idle_out, cv_out, ts_out, sids_out


def _build_training_dataset(
    args,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, List[str], dict]:
    """Đọc tập dữ liệu thật từ Bronze/Silver Lakehouse theo thứ tự thời gian."""
    X_lh, y_lh, idle_lh, cv_lh, ts_lh, sids_lh = load_training_samples_from_lakehouse(args.lakehouse_dir)
    lakehouse_rows = len(X_lh)
    print(f"[LAKEHOUSE] Đã trích xuất {lakehouse_rows:,} mẫu snapshot từ {args.lakehouse_dir}")

    if lakehouse_rows < 20:
        raise RuntimeError(
            f"Không đủ dữ liệu có giỏ hàng tại '{args.lakehouse_dir}' (tìm thấy {lakehouse_rows} mẫu). "
            "Hãy chạy 'python ml/prepare_real_data.py --input <duong_dan_rees46.csv> --max-rows 500000' trước!"
        )

    X = np.asarray(X_lh, dtype=np.float64)
    y = np.asarray(y_lh, dtype=np.int32)
    idle_arr = np.asarray(idle_lh, dtype=np.float64)
    cv_arr = np.asarray(cv_lh, dtype=np.float64)
    ts_arr = np.asarray(ts_lh, dtype=np.float64)
    sids_arr = np.asarray(sids_lh, dtype=object)

    if len(np.unique(y)) < 2:
        raise RuntimeError(
            "Dữ liệu Lakehouse chỉ chứa 1 lớp nhãn (tất cả mua hoặc tất cả bỏ giỏ), không thể huấn luyện mô hình phân loại."
        )

    meta = {
        "data_source": "lakehouse_rees46",
        "lakehouse_dir": args.lakehouse_dir,
        "lakehouse_rows": lakehouse_rows,
        "unique_cart_sessions": len(set(sids_lh)),
        "total_rows": lakehouse_rows,
    }
    return X, y, idle_arr, cv_arr, ts_arr, sids_arr.tolist(), meta


def _split_train_test_by_session(
    X: np.ndarray,
    y: np.ndarray,
    idle_arr: np.ndarray,
    cv_arr: np.ndarray,
    ts_arr: np.ndarray,
    sids: List[str],
    train_ratio: float = 0.75,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, List[str]]:
    """
    Chia Train/Test theo thứ tự thời gian ở CẤP ĐỘ PHIÊN để tránh snapshot cùng phiên rò rỉ qua 2 tập.
    """
    session_start: Dict[str, float] = {}
    session_pos: Dict[str, List[int]] = defaultdict(list)
    for idx, sid in enumerate(sids):
        session_pos[sid].append(idx)
        t_val = float(ts_arr[idx])
        if sid not in session_start or t_val < session_start[sid]:
            session_start[sid] = t_val

    ordered_sids = sorted(session_start.keys(), key=lambda s: session_start[s])
    if len(ordered_sids) >= 4:
        split_sess = max(1, min(len(ordered_sids) - 1, int(len(ordered_sids) * train_ratio)))
        train_idx = [i for sid in ordered_sids[:split_sess] for i in session_pos[sid]]
        test_idx = [i for sid in ordered_sids[split_sess:] for i in session_pos[sid]]
        # Nếu một nửa vô tình thiếu nhãn phân biệt, lùi sang chia theo snapshot theo thứ tự thời gian
        if len(np.unique(y[train_idx])) == 2 and len(np.unique(y[test_idx])) == 2:
            # Sắp xếp nội bộ theo timestamp tăng dần
            train_idx.sort(key=lambda i: ts_arr[i])
            test_idx.sort(key=lambda i: ts_arr[i])
            return (
                X[train_idx],
                y[train_idx],
                X[test_idx],
                y[test_idx],
                idle_arr[test_idx],
                cv_arr[test_idx],
                [sids[i] for i in test_idx],
                ordered_sids[split_sess:],
            )

    order = np.argsort(ts_arr, kind="mergesort")
    split_idx = max(1, min(len(order) - 1, int(len(order) * train_ratio)))
    tr_i = order[:split_idx]
    te_i = order[split_idx:]
    test_sids = [sids[i] for i in te_i]
    return X[tr_i], y[tr_i], X[te_i], y[te_i], idle_arr[te_i], cv_arr[te_i], test_sids, list(dict.fromkeys(test_sids))


def _save_evaluation_charts(
    y_test: np.ndarray,
    p_test_serving: np.ndarray,
    idle_test: np.ndarray,
    coef: np.ndarray,
    metrics: dict,
):
    """Sinh các biểu đồ đánh giá từ kết quả thực tế trên tập kiểm thử."""
    try:
        # 1) PR Curve
        prec_ml, rec_ml, _ = precision_recall_curve(y_test, p_test_serving)
        prec_ru, rec_ru, _ = precision_recall_curve(y_test, idle_test)
        fig, ax = plt.subplots(figsize=(6.4, 4.4))
        ax.plot(rec_ml, prec_ml, label=f"Hybrid ML (PR-AUC={metrics['prauc_ml']:.4f})", linewidth=2.2, color="#7c3aed")
        ax.plot(rec_ru, prec_ru, "--", label=f"Rule Idle >= 15s (PR-AUC={metrics['prauc_rule']:.4f})", linewidth=1.8, color="#f59e0b")
        ax.set_xlabel("Recall")
        ax.set_ylabel("Precision")
        ax.set_title("Precision-Recall Curve (REES46 Lakehouse Test)")
        ax.grid(alpha=0.25)
        ax.legend(loc="lower left")
        fig.tight_layout()
        fig.savefig(os.path.join(METRICS_DIR, "model_pr_curve.png"), dpi=140)
        plt.close(fig)

        # 2) ROC Curve
        fpr_ml, tpr_ml, _ = roc_curve(y_test, p_test_serving)
        fpr_ru, tpr_ru, _ = roc_curve(y_test, idle_test)
        fig, ax = plt.subplots(figsize=(6.4, 4.4))
        ax.plot(fpr_ml, tpr_ml, label=f"Hybrid ML (ROC-AUC={metrics['rocauc_ml']:.4f})", linewidth=2.2, color="#2563eb")
        ax.plot(fpr_ru, tpr_ru, "--", label=f"Rule Idle >= 15s (ROC-AUC={metrics['rocauc_rule']:.4f})", linewidth=1.8, color="#f59e0b")
        ax.plot([0, 1], [0, 1], ":", color="#94a3b8")
        ax.set_xlabel("False Positive Rate")
        ax.set_ylabel("True Positive Rate")
        ax.set_title("ROC Curve (REES46 Lakehouse Test)")
        ax.grid(alpha=0.25)
        ax.legend(loc="lower right")
        fig.tight_layout()
        fig.savefig(os.path.join(METRICS_DIR, "model_roc_curve.png"), dpi=140)
        plt.close(fig)

        # 3) Top Feature Weights (LogReg Standardized Coef)
        top_idx = np.argsort(np.abs(coef))[::-1][:12][::-1]
        names = [FEATURE_NAMES[i] for i in top_idx]
        vals = [float(coef[i]) for i in top_idx]
        colors = ["#ef4444" if v >= 0 else "#10b981" for v in vals]
        fig, ax = plt.subplots(figsize=(6.6, 4.6))
        ax.barh(names, vals, color=colors)
        ax.axvline(0.0, color="#475569", linewidth=0.9)
        ax.set_xlabel("Standardized Weight (Red = Abandon Risk, Green = Purchase Signal)")
        ax.set_title("Top Feature Weights (Hybrid ML)")
        ax.grid(axis="x", alpha=0.25)
        fig.tight_layout()
        fig.savefig(os.path.join(METRICS_DIR, "model_features.png"), dpi=140)
        plt.close(fig)

        # 4) Waste Rate & Semi-Synthetic A/B Comparison
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(8.2, 4.0))
        ax1.bar(["Rule 15s", "Hybrid ML"], [metrics["waste_rate_rule"] * 100.0, metrics["waste_rate_ml"] * 100.0], color=["#f59e0b", "#10b981"])
        ax1.set_ylabel("Voucher Waste Rate (%)")
        ax1.set_title("Waste Rate on Organic Buyers")
        ax1.grid(axis="y", alpha=0.25)

        ab = metrics["ab_test"]
        ax2.bar(["Control", "Treatment (Bandit)"], [ab["cr_control"] * 100.0, ab["cr_treatment"] * 100.0], color=["#64748b", "#7c3aed"])
        ax2.set_ylabel("Conversion Rate (%)")
        ax2.set_title(f"Semi-Synthetic A/B (Uplift {ab['uplift_pct']:+.2f}%)")
        ax2.grid(axis="y", alpha=0.25)

        fig.tight_layout()
        fig.savefig(os.path.join(METRICS_DIR, "model_episode_compare.png"), dpi=140)
        plt.close(fig)
    except Exception as exc:
        print(f"[CHART WARN] Không thể xuất biểu đồ matplotlib: {exc}")


def train_and_export(args) -> dict:
    t0 = time.time()
    n_trees = args.n_trees if args.n_trees is not None else (16 if args.quick_retrain else 24)
    learning_rate = 0.12
    blend_weight = 0.45

    print("=" * 72)
    print(f"🚀 HUẤN LUYỆN HYBRID ML SCORING (n_trees={n_trees}, source={args.lakehouse_dir})")
    print("=" * 72)

    X, y, idle_arr, cv_arr, ts_arr, sids_list, data_meta = _build_training_dataset(args)
    X_train, y_train, X_test, y_test, idle_test, cv_test, test_snap_sids, _ = _split_train_test_by_session(
        X, y, idle_arr, cv_arr, ts_arr, sids_list, train_ratio=0.75
    )

    # 1) Time-Series Cross-Validation trên tập Train để đánh giá ổn định & thu thập Out-of-Fold probabilities cho Platt Calibration
    n_splits = min(4, max(2, len(X_train) // 30))
    tscv = TimeSeriesSplit(n_splits=n_splits)
    cv_praucs, cv_rocs = [], []
    oof_probs, oof_targets = [], []

    for tr_i, val_i in tscv.split(X_train):
        X_f_tr, y_f_tr = X_train[tr_i], y_train[tr_i]
        X_f_val, y_f_val = X_train[val_i], y_train[val_i]
        if len(np.unique(y_f_tr)) < 2 or len(np.unique(y_f_val)) < 2:
            continue

        f_mins = np.min(X_f_tr, axis=0)
        f_maxs = np.max(X_f_tr, axis=0)
        f_means = np.mean(X_f_tr, axis=0)
        f_stds = np.std(X_f_tr, axis=0)
        f_stds[f_stds <= 1e-6] = 1.0

        X_f_tr_z = (np.clip(X_f_tr, f_mins, f_maxs) - f_means) / f_stds
        X_f_val_z = (np.clip(X_f_val, f_mins, f_maxs) - f_means) / f_stds

        f_lr = LogisticRegression(max_iter=1200, class_weight="balanced", random_state=42)
        f_lr.fit(X_f_tr_z, y_f_tr)
        f_gbt = GradientBoostingClassifier(
            n_estimators=n_trees, max_depth=3, learning_rate=learning_rate, random_state=42
        )
        f_gbt.fit(X_f_tr_z, y_f_tr)

        p_val_raw = (1.0 - blend_weight) * f_lr.predict_proba(X_f_val_z)[:, 1] + blend_weight * f_gbt.predict_proba(X_f_val_z)[:, 1]
        cv_praucs.append(float(average_precision_score(y_f_val, p_val_raw)))
        cv_rocs.append(float(sk_auc(*roc_curve(y_f_val, p_val_raw)[:2])))
        oof_probs.append(p_val_raw)
        oof_targets.append(y_f_val)

    oof_p_arr = np.concatenate(oof_probs) if oof_probs else np.array([])
    oof_y_arr = np.concatenate(oof_targets) if oof_targets else np.array([])
    cal_scale, cal_shift = fit_platt_calibrator(oof_p_arr, oof_y_arr)

    # 2) Huấn luyện mô hình chính thức trên toàn bộ tập X_train
    feature_mins = np.min(X_train, axis=0)
    feature_maxs = np.max(X_train, axis=0)
    means = np.mean(X_train, axis=0)
    stds = np.std(X_train, axis=0)
    stds[stds <= 1e-6] = 1.0

    X_train_z = (np.clip(X_train, feature_mins, feature_maxs) - means) / stds
    X_test_z = (np.clip(X_test, feature_mins, feature_maxs) - means) / stds

    lr = LogisticRegression(max_iter=1200, class_weight="balanced", random_state=42)
    lr.fit(X_train_z, y_train)

    gbt = GradientBoostingClassifier(
        n_estimators=n_trees, max_depth=3, learning_rate=learning_rate, random_state=42
    )
    gbt.fit(X_train_z, y_train)

    exported_trees = export_gbdt_trees(gbt, max_trees=n_trees)
    init_log_odds = float(gbt._raw_predict_init(X_train_z[:1])[0, 0])

    ver_tag = f"hybrid-gbdt-v3-{time.strftime('%Y%m%d-%H%M%S')}"
    model_artifact = {
        "version": ver_tag,
        "algorithm": "Hybrid-GBDT-LogReg + ContextualBandit (Calibrated REES46)",
        "feature_names": FEATURE_NAMES,
        "feature_mins": [round(float(v), 6) for v in feature_mins],
        "feature_maxs": [round(float(v), 6) for v in feature_maxs],
        "means": [round(float(m), 6) for m in means],
        "stds": [round(float(s), 6) for s in stds],
        "coef": [round(float(c), 6) for c in lr.coef_[0]],
        "intercept": round(float(lr.intercept_[0]), 6),
        "threshold": DEFAULT_ML_THRESHOLD,
        "margin_rate": DEFAULT_MARGIN,
        "voucher_cost_vnd": DEFAULT_VOUCHER_COST,
        "tree_blend_weight": blend_weight,
        "gbdt_n_estimators": n_trees,
        "gbdt_init_log_odds": round(init_log_odds, 8),
        "gbdt_learning_rate": learning_rate,
        "calibration": {
            "enabled": True,
            "method": "platt_logit_scaling_tscv",
            "scale": round(float(cal_scale), 6),
            "shift": round(float(cal_shift), 6),
        },
        "trees": exported_trees,
        "trained_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }

    feature_mins_rounded = np.asarray(model_artifact["feature_mins"], dtype=np.float64)
    feature_maxs_rounded = np.asarray(model_artifact["feature_maxs"], dtype=np.float64)
    means_rounded = np.asarray(model_artifact["means"], dtype=np.float64)
    stds_rounded = np.asarray(model_artifact["stds"], dtype=np.float64)
    stds_rounded = np.where(stds_rounded > 1e-6, stds_rounded, 1.0)
    X_test_z_serving = (np.clip(X_test, feature_mins_rounded, feature_maxs_rounded) - means_rounded) / stds_rounded

    # 3) Đánh giá trực tiếp qua `predict_from_artifact` để bảo đảm khớp 100% với Java Serving
    p_uncal_test = (
        (1.0 - blend_weight) * lr.predict_proba(X_test_z_serving)[:, 1]
        + blend_weight * gbt.predict_proba(X_test_z_serving)[:, 1]
    )
    p_train_serving = predict_from_artifact(model_artifact, X_train)
    p_test_serving = predict_from_artifact(model_artifact, X_test)

    artifact_no_cal = dict(model_artifact, calibration={"enabled": False})
    p_test_artifact_raw = predict_from_artifact(artifact_no_cal, X_test)
    max_skew = float(np.max(np.abs(p_uncal_test - p_test_artifact_raw)))
    if max_skew > 1e-3:
        raise RuntimeError(f"Phát hiện Train-Serving Skew bất thường: max_diff={max_skew}")

    has_both_classes_test = len(np.unique(y_test)) >= 2
    prauc_ml = float(average_precision_score(y_test, p_test_serving)) if has_both_classes_test else 0.0
    rocauc_ml = float(sk_auc(*roc_curve(y_test, p_test_serving)[:2])) if has_both_classes_test else 0.5
    prauc_rule = float(average_precision_score(y_test, idle_test)) if has_both_classes_test else 0.0
    rocauc_rule = float(sk_auc(*roc_curve(y_test, idle_test)[:2])) if has_both_classes_test else 0.5

    brier_uncal = float(brier_score_loss(y_test, p_uncal_test))
    brier_cal = float(brier_score_loss(y_test, p_test_serving))

    y_pred_cls = (p_test_serving >= DEFAULT_ML_THRESHOLD).astype(np.int32)
    acc_cls = float(np.mean(y_pred_cls == y_test))
    prec_cls = float(precision_score(y_test, y_pred_cls, zero_division=0))
    rec_cls = float(recall_score(y_test, y_pred_cls, zero_division=0))
    f1_cls = float(f1_score(y_test, y_pred_cls, zero_division=0))

    psi_score = calculate_psi(p_train_serving, p_test_serving)
    feature_drift = compute_feature_drift_psi(X_train, X_test, FEATURE_NAMES, IMPORTANT_DRIFT_FEATURES)

    # 4) Tính ĐỘNG Waste Rate (Rule 15s vs ML tại snapshot kích hoạt) & Semi-Synthetic A/B Test trực tiếp trên tập Test thật
    waste_stats = compute_waste_rates(
        y_test=y_test,
        p_test_serving=p_test_serving,
        idle_test=idle_test,
        threshold=DEFAULT_ML_THRESHOLD,
        rule_idle_s=DEFAULT_RULE_IDLE_S,
        session_ids=test_snap_sids,
    )
    ab_test_stats = evaluate_semi_synthetic_ab_test(
        X_test=X_test,
        y_test=y_test,
        p_test_serving=p_test_serving,
        cv_test=cv_test,
        session_ids=test_snap_sids,
        threshold=DEFAULT_ML_THRESHOLD,
        margin_rate=DEFAULT_MARGIN,
        seed=42,
    )

    model_artifact["metrics"] = {
        "prauc_ml": round(prauc_ml, 4),
        "rocauc_ml": round(rocauc_ml, 4),
        "prauc_rule": round(prauc_rule, 4),
        "rocauc_rule": round(rocauc_rule, 4),
        "accuracy": round(acc_cls, 4),
        "precision": round(prec_cls, 4),
        "recall": round(rec_cls, 4),
        "f1_score": round(f1_cls, 4),
        "brier_uncalibrated": round(brier_uncal, 5),
        "brier_calibrated": round(brier_cal, 5),
        "train_serving_max_skew": round(max_skew, 7),
        "cv_metrics": {
            "n_splits": n_splits,
            "mean_prauc": round(float(np.mean(cv_praucs)) if cv_praucs else prauc_ml, 4),
            "mean_rocauc": round(float(np.mean(cv_rocs)) if cv_rocs else rocauc_ml, 4),
        },
        "psi_drift": round(psi_score, 4),
        "feature_drift": feature_drift,
        "data_meta": {
            **data_meta,
            "train_rows": int(len(X_train)),
            "test_rows": int(len(X_test)),
        },
        "waste_rate_ml": waste_stats["waste_rate_ml"],
        "waste_rate_rule": waste_stats["waste_rate_rule"],
        "waste_details": waste_stats,
        "ab_test": ab_test_stats,
    }

    if not getattr(args, "skip_plots", False) and has_both_classes_test:
        _save_evaluation_charts(y_test, p_test_serving, idle_test, lr.coef_[0], model_artifact["metrics"])

    # Ghi nguyên tử để ScoringBolt Hot-Reload không bao giờ đọc phải file JSON cắt cụt
    model_path = os.path.join(MODELS_DIR, "scoring_model.json")
    tmp_model_path = model_path + ".tmp"
    with open(tmp_model_path, "w", encoding="utf-8") as f:
        json.dump(model_artifact, f, ensure_ascii=False, indent=2)
    os.replace(tmp_model_path, model_path)

    metrics_path = os.path.join(METRICS_DIR, "model_metrics.json")
    tmp_metrics_path = metrics_path + ".tmp"
    with open(tmp_metrics_path, "w", encoding="utf-8") as f:
        json.dump(model_artifact["metrics"], f, ensure_ascii=False, indent=2)
    os.replace(tmp_metrics_path, metrics_path)

    register_mlflow_run(model_artifact, args.reason)
    print(
        f"✅ Đã xuất Hybrid Model ({len(exported_trees)}/{n_trees} GBDT trees, skew={max_skew:.2e}, "
        f"PR-AUC={prauc_ml:.4f}, Waste Rule={waste_stats['waste_rate_rule']:.2%} -> ML={waste_stats['waste_rate_ml']:.2%}, "
        f"AB Uplift={ab_test_stats['uplift_pct']:+.2f}%) -> {model_path} ({time.time() - t0:.2f}s)"
    )
    return model_artifact


def register_mlflow_run(model_artifact: dict, trigger_reason: str):
    reg_path = os.path.join(MLFLOW_DIR, "registry.json")
    history = []
    if os.path.exists(reg_path):
        try:
            with open(reg_path, "r", encoding="utf-8") as f:
                history = json.load(f)
        except Exception:
            history = []

    run_entry = {
        "run_id": f"run_{int(time.time())}",
        "version": model_artifact["version"],
        "algorithm": model_artifact["algorithm"],
        "trigger_reason": trigger_reason,
        "prauc_ml": model_artifact["metrics"]["prauc_ml"],
        "rocauc_ml": model_artifact["metrics"]["rocauc_ml"],
        "waste_rate_ml": model_artifact["metrics"]["waste_rate_ml"],
        "waste_rate_rule": model_artifact["metrics"]["waste_rate_rule"],
        "ab_uplift_pct": model_artifact["metrics"]["ab_test"]["uplift_pct"],
        "psi_drift": model_artifact["metrics"]["psi_drift"],
        "max_feature_psi": model_artifact["metrics"]["feature_drift"]["max_feature_psi"],
        "trees_count": len(model_artifact.get("trees", [])),
        "calibrated": bool(model_artifact.get("calibration", {}).get("enabled", False)),
        "stage": "Production",
        "registered_at": model_artifact["trained_at"],
    }
    history.insert(0, run_entry)
    history = history[:25]
    with open(reg_path, "w", encoding="utf-8") as f:
        json.dump(history, f, ensure_ascii=False, indent=2)


def main():
    parser = argparse.ArgumentParser(
        description="Huấn luyện Hybrid GBDT + LogReg từ dữ liệu thật trong Bronze Lakehouse."
    )
    parser.add_argument("--quick-retrain", action="store_true", help="Huấn luyện nhanh khi phát hiện Data Drift PSI > 0.10")
    parser.add_argument("--reason", type=str, default="scheduled_training", help="Lý do kích hoạt huấn luyện")
    parser.add_argument("--n-trees", type=int, default=None, help="Số cây GBDT huấn luyện và xuất đồng bộ")
    parser.add_argument(
        "--data-source",
        choices=["lakehouse"],
        default="lakehouse",
        help="Nguồn dữ liệu huấn luyện (mặc định đọc trực tiếp từ Bronze Lakehouse dữ liệu thật)",
    )
    parser.add_argument(
        "--lakehouse-dir",
        type=str,
        default=DEFAULT_LAKEHOUSE_BRONZE_DIR,
        help="Thư mục Lakehouse Bronze/Silver chứa file *.parquet hoặc *.jsonl",
    )
    parser.add_argument("--skip-plots", action="store_true", help="Bỏ qua bước vẽ biểu đồ PNG")
    args = parser.parse_args()
    train_and_export(args)


if __name__ == "__main__":
    main()
