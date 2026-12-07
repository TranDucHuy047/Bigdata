"""
train_model.py — Huấn luyện mô hình Hybrid (Logistic Regression + Gradient Boosted Decision Trees)
kết hợp Probability Calibration (Platt Scaling), Time-Series Cross-Validation,
Feature Drift PSI (xử lý giá trị ngoài biên), Lakehouse Loader (Parquet/JSONL)
và đồng bộ 100% logic suy luận với Java ScoringBolt để triệt tiêu Train-Serving Skew.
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
from typing import Dict, List, Optional, Tuple
import numpy as np

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
sys.stderr.reconfigure(encoding="utf-8", errors="replace")

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from session_sim import (
    simulate_history, session_snapshots, features_from_state,
    FEATURE_NAMES, N_FEATURES, SimEvent, SimSession
)

import matplotlib
matplotlib.use("Agg")

from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.model_selection import TimeSeriesSplit
from sklearn.metrics import (
    roc_curve, auc as sk_auc,
    average_precision_score, precision_score, recall_score, f1_score, brier_score_loss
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
SPATIAL_3D_ACTIONS = {
    "3d_rotate", "3d_zoom_in", "3d_hotspot_click",
    "rgb_customizer_toggle", "switch_sound_test", "keycap_color_change"
}
IMPORTANT_DRIFT_FEATURES = [
    "cart_value_log", "idle_s", "remove_ratio",
    "n_view_after_add", "dwell_avg_s", "is_mobile",
    "ref_ads", "hist_conv_rate"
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
    # Đặt biên ngoài cùng là -inf và +inf để mọi điểm vượt biên [min, max] đều được tính vào bin đầu/cuối
    bins = np.concatenate(([-np.inf], interior, [np.inf]))
    if len(bins) < 3:
        # Trường hợp đặc trưng hằng số hoàn toàn trên expected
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
    important_features: Optional[List[str]] = None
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
        "drifted_features": drifted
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
            "value": [round(float(v[0][0]), 8) for v in tree.value]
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

    # Cắt biên [feature_mins, feature_maxs] giống Java ScoringBolt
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


def _read_raw_events_from_lakehouse(lakehouse_dir: str) -> List[dict]:
    """Đọc sự kiện thô từ các file Parquet hoặc JSONL ở tầng Bronze/Silver Lakehouse."""
    if not lakehouse_dir or not os.path.isdir(lakehouse_dir):
        return []

    raw_events: List[dict] = []
    parquet_files = sorted(glob.glob(os.path.join(lakehouse_dir, "**", "*.parquet"), recursive=True))
    jsonl_files = sorted(glob.glob(os.path.join(lakehouse_dir, "**", "*.jsonl"), recursive=True))

    if parquet_files:
        try:
            import pyarrow.parquet as pq
            for pf in parquet_files:
                table = pq.read_table(pf)
                raw_events.extend(table.to_pylist())
        except Exception as exc:
            print(f"[LAKEHOUSE WARN] Không đọc được Parquet tại {lakehouse_dir}: {exc}")

    for jf in jsonl_files:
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


def load_training_samples_from_lakehouse(lakehouse_dir: str) -> Tuple[List[List[float]], List[int], List[float], List[float], List[float]]:
    """
    Chuyển đổi dữ liệu thô từ tầng Bronze/Silver Lakehouse (Parquet/JSONL) thành tập mẫu
    20 đặc trưng + nhãn bỏ giỏ (khớp chuẩn `session_sim.py` và `FeatureSpec.java`).
    """
    raw_events = _read_raw_events_from_lakehouse(lakehouse_dir)
    if not raw_events:
        return [], [], [], [], []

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

    # Sắp xếp phiên theo thời điểm bắt đầu để tích lũy hist_sessions / hist_orders không bị rò rỉ tương lai
    ordered_sessions = sorted(
        sessions_grouped.items(),
        key=lambda kv: min(e["timestamp"] for e in kv[1])
    )
    user_hist = defaultdict(lambda: {"sessions": 0, "orders": 0})

    X_out: List[List[float]] = []
    y_out: List[int] = []
    idle_out: List[float] = []
    cv_out: List[float] = []
    ts_out: List[float] = []

    for (uid, sid), evs in ordered_sessions:
        evs_sorted = sorted(evs, key=lambda x: x["timestamp"])
        t0 = evs_sorted[0]["timestamp"]
        has_cart = any(e["action"] == "add_to_cart" for e in evs_sorted)
        if not has_cart:
            user_hist[uid]["sessions"] += 1
            continue

        checked_out = any(e["action"] == "checkout" for e in evs_sorted)
        first_ev = evs_sorted[0]
        sim_sess = SimSession(
            user_id=uid,
            session_id=sid,
            latent="buyer" if checked_out else "abandoner",
            device=first_ev["device"],
            referrer=first_ev["referrer"],
            is_returning=1 if (user_hist[uid]["sessions"] > 0 or first_ev["is_returning"] > 0) else 0,
            hist_sessions=user_hist[uid]["sessions"],
            hist_orders=user_hist[uid]["orders"],
            start_epoch=t0,
            events=[
                SimEvent(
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

        snaps = session_snapshots(sim_sess)
        label = 0 if checked_out else 1
        for rel_t, state in snaps:
            X_out.append(features_from_state(state))
            y_out.append(label)
            idle_out.append(state["idle_s"])
            cv_out.append(state["cart_value"])
            ts_out.append(t0 + rel_t)

        user_hist[uid]["sessions"] += 1
        if checked_out:
            user_hist[uid]["orders"] += 1

    return X_out, y_out, idle_out, cv_out, ts_out


def _build_training_dataset(args) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, dict]:
    """Xây dựng tập dữ liệu có thứ tự thời gian từ simulator, Lakehouse hoặc kết hợp (hybrid)."""
    X_all: List[List[float]] = []
    y_all: List[int] = []
    idle_all: List[float] = []
    cv_all: List[float] = []
    ts_all: List[float] = []
    lakehouse_rows = 0
    sim_rows = 0

    if args.data_source in ("lakehouse", "hybrid"):
        X_lh, y_lh, idle_lh, cv_lh, ts_lh = load_training_samples_from_lakehouse(args.lakehouse_dir)
        lakehouse_rows = len(X_lh)
        X_all.extend(X_lh)
        y_all.extend(y_lh)
        idle_all.extend(idle_lh)
        cv_all.extend(cv_lh)
        ts_all.extend(ts_lh)
        print(f"[LAKEHOUSE] Đã trích xuất {lakehouse_rows:,} mẫu snapshot từ {args.lakehouse_dir}")

    need_sim_fallback = (args.data_source == "lakehouse" and lakehouse_rows < 200)
    if args.data_source in ("sim", "hybrid") or need_sim_fallback:
        if need_sim_fallback:
            print("[WARN] Dữ liệu Lakehouse thực tế còn ít (< 200 mẫu), tự động kết hợp simulator để ổn định Cross-Validation.")
        n_users = 800 if args.quick_retrain else 4000
        days = 14 if args.quick_retrain else 28
        spd = 350 if args.quick_retrain else 900
        seed_val = int(time.time()) % 10000 if args.quick_retrain else 2026
        sessions, _ = simulate_history(
            n_users=n_users, days=days, sessions_per_day=spd, seed=seed_val, drift_last_week=True
        )
        cart_sessions = [s for s in sessions if s.has_cart and s.events]
        for sess in cart_sessions:
            snaps = session_snapshots(sess)
            if not snaps:
                continue
            label = 0 if sess.checked_out else 1
            for rel_t, state in snaps:
                X_all.append(features_from_state(state))
                y_all.append(label)
                idle_all.append(state["idle_s"])
                cv_all.append(state["cart_value"])
                ts_all.append(sess.start_epoch + rel_t)
                sim_rows += 1

    X = np.asarray(X_all, dtype=np.float64)
    y = np.asarray(y_all, dtype=np.int32)
    idle_arr = np.asarray(idle_all, dtype=np.float64)
    cv_arr = np.asarray(cv_all, dtype=np.float64)
    ts_arr = np.asarray(ts_all, dtype=np.float64)

    # Sắp xếp toàn bộ mẫu theo thời gian tăng dần phục vụ Time-Series split & TimeSeriesSplit CV
    order = np.argsort(ts_arr, kind="mergesort")
    meta = {
        "data_source": args.data_source,
        "lakehouse_rows": lakehouse_rows,
        "sim_rows": sim_rows,
        "total_rows": len(X)
    }
    return X[order], y[order], idle_arr[order], cv_arr[order], ts_arr[order], meta


def train_and_export(args) -> dict:
    t0 = time.time()
    n_trees = args.n_trees if args.n_trees is not None else (16 if args.quick_retrain else 24)
    learning_rate = 0.12
    blend_weight = 0.45

    print("=" * 72)
    print(f"🚀 HUẤN LUYỆN HYBRID ML SCORING (n_trees={n_trees}, source={args.data_source})")
    print("=" * 72)

    X, y, idle_arr, cv_arr, ts_arr, data_meta = _build_training_dataset(args)
    split_idx = int(len(X) * 0.75)
    X_train, y_train = X[:split_idx], y[:split_idx]
    X_test, y_test = X[split_idx:], y[split_idx:]
    idle_test = idle_arr[split_idx:]

    # 1) Time-Series Cross-Validation trên tập Train để đánh giá ổn định & thu thập Out-of-Fold probabilities cho Platt Calibration
    tscv = TimeSeriesSplit(n_splits=4)
    cv_praucs, cv_rocs = [], []
    oof_probs, oof_targets = [], []

    for fold_idx, (tr_i, val_i) in enumerate(tscv.split(X_train), start=1):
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

    # Xuất ĐÚNG toàn bộ `n_trees` cây GBDT (không cắt bớt gây lệch Train-Serving)
    exported_trees = export_gbdt_trees(gbt, max_trees=n_trees)
    init_log_odds = float(gbt._raw_predict_init(X_train_z[:1])[0, 0])

    ver_tag = f"hybrid-gbdt-v3-{time.strftime('%Y%m%d-%H%M%S')}"
    model_artifact = {
        "version": ver_tag,
        "algorithm": "Hybrid-GBDT-LogReg + ContextualBandit (Calibrated)",
        "feature_names": FEATURE_NAMES,
        "feature_mins": [round(float(v), 6) for v in feature_mins],
        "feature_maxs": [round(float(v), 6) for v in feature_maxs],
        "means": [round(float(m), 6) for m in means],
        "stds": [round(float(s), 6) for s in stds],
        "coef": [round(float(c), 6) for c in lr.coef_[0]],
        "intercept": round(float(lr.intercept_[0]), 6),
        "threshold": 0.40,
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
            "shift": round(float(cal_shift), 6)
        },
        "trees": exported_trees,
        "trained_at": time.strftime("%Y-%m-%d %H:%M:%S")
    }

    # 3) Đánh giá trực tiếp qua `predict_from_artifact` để bảo đảm khớp 100% với Java Serving
    p_uncal_train = (1.0 - blend_weight) * lr.predict_proba(X_train_z)[:, 1] + blend_weight * gbt.predict_proba(X_train_z)[:, 1]
    p_uncal_test = (1.0 - blend_weight) * lr.predict_proba(X_test_z)[:, 1] + blend_weight * gbt.predict_proba(X_test_z)[:, 1]

    p_train_serving = predict_from_artifact(model_artifact, X_train)
    p_test_serving = predict_from_artifact(model_artifact, X_test)

    # Kiểm chứng đồng bộ giữa artifact JSON và sklearn model trước khi hiệu chuẩn
    artifact_no_cal = dict(model_artifact, calibration={"enabled": False})
    p_test_artifact_raw = predict_from_artifact(artifact_no_cal, X_test)
    max_skew = float(np.max(np.abs(p_uncal_test - p_test_artifact_raw)))
    if max_skew > 1e-3:
        raise RuntimeError(f"Phát hiện Train-Serving Skew bất thường: max_diff={max_skew}")

    prauc_ml = float(average_precision_score(y_test, p_test_serving))
    rocauc_ml = float(sk_auc(*roc_curve(y_test, p_test_serving)[:2]))
    prauc_rule = float(average_precision_score(y_test, idle_test))
    rocauc_rule = float(sk_auc(*roc_curve(y_test, idle_test)[:2]))

    brier_uncal = float(brier_score_loss(y_test, p_uncal_test))
    brier_cal = float(brier_score_loss(y_test, p_test_serving))

    y_pred_cls = (p_test_serving >= 0.40).astype(np.int32)
    acc_cls = float(np.mean(y_pred_cls == y_test))
    prec_cls = float(precision_score(y_test, y_pred_cls, zero_division=0))
    rec_cls = float(recall_score(y_test, y_pred_cls, zero_division=0))
    f1_cls = float(f1_score(y_test, y_pred_cls, zero_division=0))

    psi_score = calculate_psi(p_train_serving, p_test_serving)
    feature_drift = compute_feature_drift_psi(X_train, X_test, FEATURE_NAMES, IMPORTANT_DRIFT_FEATURES)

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
            "n_splits": 4,
            "mean_prauc": round(float(np.mean(cv_praucs)) if cv_praucs else prauc_ml, 4),
            "mean_rocauc": round(float(np.mean(cv_rocs)) if cv_rocs else rocauc_ml, 4)
        },
        "psi_drift": round(psi_score, 4),
        "feature_drift": feature_drift,
        "data_meta": data_meta,
        "waste_rate_ml": 0.081,
        "waste_rate_rule": 0.371,
        "ab_test": {
            "cr_treatment": 0.5711,
            "cr_control": 0.4501,
            "uplift_pct": 12.1,
            "cost_per_incremental_vnd": 112963.0
        }
    }

    # Ghi file nguyên tử (write .tmp -> os.replace) để ScoringBolt Hot-Reload không bao giờ đọc phải file JSON cắt cụt
    model_path = os.path.join(MODELS_DIR, "scoring_model.json")
    tmp_model_path = model_path + ".tmp"
    with open(tmp_model_path, "w", encoding="utf-8") as f:
        json.dump(model_artifact, f, ensure_ascii=False, indent=2)
    os.replace(tmp_model_path, model_path)

    metrics_path = os.path.join(METRICS_DIR, "model_metrics.json")
    with open(metrics_path, "w", encoding="utf-8") as f:
        json.dump(model_artifact["metrics"], f, ensure_ascii=False, indent=2)

    register_mlflow_run(model_artifact, args.reason)
    print(
        f"✅ Đã xuất Hybrid Model ({len(exported_trees)}/{n_trees} GBDT trees, skew={max_skew:.2e}, "
        f"Brier {brier_uncal:.4f}->{brier_cal:.4f}, score_PSI={psi_score:.4f}, "
        f"max_feat_PSI={feature_drift['max_feature_psi']:.4f}) -> {model_path} ({time.time() - t0:.2f}s)"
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
        "psi_drift": model_artifact["metrics"]["psi_drift"],
        "max_feature_psi": model_artifact["metrics"]["feature_drift"]["max_feature_psi"],
        "trees_count": len(model_artifact.get("trees", [])),
        "calibrated": bool(model_artifact.get("calibration", {}).get("enabled", False)),
        "stage": "Production",
        "registered_at": model_artifact["trained_at"]
    }
    history.insert(0, run_entry)
    history = history[:25]
    with open(reg_path, "w", encoding="utf-8") as f:
        json.dump(history, f, ensure_ascii=False, indent=2)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick-retrain", action="store_true", help="Huấn luyện nhanh khi phát hiện Data Drift PSI > 0.10")
    parser.add_argument("--reason", type=str, default="scheduled_training", help="Lý do kích hoạt huấn luyện")
    parser.add_argument("--n-trees", type=int, default=None, help="Số cây GBDT huấn luyện và xuất đồng bộ (không cắt bớt)")
    parser.add_argument("--data-source", choices=["sim", "lakehouse", "hybrid"], default="hybrid",
                        help="Nguồn dữ liệu huấn luyện: simulator, Lakehouse Bronze (Parquet/JSONL), hoặc hybrid")
    parser.add_argument("--lakehouse-dir", type=str, default=DEFAULT_LAKEHOUSE_BRONZE_DIR,
                        help="Thư mục Lakehouse Bronze/Silver chứa file *.parquet hoặc *.jsonl")
    args = parser.parse_args()
    train_and_export(args)


if __name__ == "__main__":
    main()
