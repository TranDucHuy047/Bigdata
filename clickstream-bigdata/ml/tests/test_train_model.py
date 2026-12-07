import json
import os
import sys
import numpy as np
import pytest

ML_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ML_DIR not in sys.path:
    sys.path.insert(0, ML_DIR)

import train_model
from session_sim import FEATURE_NAMES, N_FEATURES
from sklearn.ensemble import GradientBoostingClassifier


def test_calculate_psi_handles_identical_drifted_and_out_of_bounds():
    rng = np.random.default_rng(42)
    expected = rng.normal(loc=10.0, scale=2.0, size=1000)

    # Phân phối giống nhau -> PSI rất nhỏ
    same = rng.normal(loc=10.0, scale=2.0, size=1000)
    assert train_model.calculate_psi(expected, same) < 0.05

    # Phân phối bị dịch chuyển -> PSI > 0.10
    shifted = rng.normal(loc=14.0, scale=2.0, size=1000)
    assert train_model.calculate_psi(expected, shifted) > 0.10

    # Toàn bộ giá trị vượt hẳn ra ngoài [min(expected), max(expected)]
    # Phải được tính vào bin biên thay vì bị rơi ra khỏi histogram và trả về 0
    extreme_actual = np.full(200, 1e6, dtype=np.float64)
    extreme_psi = train_model.calculate_psi(expected, extreme_actual)
    assert extreme_psi > 1.0

    # Dữ liệu nhị phân / hằng số
    binary_exp = np.array([0, 0, 0, 1, 1] * 100, dtype=np.float64)
    binary_act = np.array([0, 1, 1, 1, 1] * 100, dtype=np.float64)
    assert train_model.calculate_psi(binary_exp, binary_act) > 0.10


def test_compute_feature_drift_psi_reports_drifted_features():
    rng = np.random.default_rng(7)
    X_exp = rng.normal(size=(400, N_FEATURES))
    X_act = rng.normal(size=(400, N_FEATURES))
    idx_idle = FEATURE_NAMES.index("idle_s")
    X_act[:, idx_idle] = X_act[:, idx_idle] + 3.5

    report = train_model.compute_feature_drift_psi(X_exp, X_act, FEATURE_NAMES, ["idle_s", "cart_value_log"])
    assert "idle_s" in report["drifted_features"]
    assert report["per_feature_psi"]["idle_s"] > 0.10
    assert report["max_feature_psi"] == report["per_feature_psi"]["idle_s"]


def test_export_gbdt_trees_exports_exact_n_estimators_and_matches_prediction():
    rng = np.random.default_rng(123)
    X = rng.normal(size=(300, N_FEATURES))
    y = ((X[:, 0] + 0.8 * X[:, 8] - 0.5 * X[:, 18]) > 0.2).astype(int)

    n_trees = 18
    gbt = GradientBoostingClassifier(n_estimators=n_trees, max_depth=3, learning_rate=0.12, random_state=42)
    gbt.fit(X, y)

    trees = train_model.export_gbdt_trees(gbt)
    assert len(trees) == n_trees  # Không bị cắt cứng về 12 cây

    artifact = {
        "feature_names": FEATURE_NAMES,
        "feature_mins": np.min(X, axis=0).tolist(),
        "feature_maxs": np.max(X, axis=0).tolist(),
        "means": np.zeros(N_FEATURES).tolist(),
        "stds": np.ones(N_FEATURES).tolist(),
        "coef": np.zeros(N_FEATURES).tolist(),
        "intercept": 0.0,
        "tree_blend_weight": 1.0,
        "gbdt_init_log_odds": float(gbt._raw_predict_init(X[:1])[0, 0]),
        "gbdt_learning_rate": 0.12,
        "calibration": {"enabled": False},
        "trees": trees,
    }
    p_art = train_model.predict_from_artifact(artifact, X)
    p_sk = gbt.predict_proba(X)[:, 1]
    assert np.max(np.abs(p_art - p_sk)) < 1e-6


def test_load_training_samples_from_lakehouse_jsonl_and_parquet(tmp_path):
    events = [
        {"event_id": "e1", "user_id": "u_1", "session_id": "s_1", "action": "view", "product_id": "p1", "price_vnd": 1200000, "timestamp": 1700000000, "dwell_ms": 4000, "device": "desktop", "referrer": "direct", "is_returning": 0},
        {"event_id": "e2", "user_id": "u_1", "session_id": "s_1", "action": "add_to_cart", "product_id": "p1", "price_vnd": 1200000, "timestamp": 1700000010, "dwell_ms": 3000, "device": "desktop", "referrer": "direct", "is_returning": 0},
        {"event_id": "e2", "user_id": "u_1", "session_id": "s_1", "action": "add_to_cart", "product_id": "p1", "price_vnd": 1200000, "timestamp": 1700000010, "dwell_ms": 3000, "device": "desktop", "referrer": "direct", "is_returning": 0},  # duplicate
        {"event_id": "e3", "user_id": "u_2", "session_id": "s_2", "action": "add_to_cart", "product_id": "p2", "price_vnd": 2500000, "timestamp": 1700000020, "dwell_ms": 5000, "device": "mobile", "referrer": "ads", "is_returning": 1},
        {"event_id": "e4", "user_id": "u_2", "session_id": "s_2", "action": "checkout", "product_id": "p2", "price_vnd": 2500000, "timestamp": 1700000035, "dwell_ms": 2000, "device": "mobile", "referrer": "ads", "is_returning": 1},
    ]

    jsonl_dir = tmp_path / "jsonl_src"
    jsonl_dir.mkdir()
    with open(jsonl_dir / "part_0.jsonl", "w", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")

    X_j, y_j, _, _, _ = train_model.load_training_samples_from_lakehouse(str(jsonl_dir))
    assert len(X_j) > 0
    assert len(X_j[0]) == N_FEATURES
    assert 0 in y_j and 1 in y_j  # u_1 bỏ giỏ (1), u_2 checkout (0)

    # Kiểm tra đọc định dạng Parquet
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq_dir = tmp_path / "parquet_src"
    pq_dir.mkdir()
    table = pa.Table.from_pylist(events)
    pq.write_table(table, pq_dir / "bronze.parquet")

    X_p, y_p, _, _, _ = train_model.load_training_samples_from_lakehouse(str(pq_dir))
    assert len(X_p) == len(X_j)
    assert y_p == y_j
