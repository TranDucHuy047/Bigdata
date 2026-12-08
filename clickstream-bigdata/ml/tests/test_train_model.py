import csv
import json
import os
import sys
import numpy as np
import pytest

ML_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ML_DIR not in sys.path:
    sys.path.insert(0, ML_DIR)

import prepare_real_data
import train_model
from feature_engineering import FEATURE_NAMES, N_FEATURES
from sklearn.ensemble import GradientBoostingClassifier


def test_calculate_psi_handles_identical_drifted_and_out_of_bounds():
    rng = np.random.default_rng(42)
    expected = rng.normal(loc=10.0, scale=2.0, size=1000)

    same = rng.normal(loc=10.0, scale=2.0, size=1000)
    assert train_model.calculate_psi(expected, same) < 0.05

    shifted = rng.normal(loc=14.0, scale=2.0, size=1000)
    assert train_model.calculate_psi(expected, shifted) > 0.10

    # Giá trị vượt ngoài [min(expected), max(expected)] vẫn phải tính vào bin biên
    extreme_actual = np.full(200, 1e6, dtype=np.float64)
    extreme_psi = train_model.calculate_psi(expected, extreme_actual)
    assert extreme_psi > 1.0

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
    assert len(trees) == n_trees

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
        {"event_id": "e2", "user_id": "u_1", "session_id": "s_1", "action": "add_to_cart", "product_id": "p1", "price_vnd": 1200000, "timestamp": 1700000010, "dwell_ms": 3000, "device": "desktop", "referrer": "direct", "is_returning": 0},
        {"event_id": "e3", "user_id": "u_2", "session_id": "s_2", "action": "add_to_cart", "product_id": "p2", "price_vnd": 2500000, "timestamp": 1700000020, "dwell_ms": 5000, "device": "mobile", "referrer": "ads", "is_returning": 1},
        {"event_id": "e4", "user_id": "u_2", "session_id": "s_2", "action": "checkout", "product_id": "p2", "price_vnd": 2500000, "timestamp": 1700000035, "dwell_ms": 2000, "device": "mobile", "referrer": "ads", "is_returning": 1},
    ]

    jsonl_dir = tmp_path / "jsonl_src"
    jsonl_dir.mkdir()
    with open(jsonl_dir / "part_0.jsonl", "w", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")

    X_j, y_j, _, _, _, sids_j = train_model.load_training_samples_from_lakehouse(str(jsonl_dir))
    assert len(X_j) > 0
    assert len(X_j[0]) == N_FEATURES
    assert len(sids_j) == len(X_j)
    assert 0 in y_j and 1 in y_j

    import pyarrow as pa
    import pyarrow.parquet as pq

    pq_dir = tmp_path / "parquet_src"
    pq_dir.mkdir()
    table = pa.Table.from_pylist(events)
    pq.write_table(table, pq_dir / "bronze.parquet")

    X_p, y_p, _, _, _, sids_p = train_model.load_training_samples_from_lakehouse(str(pq_dir))
    assert len(X_p) == len(X_j)
    assert y_p == y_j
    assert sids_p == sids_j


def test_prepare_real_data_rees46_pipeline(tmp_path):
    csv_path = tmp_path / "rees46_mini.csv"
    bronze_dir = tmp_path / "bronze_out"
    rows = [
        ["2019-10-01 00:00:00 UTC", "view", "1004856", "2053", "electronics.smartphone", "samsung", "100.00", "512388001", "sess_a"],
        ["2019-10-01 00:00:08 UTC", "cart", "1004856", "2053", "electronics.smartphone", "samsung", "100.00", "512388001", "sess_a"],
        ["2019-10-01 00:00:25 UTC", "purchase", "1004856", "2053", "electronics.smartphone", "samsung", "100.00", "512388001", "sess_a"],
        # Phiên 2 của cùng user -> is_returning phải = 1
        ["2019-10-02 01:00:00 UTC", "view", "1005115", "2053", "electronics.smartphone", "apple", "200.00", "512388001", "sess_b"],
        ["2019-10-02 01:00:12 UTC", "cart", "1005115", "2053", "electronics.smartphone", "apple", "200.00", "512388001", "sess_b"],
        ["2019-10-02 01:00:18 UTC", "remove_from_cart", "1005115", "2053", "electronics.smartphone", "apple", "200.00", "512388001", "sess_b"],
    ]
    with open(csv_path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["event_time", "event_type", "product_id", "category_id", "category_code", "brand", "price", "user_id", "user_session"])
        w.writerows(rows)

    summary = prepare_real_data.prepare_rees46_to_lakehouse(
        input_csv=str(csv_path),
        output_dir=str(bronze_dir),
        max_rows=500,
        usd_to_vnd=25_000.0,
        output_format="both",
    )

    assert summary["raw_rows_read"] == 6
    assert summary["exported_events"] == 6
    assert summary["webgl_3d_events"] == 0
    assert summary["cart_sessions"] == 2
    assert summary["checkout_sessions"] == 1
    assert os.path.isfile(summary["jsonl_path"])
    assert os.path.isfile(summary["parquet_path"])

    with open(summary["jsonl_path"], "r", encoding="utf-8") as f:
        exported = [json.loads(line) for line in f if line.strip()]

    assert len(exported) == 6
    required_13 = {
        "event_id", "user_id", "session_id", "action", "product_id",
        "price_vnd", "quantity", "timestamp", "device", "referrer",
        "dwell_ms", "is_returning", "search_query",
    }
    for rec in exported:
        assert required_13.issubset(rec.keys())
        assert not rec["action"].startswith("3d_")
        assert rec["search_query"] == ""

    assert [r["action"] for r in exported] == [
        "view", "add_to_cart", "checkout", "view", "add_to_cart", "remove_cart"
    ]
    # Kiểm tra quy đổi tiền tệ & dwell_ms từ khoảng cách giữa các sự kiện liên tiếp
    assert exported[0]["price_vnd"] == 2_500_000
    assert exported[0]["dwell_ms"] == 8_000
    assert exported[1]["dwell_ms"] == 17_000
    assert exported[0]["is_returning"] == 0
    assert exported[3]["is_returning"] == 1

    # Bảo đảm train_model đọc được trực tiếp từ Lakehouse vừa chuẩn hóa
    X_lh, y_lh, _, _, _, _ = train_model.load_training_samples_from_lakehouse(str(bronze_dir))
    assert len(X_lh) > 0
    assert 0 in y_lh and 1 in y_lh


def test_dynamic_waste_rates_and_ab_test_are_computed_from_data(tmp_path, monkeypatch):
    # 1) Kiểm tra công thức trực tiếp của compute_waste_rates (không hardcode)
    y_case1 = np.array([0, 0, 1, 1], dtype=np.int32)          # 2 buyer, 2 abandoner
    p_case1 = np.array([0.15, 0.55, 0.70, 0.80], dtype=np.float64)
    idle_case1 = np.array([20.0, 22.0, 18.0, 5.0], dtype=np.float64)
    w1 = train_model.compute_waste_rates(y_case1, p_case1, idle_case1, threshold=0.40, rule_idle_s=15.0)
    # Rule fires tại index 0,1,2 (3 lần), FP là index 0,1 (2 lần) -> 2/3
    assert w1["waste_rate_rule"] == round(2.0 / 3.0, 4)
    # ML fires tại index 1,2,3 (3 lần), FP là index 1 (1 lần) -> 1/3
    assert w1["waste_rate_ml"] == round(1.0 / 3.0, 4)

    y_case2 = np.array([0, 1, 1, 1], dtype=np.int32)
    p_case2 = np.array([0.10, 0.75, 0.85, 0.90], dtype=np.float64)
    idle_case2 = np.array([25.0, 5.0, 5.0, 5.0], dtype=np.float64)
    w2 = train_model.compute_waste_rates(y_case2, p_case2, idle_case2, threshold=0.40, rule_idle_s=15.0)
    assert w2["waste_rate_rule"] == 1.0
    assert w2["waste_rate_ml"] == 0.0

    # 2) Kiểm tra toàn tuyến train_and_export trên 2 bộ dữ liệu REES46 khác nhau:
    #    chỉ số waste_rate & ab_test phải phản ánh đúng dữ liệu thực và KHÔNG được giống hằng số cứng cũ
    def _run_pipeline_with_seed(sub_name: str, n_sess: int, seed: int) -> dict:
        csv_p = tmp_path / f"{sub_name}.csv"
        lh_dir = tmp_path / f"lh_{sub_name}"
        models_dir = tmp_path / f"models_{sub_name}"
        metrics_dir = tmp_path / f"metrics_{sub_name}"
        mlflow_dir = tmp_path / f"mlflow_{sub_name}"
        models_dir.mkdir(parents=True, exist_ok=True)
        metrics_dir.mkdir(parents=True, exist_ok=True)
        mlflow_dir.mkdir(parents=True, exist_ok=True)

        prepare_real_data.generate_rees46_sample_csv(str(csv_p), n_sessions=n_sess, seed=seed)
        prepare_real_data.prepare_rees46_to_lakehouse(str(csv_p), str(lh_dir), output_format="parquet")

        monkeypatch.setattr(train_model, "MODELS_DIR", str(models_dir))
        monkeypatch.setattr(train_model, "METRICS_DIR", str(metrics_dir))
        monkeypatch.setattr(train_model, "MLFLOW_DIR", str(mlflow_dir))

        args = train_model.argparse.Namespace(
            quick_retrain=True,
            reason=f"test_{sub_name}",
            n_trees=8,
            data_source="lakehouse",
            lakehouse_dir=str(lh_dir),
            skip_plots=True,
        )
        return train_model.train_and_export(args)

    art_a = _run_pipeline_with_seed("set_a", n_sess=120, seed=101)
    art_b = _run_pipeline_with_seed("set_b", n_sess=140, seed=202)

    m_a = art_a["metrics"]
    m_b = art_b["metrics"]

    assert m_a["waste_rate_ml"] != 0.081
    assert m_a["waste_rate_rule"] != 0.371
    assert m_a["ab_test"]["cr_control"] != 0.4501
    assert m_a["ab_test"]["cr_treatment"] != 0.5711
    # Hai tập dữ liệu khác nhau phải cho ra các thống kê đánh giá khác nhau
    assert (
        m_a["waste_rate_ml"],
        m_a["waste_rate_rule"],
        m_a["ab_test"]["cr_control"],
        m_a["ab_test"]["cr_treatment"],
    ) != (
        m_b["waste_rate_ml"],
        m_b["waste_rate_rule"],
        m_b["ab_test"]["cr_control"],
        m_b["ab_test"]["cr_treatment"],
    )
    assert m_a["data_meta"]["data_source"] == "lakehouse_rees46"
