"""
prepare_real_data.py — Tiền xử lý & ánh xạ bộ dữ liệu thương mại điện tử thực tế REES46 (Kaggle)
sang chuẩn Data Contract 13 trường JSONL/Parquet lưu tại Data Lakehouse tầng Bronze
(`runtime/lakehouse/bronze_events/`).

Nguồn dữ liệu: REES46 eCommerce behavior data from multi-category store
(https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)
Cấu trúc cột CSV đầu vào:
  event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session

Quy ước ánh xạ & trường đặc thù không có trong CSV REES46:
  1. `event_type` -> `action`:
     - `view` -> `view`
     - `cart` -> `add_to_cart`
     - `remove_from_cart` -> `remove_cart`
     - `purchase` -> `checkout`
  2. Tương tác không gian 3D WebGL (`3d_rotate`, `3d_zoom_in`, `3d_hotspot_click`,
     `rgb_customizer_toggle`, `switch_sound_test`, `keycap_color_change`):
     KHÔNG có trong dữ liệu REES46 thực tế, nên script giữ nguyên hành vi thực từ CSV
     và KHÔNG bịa đặt sự kiện 3D (tất cả bộ đếm/cờ 3D tương ứng = 0 / False).
  3. Các trường không có trong REES46 CSV (`search_query`, `device`, `referrer`, `quantity`):
     Đặt giá trị mặc định trung tính (`search_query = ""`, `device = "desktop"`,
     `referrer = "direct"`, `quantity = 1`).
  4. `price` (USD) được quy đổi sang VNĐ (`price_vnd = round(price * usd_to_vnd)`, mặc định 25.000)
     để đồng bộ đơn vị tiền tệ với ngưỡng giỏ hàng `minCartVnd` trong DecisionBolt.java.
  5. `is_returning`: xác định theo thứ tự thời gian — bằng `1` nếu `user_id` đã có ít nhất
     một phiên trước đó, ngược lại bằng `0`.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
import gzip
import hashlib
import json
import math
import os
import statistics
import sys
from typing import Dict, Iterable, List, Optional, Tuple

import numpy as np

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_OUTPUT_DIR = os.path.join(ROOT, "runtime", "lakehouse", "bronze_events")
DEFAULT_SAMPLE_CSV = os.path.join(ROOT, "data", "rees46_sample.csv")

# Ánh xạ hành vi chuẩn từ REES46 -> hệ thống Clickstream
ACTION_MAP: Dict[str, str] = {
    "view": "view",
    "cart": "add_to_cart",
    "remove_from_cart": "remove_cart",
    "purchase": "checkout",
}

DEFAULT_USD_TO_VND = 25_000.0
DEFAULT_DWELL_MS = 3500
MIN_DWELL_MS = 100
MAX_DWELL_MS = 300_000
DEFAULT_SESSION_TIMEOUT_S = 1800.0  # Ngắt sub-session nếu nghỉ giữa 2 sự kiện > 30 phút

# Các trường không có trong CSV REES46 được cố định trung tính (không sinh giả lập 3D WebGL)
NEUTRAL_DEFAULTS = {
    "device": "desktop",
    "referrer": "direct",
    "quantity": 1,
    "search_query": "",
    "has_webgl_3d_events": False,
    "spatial_3d_count": 0,
}


def parse_event_time(raw_value: str) -> Optional[int]:
    """Chuyển chuỗi `event_time` của REES46 (vd: '2019-10-01 00:00:00 UTC') sang Unix epoch (giây)."""
    text = (raw_value or "").strip()
    if not text:
        return None
    if text.endswith(" UTC"):
        text = text[:-4].strip() + "+00:00"
    elif text.endswith("Z"):
        text = text[:-1].strip() + "+00:00"

    try:
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except ValueError:
        pass

    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
            return int(dt.timestamp())
        except ValueError:
            continue

    try:
        val = float(text)
        if math.isfinite(val) and val > 0:
            return int(val / 1000.0) if val > 1e11 else int(val)
    except ValueError:
        pass
    return None


def _open_text_auto(path: str):
    if path.lower().endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", errors="replace", newline="")
    return open(path, "r", encoding="utf-8", errors="replace", newline="")


def compute_session_timings(timestamps: List[int]) -> Tuple[List[int], List[float]]:
    """
    Tính `(dwell_ms_list, idle_s_list)` từ chuỗi timestamp đã sắp xếp trong cùng một `user_session`:
      - `idle_s[i]`: thời gian im lặng kể từ sự kiện trước đó `ts[i] - ts[i-1]` (`0.0` cho i=0).
      - `dwell_ms[i]`: khoảng thời gian dừng trên trang cho đến sự kiện kế tiếp `(ts[i+1] - ts[i]) * 1000`,
        cắt ngưỡng Winsorizing trong `[100, 300_000]` ms. Sự kiện cuối phiên lấy trung vị các khoảng
        dwell trước đó trong phiên (hoặc 3500 ms nếu phiên chỉ có 1 sự kiện).
    """
    n = len(timestamps)
    if n == 0:
        return [], []

    idle_s_list: List[float] = [0.0] * n
    dwell_ms_list: List[int] = [DEFAULT_DWELL_MS] * n
    observed_dwells: List[int] = []

    for i in range(n):
        if i > 0:
            idle_s_list[i] = float(max(0, timestamps[i] - timestamps[i - 1]))
        if i + 1 < n:
            raw_ms = max(0, timestamps[i + 1] - timestamps[i]) * 1000
            clipped_ms = int(min(MAX_DWELL_MS, max(MIN_DWELL_MS, raw_ms)))
            dwell_ms_list[i] = clipped_ms
            observed_dwells.append(clipped_ms)

    if observed_dwells:
        last_dwell = int(round(statistics.median(observed_dwells)))
        dwell_ms_list[-1] = int(min(MAX_DWELL_MS, max(MIN_DWELL_MS, last_dwell)))
    else:
        dwell_ms_list[-1] = DEFAULT_DWELL_MS

    return dwell_ms_list, idle_s_list


def _sanitize_id(raw_val: str, prefix: str = "") -> str:
    cleaned = str(raw_val or "").strip().replace("|", "_")
    if not cleaned:
        return ""
    if prefix and not cleaned.startswith(prefix):
        return f"{prefix}{cleaned}"
    return cleaned


def _split_sub_sessions(
    events: List[dict],
    base_sid: str,
    timeout_s: float,
) -> List[Tuple[str, List[dict]]]:
    """Tách sub-session nếu khoảng cách hai sự kiện liên tiếp vượt `timeout_s`."""
    if not events:
        return []
    ordered = sorted(events, key=lambda e: (e["timestamp"], e["raw_idx"]))
    groups: List[Tuple[str, List[dict]]] = []
    cur: List[dict] = [ordered[0]]
    sub_idx = 0
    for ev in ordered[1:]:
        if timeout_s > 0 and (ev["timestamp"] - cur[-1]["timestamp"]) > timeout_s:
            sid = base_sid if sub_idx == 0 else f"{base_sid}_p{sub_idx}"
            groups.append((sid, cur))
            sub_idx += 1
            cur = [ev]
        else:
            cur.append(ev)
    sid = base_sid if sub_idx == 0 else f"{base_sid}_p{sub_idx}"
    groups.append((sid, cur))
    return groups


def prepare_rees46_to_lakehouse(
    input_csv: str,
    output_dir: str = DEFAULT_OUTPUT_DIR,
    max_rows: int = 500_000,
    usd_to_vnd: float = DEFAULT_USD_TO_VND,
    session_timeout_s: float = DEFAULT_SESSION_TIMEOUT_S,
    output_format: str = "both",
    clean_output: bool = False,
    output_stem: str = "rees46_bronze",
) -> dict:
    """
    Đọc file CSV REES46, ánh xạ hành vi & tính thời gian dwell/idle theo phiên,
    rồi xuất bản ghi chuẩn 13 trường sang JSONL và/hoặc Parquet vào Bronze Lakehouse.
    """
    if not os.path.isfile(input_csv):
        raise FileNotFoundError(f"Không tìm thấy file CSV REES46 đầu vào: {input_csv}")

    os.makedirs(output_dir, exist_ok=True)
    if clean_output:
        for fn in os.listdir(output_dir):
            if fn.endswith(".jsonl") or fn.endswith(".parquet"):
                try:
                    os.remove(os.path.join(output_dir, fn))
                except OSError:
                    pass

    raw_rows_read = 0
    skipped_rows = 0
    sessions_raw: Dict[Tuple[str, str], List[dict]] = defaultdict(list)

    with _open_text_auto(input_csv) as f:
        reader = csv.DictReader(f)
        required_cols = {"event_time", "event_type", "product_id", "price", "user_id", "user_session"}
        if reader.fieldnames is None or not required_cols.issubset(set(reader.fieldnames)):
            missing = required_cols - set(reader.fieldnames or [])
            raise ValueError(f"File CSV thiếu các cột bắt buộc của REES46: {sorted(missing)}")

        for raw_idx, row in enumerate(reader):
            if max_rows > 0 and raw_rows_read >= max_rows:
                break
            raw_rows_read += 1

            raw_type = (row.get("event_type") or "").strip().lower()
            action = ACTION_MAP.get(raw_type)
            if not action:
                skipped_rows += 1
                continue

            ts = parse_event_time(row.get("event_time") or "")
            uid = _sanitize_id(row.get("user_id") or "", prefix="usr_")
            sid = _sanitize_id(row.get("user_session") or "")
            pid = _sanitize_id(row.get("product_id") or "")
            if ts is None or not uid or not sid or not pid:
                skipped_rows += 1
                continue

            try:
                price_raw = float(row.get("price") or 0.0)
            except ValueError:
                skipped_rows += 1
                continue

            if not math.isfinite(price_raw) or price_raw < 0.0:
                skipped_rows += 1
                continue

            price_vnd = int(round(price_raw * usd_to_vnd))
            if action in ("add_to_cart", "checkout") and price_vnd <= 0:
                skipped_rows += 1
                continue

            sessions_raw[(uid, sid)].append({
                "raw_idx": raw_idx,
                "user_id": uid,
                "base_session_id": sid,
                "action": action,
                "product_id": pid,
                "price_vnd": price_vnd,
                "timestamp": ts,
            })

    # Tách sub-session và sắp xếp toàn bộ phiên theo thời gian bắt đầu tăng dần
    all_sessions: List[Tuple[int, str, str, List[dict]]] = []
    for (uid, base_sid), evs in sessions_raw.items():
        for sub_sid, sub_evs in _split_sub_sessions(evs, base_sid, session_timeout_s):
            all_sessions.append((sub_evs[0]["timestamp"], uid, sub_sid, sub_evs))
    all_sessions.sort(key=lambda item: (item[0], item[1], item[2]))

    seen_users = set()
    normalized_records: List[dict] = []
    action_counts: Dict[str, int] = defaultdict(int)
    cart_sessions_count = 0
    checkout_sessions_count = 0

    for _, uid, sid, evs in all_sessions:
        is_returning = 1 if uid in seen_users else 0
        seen_users.add(uid)

        timestamps = [e["timestamp"] for e in evs]
        dwell_ms_list, _ = compute_session_timings(timestamps)

        actions_in_sess = {e["action"] for e in evs}
        if "add_to_cart" in actions_in_sess:
            cart_sessions_count += 1
        if "checkout" in actions_in_sess:
            checkout_sessions_count += 1

        for idx_in_sess, (ev, dwell_ms) in enumerate(zip(evs, dwell_ms_list)):
            digest_src = f"{uid}|{sid}|{idx_in_sess}|{ev['raw_idx']}|{ev['action']}|{ev['product_id']}|{ev['timestamp']}"
            event_id = "evt_" + hashlib.sha1(digest_src.encode("utf-8")).hexdigest()[:16]
            rec = {
                "event_id": event_id,
                "user_id": uid,
                "session_id": sid,
                "action": ev["action"],
                "product_id": ev["product_id"],
                "price_vnd": int(ev["price_vnd"]),
                "quantity": int(NEUTRAL_DEFAULTS["quantity"]),
                "timestamp": int(ev["timestamp"]),
                "device": str(NEUTRAL_DEFAULTS["device"]),
                "referrer": str(NEUTRAL_DEFAULTS["referrer"]),
                "dwell_ms": int(dwell_ms),
                "is_returning": int(is_returning),
                # Ghi chú: REES46 không có search_query và không có tương tác 3D WebGL (đặt rỗng/0)
                "search_query": str(NEUTRAL_DEFAULTS["search_query"]),
            }
            normalized_records.append(rec)
            action_counts[ev["action"]] += 1

    jsonl_path = None
    parquet_path = None

    if output_format in ("jsonl", "both"):
        jsonl_path = os.path.join(output_dir, f"{output_stem}.jsonl")
        tmp_jsonl = jsonl_path + ".tmp"
        with open(tmp_jsonl, "w", encoding="utf-8") as out_f:
            for rec in normalized_records:
                out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        os.replace(tmp_jsonl, jsonl_path)

    if output_format in ("parquet", "both"):
        import pyarrow as pa
        import pyarrow.parquet as pq

        parquet_path = os.path.join(output_dir, f"{output_stem}.parquet")
        tmp_pq = parquet_path + ".tmp"
        schema = pa.schema([
            ("event_id", pa.string()),
            ("user_id", pa.string()),
            ("session_id", pa.string()),
            ("action", pa.string()),
            ("product_id", pa.string()),
            ("price_vnd", pa.int64()),
            ("quantity", pa.int32()),
            ("timestamp", pa.int64()),
            ("device", pa.string()),
            ("referrer", pa.string()),
            ("dwell_ms", pa.int32()),
            ("is_returning", pa.int32()),
            ("search_query", pa.string()),
        ])
        table = pa.Table.from_pylist(normalized_records, schema=schema)
        pq.write_table(table, tmp_pq, compression="snappy")
        os.replace(tmp_pq, parquet_path)

    summary = {
        "input_csv": input_csv,
        "raw_rows_read": raw_rows_read,
        "skipped_rows": skipped_rows,
        "exported_events": len(normalized_records),
        "unique_users": len(seen_users),
        "total_sessions": len(all_sessions),
        "cart_sessions": cart_sessions_count,
        "checkout_sessions": checkout_sessions_count,
        "action_counts": dict(action_counts),
        "usd_to_vnd": usd_to_vnd,
        "webgl_3d_events": 0,
        "jsonl_path": jsonl_path,
        "parquet_path": parquet_path,
    }
    return summary


def generate_rees46_sample_csv(
    csv_path: str = DEFAULT_SAMPLE_CSV,
    n_sessions: int = 800,
    seed: int = 2026,
) -> str:
    """
    Sinh tệp CSV mẫu chuẩn 9 cột của REES46 (`event_time, event_type, product_id, ...`)
    để kiểm thử/chạy thử toàn tuyến pipeline ngay trên máy cá nhân khi chưa tải tập Kaggle 5GB.
    """
    os.makedirs(os.path.dirname(csv_path), exist_ok=True)
    rng = np.random.default_rng(seed)
    catalog = [
        ("1004856", "2053013555631882655", "electronics.smartphone", "samsung", 130.76),
        ("1005115", "2053013555631882655", "electronics.smartphone", "apple", 975.57),
        ("1004767", "2053013555631882655", "electronics.smartphone", "samsung", 242.63),
        ("4804056", "2053013554658804075", "electronics.audio.headphone", "apple", 160.57),
        ("1307067", "2053013558920217191", "computers.notebook", "lenovo", 251.74),
        ("1801690", "2053013554415534427", "electronics.video.tv", "samsung", 368.04),
        ("28719074", "2053013565480109009", "apparel.shoes", "respect", 102.71),
        ("5100816", "2053013553375346967", "electronics.clocks", "xiaomi", 29.58),
    ]
    n_users = max(80, n_sessions // 3)
    user_ids = [str(512388000 + i) for i in range(n_users)]
    user_loyalty = rng.uniform(0.10, 0.85, size=n_users)
    base_epoch = int(datetime(2019, 10, 1, 8, 0, 0, tzinfo=timezone.utc).timestamp())

    rows: List[Tuple[int, str, str, str, str, str, float, str, str]] = []
    for s_idx in range(n_sessions):
        u_pos = int(rng.integers(0, n_users))
        uid = user_ids[u_pos]
        loyalty = float(user_loyalty[u_pos])
        sid = f"sess-rees46-{s_idx:05d}-{int(rng.integers(1000, 9999))}"
        t_cur = base_epoch + int(s_idx * 90 + rng.integers(0, 60))

        # Quyết định hành vi phiên có cả giỏ hàng bỏ rơi, giỏ do dự mua, và giỏ mua nhanh
        will_cart = rng.random() < 0.72
        if not will_cart:
            n_v = int(rng.integers(1, 5))
            for _ in range(n_v):
                pid, cid, ccode, brand, price = catalog[int(rng.integers(0, len(catalog)))]
                rows.append((t_cur, "view", pid, cid, ccode, brand, price, uid, sid))
                t_cur += int(rng.integers(4, 35))
            continue

        n_views_before = int(rng.integers(1, 6))
        picked_items: List[Tuple[str, str, str, str, float]] = []
        for _ in range(n_views_before):
            item = catalog[int(rng.integers(0, len(catalog)))]
            picked_items.append(item)
            rows.append((t_cur, "view", item[0], item[1], item[2], item[3], item[4], uid, sid))
            t_cur += int(rng.integers(3, 25))

        n_cart = int(rng.integers(1, 3))
        cart_items = []
        for _ in range(n_cart):
            item = picked_items[int(rng.integers(0, len(picked_items)))]
            cart_items.append(item)
            rows.append((t_cur, "cart", item[0], item[1], item[2], item[3], item[4], uid, sid))
            t_cur += int(rng.integers(2, 20))

        # Xác suất bỏ giỏ tăng khi giá giỏ cao, remove_from_cart nhiều, hoặc xem tiếp nhiều sau khi cart
        cart_sum = sum(x[4] for x in cart_items)
        n_after_views = int(rng.integers(0, 4))
        for _ in range(n_after_views):
            item = catalog[int(rng.integers(0, len(catalog)))]
            rows.append((t_cur, "view", item[0], item[1], item[2], item[3], item[4], uid, sid))
            t_cur += int(rng.integers(4, 30))

        did_remove = False
        if len(cart_items) > 1 and rng.random() < 0.28:
            rem = cart_items.pop()
            rows.append((t_cur, "remove_from_cart", rem[0], rem[1], rem[2], rem[3], rem[4], uid, sid))
            did_remove = True
            t_cur += int(rng.integers(3, 18))

        p_buy = 0.25 + 0.55 * loyalty - 0.15 * float(did_remove) - (0.12 if cart_sum > 500 else 0.0) - 0.04 * n_after_views
        p_buy = min(0.92, max(0.05, p_buy))
        if rng.random() < p_buy:
            # Một số người mua do dự > 15s (long think) để Rule 15s dễ phát nhầm hơn ML
            gap = int(rng.integers(18, 65)) if rng.random() < 0.35 else int(rng.integers(3, 14))
            t_cur += gap
            buy_item = cart_items[0]
            rows.append((t_cur, "purchase", buy_item[0], buy_item[1], buy_item[2], buy_item[3], buy_item[4], uid, sid))

    rows.sort(key=lambda r: r[0])
    with open(csv_path, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "event_time", "event_type", "product_id", "category_id",
            "category_code", "brand", "price", "user_id", "user_session",
        ])
        for r in rows:
            ts_str = datetime.fromtimestamp(r[0], tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            writer.writerow([ts_str, r[1], r[2], r[3], r[4], r[5], f"{r[6]:.2f}", r[7], r[8]])

    return csv_path


def main():
    parser = argparse.ArgumentParser(
        description="Chuẩn hóa dữ liệu REES46 CSV sang Data Contract 13 trường vào Bronze Lakehouse."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=DEFAULT_SAMPLE_CSV,
        help="Đường dẫn tới file CSV / .csv.gz của REES46 (vd: data/2019-Oct.csv)",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default=DEFAULT_OUTPUT_DIR,
        help="Thư mục Lakehouse Bronze đầu ra (mặc định: runtime/lakehouse/bronze_events)",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=500_000,
        help="Số dòng CSV tối đa cần đọc (mặc định: 500000; đặt 0 để đọc toàn bộ file)",
    )
    parser.add_argument(
        "--usd-to-vnd",
        type=float,
        default=DEFAULT_USD_TO_VND,
        help="Tỷ giá quy đổi price (USD) sang VNĐ (mặc định: 25000)",
    )
    parser.add_argument(
        "--session-timeout-s",
        type=float,
        default=DEFAULT_SESSION_TIMEOUT_S,
        help="Ngưỡng tách sub-session khi khoảng nghỉ vượt quá số giây này (mặc định: 1800)",
    )
    parser.add_argument(
        "--format",
        choices=["both", "jsonl", "parquet"],
        default="both",
        help="Định dạng tệp xuất vào Bronze Lakehouse (mặc định: both)",
    )
    parser.add_argument(
        "--clean-output",
        action="store_true",
        help="Xóa các tệp .jsonl / .parquet cũ trong output-dir trước khi ghi tệp mới",
    )
    parser.add_argument(
        "--output-stem",
        type=str,
        default="rees46_bronze",
        help="Tên gốc cho file xuất ra (mặc định: rees46_bronze)",
    )
    parser.add_argument(
        "--generate-bootstrap-sample",
        action="store_true",
        help="Tạo file CSV mẫu đúng cấu trúc REES46 tại --input nếu chưa tải file Kaggle gốc",
    )
    parser.add_argument(
        "--sample-sessions",
        type=int,
        default=800,
        help="Số phiên khi dùng --generate-bootstrap-sample (mặc định: 800)",
    )
    args = parser.parse_args()

    if args.generate_bootstrap_sample:
        generated_path = generate_rees46_sample_csv(args.input, n_sessions=args.sample_sessions)
        print(f"[SAMPLE] Đã tạo CSV mẫu cấu trúc REES46 tại: {generated_path}")

    summary = prepare_rees46_to_lakehouse(
        input_csv=args.input,
        output_dir=args.output_dir,
        max_rows=args.max_rows,
        usd_to_vnd=args.usd_to_vnd,
        session_timeout_s=args.session_timeout_s,
        output_format=args.format,
        clean_output=args.clean_output,
        output_stem=args.output_stem,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
