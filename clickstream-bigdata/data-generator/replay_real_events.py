"""
replay_real_events.py — Bộ phát luồng dữ liệu thực tế từ Bronze Lakehouse (REES46 đã chuẩn hóa 13 trường)
lên Node.js Gateway (`/api/clickstream`) hoặc trực tiếp vào Kafka topic (`clickstream_events`)
theo chế độ tuần tự hoặc đa luồng theo từng phiên người dùng.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import glob
import json
import os
import sys
import threading
import time
from typing import Dict, List, Optional, Tuple
import urllib.error
import urllib.request

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_BRONZE_DIR = os.path.join(ROOT, "runtime", "lakehouse", "bronze_events")
DEFAULT_GATEWAY_URL = "http://localhost:3000/api/clickstream"
DEFAULT_KAFKA_BROKERS = "localhost:9092"
DEFAULT_KAFKA_TOPIC = "clickstream_events"


def load_sessions_for_replay(
    source_path: str,
    max_events: int = 5000,
    max_sessions: int = 0,
    cart_only: bool = False,
) -> List[List[dict]]:
    """
    Đọc các sự kiện đã chuẩn hóa 13 trường từ thư mục Bronze Lakehouse hoặc tệp JSONL/Parquet cụ thể,
    gom nhóm theo `(user_id, session_id)` và giữ đúng thứ tự thời gian từng phiên để phát lại.
    """
    files_jsonl: List[str] = []
    files_parquet: List[str] = []

    if os.path.isfile(source_path):
        if source_path.lower().endswith(".parquet"):
            files_parquet.append(source_path)
        else:
            files_jsonl.append(source_path)
    elif os.path.isdir(source_path):
        files_jsonl = sorted(glob.glob(os.path.join(source_path, "**", "*.jsonl"), recursive=True))
        files_parquet = sorted(glob.glob(os.path.join(source_path, "**", "*.parquet"), recursive=True))
    else:
        raise FileNotFoundError(f"Không tìm thấy nguồn dữ liệu replay: {source_path}")

    raw_events: List[dict] = []
    # Ưu tiên JSONL đúng yêu cầu replay trực tiếp; nếu chỉ có Parquet thì đọc Parquet
    if files_jsonl:
        for jf in files_jsonl:
            with open(jf, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        raw_events.append(json.loads(line))
                    except json.JSONDecodeError:
                        continue
    elif files_parquet:
        import pyarrow.parquet as pq
        for pf in files_parquet:
            raw_events.extend(pq.read_table(pf).to_pylist())

    if not raw_events:
        return []

    sessions_map: Dict[Tuple[str, str], List[dict]] = defaultdict(list)
    seen_eids = set()
    for ev in raw_events:
        if not isinstance(ev, dict):
            continue
        eid = str(ev.get("event_id") or "")
        if eid:
            if eid in seen_eids:
                continue
            seen_eids.add(eid)
        uid = str(ev.get("user_id") or "").strip()
        sid = str(ev.get("session_id") or "").strip()
        act = str(ev.get("action") or "").strip()
        if not uid or not sid or not act:
            continue
        sessions_map[(uid, sid)].append(ev)

    ordered_sessions: List[List[dict]] = []
    for _, evs in sessions_map.items():
        evs.sort(key=lambda e: int(e.get("timestamp") or 0))
        if cart_only and not any(e.get("action") == "add_to_cart" for e in evs):
            continue
        ordered_sessions.append(evs)

    ordered_sessions.sort(key=lambda evs: int(evs[0].get("timestamp") or 0))

    if max_sessions > 0:
        ordered_sessions = ordered_sessions[:max_sessions]

    if max_events > 0:
        capped: List[List[dict]] = []
        total = 0
        for sess in ordered_sessions:
            if total >= max_events:
                break
            take = sess[: max_events - total]
            if take:
                capped.append(take)
                total += len(take)
        ordered_sessions = capped

    return ordered_sessions


def _build_replay_payload(ev: dict, time_shift_s: int) -> dict:
    orig_ts = int(ev.get("timestamp") or int(time.time()))
    return {
        "event_id": str(ev.get("event_id") or ""),
        "user_id": str(ev.get("user_id") or ""),
        "session_id": str(ev.get("session_id") or ""),
        "action": str(ev.get("action") or "view"),
        "product_id": str(ev.get("product_id") or ""),
        "price_vnd": int(ev.get("price_vnd") or 0),
        "quantity": int(ev.get("quantity") or 1),
        "timestamp": orig_ts + time_shift_s,
        "device": str(ev.get("device") or "desktop"),
        "referrer": str(ev.get("referrer") or "direct"),
        "dwell_ms": int(ev.get("dwell_ms") or 3500),
        "is_returning": int(ev.get("is_returning") or 0),
        "search_query": str(ev.get("search_query") or ""),
    }


def _send_to_gateway(url: str, payload: dict, timeout_s: float = 5.0) -> Tuple[bool, Optional[str]]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url=url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                if 200 <= resp.status < 300:
                    return True, None
                return False, f"HTTP {resp.status}"
        except urllib.error.HTTPError as http_err:
            if http_err.code == 429 and attempt < 2:
                time.sleep(0.5 * (attempt + 1))
                continue
            return False, f"HTTP {http_err.code}: {http_err.reason}"
        except Exception as exc:
            if attempt < 2:
                time.sleep(0.2 * (attempt + 1))
                continue
            return False, str(exc)
    return False, "Max retries reached"


def replay_session_worker(
    sess_events: List[dict],
    target: str,
    gateway_url: str,
    kafka_producer,
    kafka_topic: str,
    kafka_lock: threading.Lock,
    speed: float,
    max_sleep_s: float,
    refresh_timestamps: bool,
) -> Tuple[int, int]:
    """Phát tuần tự toàn bộ sự kiện của MỘT phiên để giữ nguyên tính nhân quả theo thời gian."""
    if not sess_events:
        return 0, 0

    first_ts = int(sess_events[0].get("timestamp") or int(time.time()))
    time_shift_s = (int(time.time()) - first_ts) if refresh_timestamps else 0
    sent_ok = 0
    sent_err = 0

    for idx, ev in enumerate(sess_events):
        if idx > 0 and speed > 0:
            prev_ts = int(sess_events[idx - 1].get("timestamp") or first_ts)
            curr_ts = int(ev.get("timestamp") or prev_ts)
            dt = max(0.0, (curr_ts - prev_ts) / speed)
            if max_sleep_s > 0:
                dt = min(dt, max_sleep_s)
            if dt > 0:
                time.sleep(dt)

        payload = _build_replay_payload(ev, time_shift_s)
        if target == "gateway":
            ok, _ = _send_to_gateway(gateway_url, payload)
            if ok:
                sent_ok += 1
            else:
                sent_err += 1
        else:
            try:
                raw_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                key_bytes = payload["user_id"].encode("utf-8")
                with kafka_lock:
                    kafka_producer.send(kafka_topic, key=key_bytes, value=raw_bytes)
                sent_ok += 1
            except Exception:
                sent_err += 1

    return sent_ok, sent_err


def run_replay(args) -> dict:
    sessions = load_sessions_for_replay(
        source_path=args.input,
        max_events=args.max_events,
        max_sessions=args.max_sessions,
        cart_only=args.cart_only,
    )
    if not sessions:
        raise RuntimeError(
            f"Không có phiên nào để phát từ '{args.input}'. "
            "Hãy chạy 'python ml/prepare_real_data.py' trước để tạo dữ liệu Bronze."
        )

    total_events = sum(len(s) for s in sessions)
    print("=" * 70)
    print(
        f"📡 BẮT ĐẦU REPLAY DỮ LIỆU THẬT REES46 -> target={args.target.upper()} | "
        f"sessions={len(sessions):,} | events={total_events:,} | workers={args.workers} | speed={args.speed}x"
    )
    print("=" * 70)

    kafka_producer = None
    kafka_lock = threading.Lock()
    if args.target == "kafka":
        from kafka import KafkaProducer

        brokers = [b.strip() for b in args.brokers.split(",") if b.strip()]
        kafka_producer = KafkaProducer(
            bootstrap_servers=brokers,
            acks=1,
            linger_ms=10,
            batch_size=32768,
        )

    t0 = time.time()
    ok_total = 0
    err_total = 0
    done_sessions = 0

    try:
        workers = max(1, int(args.workers))
        if workers == 1:
            for sess in sessions:
                ok_c, err_c = replay_session_worker(
                    sess_events=sess,
                    target=args.target,
                    gateway_url=args.gateway_url,
                    kafka_producer=kafka_producer,
                    kafka_topic=args.topic,
                    kafka_lock=kafka_lock,
                    speed=args.speed,
                    max_sleep_s=args.max_sleep_s,
                    refresh_timestamps=not args.keep_original_timestamps,
                )
                ok_total += ok_c
                err_total += err_c
                done_sessions += 1
                if done_sessions % 25 == 0 or done_sessions == len(sessions):
                    print(f"  -> Đã phát {done_sessions}/{len(sessions)} phiên | OK={ok_total:,} | Lỗi={err_total:,}")
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = [
                    pool.submit(
                        replay_session_worker,
                        sess,
                        args.target,
                        args.gateway_url,
                        kafka_producer,
                        args.topic,
                        kafka_lock,
                        args.speed,
                        args.max_sleep_s,
                        not args.keep_original_timestamps,
                    )
                    for sess in sessions
                ]
                for fut in as_completed(futures):
                    ok_c, err_c = fut.result()
                    ok_total += ok_c
                    err_total += err_c
                    done_sessions += 1
                    if done_sessions % 25 == 0 or done_sessions == len(sessions):
                        print(f"  -> Đã phát {done_sessions}/{len(sessions)} phiên | OK={ok_total:,} | Lỗi={err_total:,}")
    finally:
        if kafka_producer is not None:
            kafka_producer.flush()
            kafka_producer.close()

    elapsed = max(1e-3, time.time() - t0)
    summary = {
        "target": args.target,
        "sessions_replayed": len(sessions),
        "events_ok": ok_total,
        "events_failed": err_total,
        "elapsed_s": round(elapsed, 2),
        "throughput_eps": round(ok_total / elapsed, 1),
    }
    print(f"✅ Hoàn tất replay: {json.dumps(summary, ensure_ascii=False)}")
    return summary


def main():
    parser = argparse.ArgumentParser(
        description="Phát luồng clickstream thật đã chuẩn hóa lên Node.js Gateway hoặc Apache Kafka."
    )
    parser.add_argument(
        "--input",
        type=str,
        default=DEFAULT_BRONZE_DIR,
        help="Thư mục Bronze Lakehouse hoặc file JSONL/Parquet cụ thể (mặc định: runtime/lakehouse/bronze_events)",
    )
    parser.add_argument(
        "--target",
        choices=["kafka", "gateway"],
        default="kafka",
        help="Đích nhận luồng sự kiện: 'kafka' (topic clickstream_events) hoặc 'gateway' (/api/clickstream)",
    )
    parser.add_argument(
        "--gateway-url",
        type=str,
        default=DEFAULT_GATEWAY_URL,
        help="URL endpoint /api/clickstream khi --target gateway",
    )
    parser.add_argument(
        "--brokers",
        type=str,
        default=DEFAULT_KAFKA_BROKERS,
        help="Danh sách Kafka broker khi --target kafka (mặc định: localhost:9092)",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default=DEFAULT_KAFKA_TOPIC,
        help="Tên Kafka topic (mặc định: clickstream_events)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Số luồng phát đồng thời nhiều phiên (mặc định: 4; đặt 1 để phát tuần tự)",
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=25.0,
        help="Hệ số tua nhanh khoảng nghỉ giữa các sự kiện trong phiên (đặt 0 để bắn tối đa không nghỉ)",
    )
    parser.add_argument(
        "--max-sleep-s",
        type=float,
        default=1.5,
        help="Thời gian nghỉ tối đa giữa 2 sự kiện khi tua nhanh (giây, mặc định: 1.5)",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=2000,
        help="Số sự kiện tối đa cần phát (đặt 0 để phát toàn bộ file)",
    )
    parser.add_argument(
        "--max-sessions",
        type=int,
        default=0,
        help="Số phiên tối đa cần phát (đặt 0 nếu không giới hạn)",
    )
    parser.add_argument(
        "--cart-only",
        action="store_true",
        help="Chỉ phát các phiên có hành vi add_to_cart để demo chấm điểm ML & Bandit nhanh",
    )
    parser.add_argument(
        "--keep-original-timestamps",
        action="store_true",
        help="Giữ nguyên mốc Unix timestamp gốc của REES46 (2019) thay vì dịch về thời gian thực hiện tại",
    )
    args = parser.parse_args()
    run_replay(args)


if __name__ == "__main__":
    main()
