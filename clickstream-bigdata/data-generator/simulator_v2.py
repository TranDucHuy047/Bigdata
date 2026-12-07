# -*- coding: utf-8 -*-
"""
simulator_v2.py — Bộ sinh sự kiện clickstream thời gian thực (Phương án 1).

Nâng cấp:
  - Sinh theo PHIÊN hoàn chỉnh từ ml/session_sim.py: 3 lớp ẩn buyer / browser / abandoner.
  - Phân bố think-time đuôi dài (heavy-tailed), thời gian lưu lại (dwell_ms), thiết bị, nguồn truy cập.
  - Hỗ trợ sự kiện tìm kiếm (search_query), xem chi tiết (view), giỏ hàng (add/remove), thanh toán (checkout).
  - Chế độ kiểm thử (--mode):
      normal         : sinh phiên liên tục theo thời gian thực (mặc định)
      drift          : mô phỏng trôi dữ liệu (tăng thiết bị mobile và ads)
      replay         : xáo trộn thứ tự sự kiện trong phiên
      poison         : xen kẽ ~5% bản tin JSON hỏng để kiểm tra Poison-Pill & Dead-Letter Queue
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ml"))

import numpy as np
from kafka import KafkaProducer

import selectors as _selectors
if not hasattr(_selectors, "PollSelector"):
    _selectors.DefaultSelector = _selectors.SelectSelector

from session_sim import simulate_session, make_user_pool

KAFKA_BROKER = "localhost:9092"
TOPIC = "clickstream_events"

POISON_TEMPLATES = [
    lambda: "{this is not json at all",
    lambda: json.dumps({"user_id": "usr_x", "action": "explode"}),
    lambda: json.dumps({"user_id": None, "action": "view", "product_id": "prod_5501", "price_vnd": "abc"}),
    lambda: json.dumps({"user_id": "usr_y", "session_id": "s", "action": "view", "product_id": "prod_5501",
                        "price_vnd": 500000, "timestamp": "not-a-number"}),
]

def build_events(session, base_epoch, speed):
    evs = []
    for e in session.events:
        payload = {
            "event_id": f"evt_{uuid.uuid4().hex[:12]}",
            "user_id": session.user_id,
            "session_id": session.session_id,
            "action": e.action,
            "product_id": e.product_id,
            "price_vnd": e.price_vnd,
            "timestamp": int(base_epoch + e.t / speed),
            "device": session.device,
            "referrer": session.referrer,
            "dwell_ms": int(e.dwell_s * 1000),
            "is_returning": session.is_returning,
            "search_query": e.search_query if hasattr(e, "search_query") else ""
        }
        evs.append((e.t / speed, payload))
    return evs

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["normal", "drift", "replay", "poison"], default="normal")
    ap.add_argument("--sessions", type=int, default=0, help="số phiên tối đa (0 = vô hạn)")
    ap.add_argument("--rate", type=float, default=2.0, help="hệ số tốc độ mô phỏng (mặc định 2.0x)")
    ap.add_argument("--seed", type=int, default=int(time.time()))
    ap.add_argument("--bootstrap", default=KAFKA_BROKER)
    ap.add_argument("--delay-s", type=float, default=0.15, help="nghỉ giữa các phiên")
    args = ap.parse_args()

    speed = max(0.1, args.rate)

    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap],
        api_version=(2, 5, 0),
        value_serializer=lambda v: (json.dumps(v).encode("utf-8") if isinstance(v, dict) else v.encode("utf-8")),
        linger_ms=5, batch_size=32768,
    )

    rng = np.random.default_rng(args.seed)
    user_pool = make_user_pool(rng, n_users=500)

    print("=" * 65)
    print(f"🚀 KHỞI ĐỘNG SIMULATOR V2 (STREAMING ML CLICKSTREAM)")
    print(f"   • Mode: {args.mode} | Tốc độ: {speed}x | Broker: {args.bootstrap}")
    print(f"   • User Pool: 500 users (Buyer / Browser / Abandoner)")
    print("=" * 65)

    n_sent = n_poison = n_sessions = 0
    sess_idx = 100000

    try:
        while args.sessions == 0 or n_sessions < args.sessions:
            sess_idx += 1
            user = rng.choice(user_pool)
            base_epoch = time.time()
            session = simulate_session(rng, user, sess_idx, base_epoch, drift=(args.mode == "drift"))

            events = build_events(session, base_epoch, speed)
            if args.mode == "replay":
                random.shuffle(events)
            events.sort(key=lambda x: x[0])

            t0_wall = time.time()
            for sim_t, payload in events:
                wait = sim_t - (time.time() - t0_wall)
                if wait > 0:
                    time.sleep(min(wait, 3.0))  # Giới hạn chờ tối đa 3s cho mượt

                if args.mode == "poison" and random.random() < 0.05:
                    producer.send(TOPIC, value=random.choice(POISON_TEMPLATES)())
                    n_poison += 1

                producer.send(TOPIC, key=payload["user_id"].encode("utf-8"), value=payload)
                n_sent += 1

            n_sessions += 1
            if n_sessions % 5 == 0:
                print(f"[SIMv2] Đã phát {n_sessions} phiên | {n_sent} sự kiện "
                      + (f"| {n_poison} poison" if n_poison else ""))
            time.sleep(args.delay_s)

    except KeyboardInterrupt:
        print("\n[SIMv2] Dừng theo tín hiệu Ctrl+C")
    finally:
        producer.flush()
        print(f"[SIMv2] Kết thúc: {n_sessions} phiên, {n_sent} sự kiện đã gửi vào Kafka.")

if __name__ == "__main__":
    main()