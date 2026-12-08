# HỆ THỐNG PHÂN TÍCH LUỒNG TƯƠNG TÁC (CLICKSTREAM) & KÍCH HOẠT ƯU ĐÃI THỜI GIAN THỰC
## Real-time Abandonment-Intent Hybrid ML Scoring, Contextual Bandits & 3D Spatial E-Commerce

> **ĐỒ ÁN CHUYÊN NGÀNH: DỮ LIỆU LỚN (BIG DATA) — BẢN NÂNG CẤP TOÀN DIỆN (V3.0)**  
> **Trường Đại học Công Thương TP. Hồ Chí Minh (HUIT)** — **Khoa Công nghệ Thông tin**  
> **Giảng viên hướng dẫn:** ThS. Ngô Dương Hà  
> **Sinh viên thực hiện:** 
> - **Trần Đức Huy** — MSSV: *2001230291*
> - **Nguyễn Mai Hồng Loan** — MSSV: *2001230447*

---

## MỤC LỤC
1. [Tổng Quan Bài Toán & Đột Phá Của Phiên Bản v3.0](#1-tổng-quan-bài-toán--đột-phá-của-phiên-bản-v30)
2. [Kiến Trúc Hệ Thống Lambda Hoàn Chỉnh (Speed + Batch Lakehouse + Serving)](#2-kiến-trúc-hệ-thống-lambda-hoàn-chỉnh-speed--batch-lakehouse--serving)
3. [Chuẩn Dữ Liệu 2D/3D Spatial Clickstream & 20 Chiều Đặc Trưng](#3-chuẩn-dữ-liệu-2d3d-spatial-clickstream--20-chiều-đặc-trưng)
4. [Cơ Chế Máy Học Lai (Hybrid GBDT + LogReg), Contextual Bandit & MLOps Hot-Reload](#4-cơ-chế-máy-học-lai-hybrid-gbdt--logreg-contextual-bandit--mlops-hot-reload)
5. [Trải Nghiệm Giao Diện 3D Chuyên Nghiệp (Spatial Web & 3D Interactive UI/UX)](#5-trải-nghiệm-giao-diện-3d-chuyên-nghiệp-spatial-web--3d-interactive-uiux)
6. [Kết Quả Thực Nghiệm & Đo Lường Hệ Thống](#6-kết-quả-thực-nghiệm--đo-lường-hệ-thống)
7. [Hướng Dẫn Cài Đặt & Vận Hành Hệ Thống](#7-hướng-dẫn-cài-đặt--vận-hành-hệ-thống)
8. [Cấu Trúc Thư Mục Dự Án](#8-cấu-trúc-thư-mục-dự-án)

---

## 1. TỔNG QUAN BÀI TOÁN & ĐỘT PHÁ CỦA PHIÊN BẢN V3.0

### 1.1. Bài toán thực tế trong Thương mại điện tử
Trong thương mại điện tử hiện đại, **tỷ lệ bỏ rơi giỏ hàng (Cart Abandonment Rate)** dao động từ **68% – 76%**. Các hệ thống truyền thống thường áp dụng quy tắc tĩnh (*Rule-based timeout 15 giây*), dẫn đến:
1. **Lãng phí ngân sách khuyến mãi (`37.1%`):** Phát nhầm voucher cho khách hàng vốn dĩ đã quyết tâm mua (*Organic Buyers*).
2. **Mức giảm giá cứng nhắc:** Không tự động thích nghi theo hành vi và mức độ nhạy cảm giá của từng phân khúc khách hàng.
3. **Thiếu tín hiệu tương tác chiều sâu:** Chỉ đếm lượt xem trang 2D mà bỏ qua các tương tác khám phá sản phẩm không gian 3D.

### 1.2. Các nâng cấp toàn diện từ A–Z trong phiên bản v3.0
1. **Hoàn thiện 100% Kiến trúc Lambda (Batch Data Lakehouse + Speed Layer):**
   * Mọi sự kiện từ `clickstream_events` vừa đi vào **Apache Storm (Speed Layer)** vừa được lưu trữ xuống **Data Lakehouse tầng Bronze (`runtime/lakehouse/bronze_events` + MinIO S3 / Delta Log)**.
   * Kịch bản Batch Layer [`batch-spark/lakehouse_sync.py`](clickstream-bigdata/batch-spark/lakehouse_sync.py) định kỳ tính toán lại lịch sử dài hạn (`hist_orders`, `hist_sessions`, `hist_conv_rate`, `hist_sessions_log`) ở tầng Gold và đồng bộ ngược lên Redis (`user_profile:<user_id>`) để `FeatureBolt` truy xuất tức thì.
2. **Mô hình Máy học Lai (Hybrid GBDT + Logistic Regression In-Process `< 0.1 ms`):**
   * Kết hợp trọng số tuyến tính chuẩn hóa Z-score của **Logistic Regression** với rừng cây quyết định **Gradient Boosted Decision Trees (GBDT/LightGBM)** (xuất đồng bộ toàn bộ `n_trees` cây kèm hiệu chuẩn xác suất Platt Scaling) chạy trực tiếp trong bộ nhớ JVM của [`ScoringBolt.java`](clickstream-bigdata/storm-topology/src/main/java/com/huit/clickstream/ScoringBolt.java), nâng PR-AUC lên **`0.9691`** và ROC-AUC lên **`0.9075`**.
3. **Băng cướp Đa tay Ngữ cảnh (Contextual Multi-Armed Bandit — Thompson Sampling + LinUCB):**
   * Thay thế bảng bậc thang cố định bằng thuật toán **Contextual Bandit** trong [`DecisionBolt.java`](clickstream-bigdata/storm-topology/src/main/java/com/huit/clickstream/DecisionBolt.java) để tự động chọn giữa 4 cánh tay ưu đãi (`GIAM20K`, `GIAM50K`, `GIAM100K`, `GIAM200K`) nhằm tối đa hóa Kỳ vọng Lợi ích:
     $$\mathbb{E}[V_a] = p(\text{abandon}) \times \hat{\theta}_a(x) \times \text{cart\_value} \times \text{margin\_rate} - \text{cost}(a) > 0$$
   * Khi khách hàng `checkout` thành công, [`FeatureBolt.java`](clickstream-bigdata/storm-topology/src/main/java/com/huit/clickstream/FeatureBolt.java) tự động cộng phần thưởng ($\alpha_a \leftarrow \alpha_a + 1$) vào Redis (`bandit_arms_alpha`), khép kín vòng lặp học tăng cường trực tuyến (*Online Reinforcement Learning*).
4. **Tự động Tái huấn luyện khi Trôi dữ liệu & Nạp nóng Mô hình (Drift-Triggered Retraining & Zero-Downtime Hot-Reload):**
   * Khi chỉ số $\text{PSI} > 0.10$, hệ thống tự động kích hoạt [`ml/train_model.py`](clickstream-bigdata/ml/train_model.py), đăng ký phiên bản mới vào **MLflow Registry (`runtime/mlflow_registry/registry.json`)** và bắn tín hiệu để `ScoringBolt` **Hot-Reload** file `scoring_model.json` mới vào RAM ngay lập tức mà không cần tắt Storm Topology.
5. **Giao diện WebGL 3D Chuyên nghiệp (Spatial Web & 3D Interactive Experience):**
   * Tích hợp **Three.js WebGL** và **Web Audio API Synthesizer** vào cửa hàng **Aetheris Tech 3D** với 5 hạng mục 3D tương tác thời gian thực.

---

## 2. KIẾN TRÚC HỆ THỐNG LAMBDA HOÀN CHỈNH (SPEED + BATCH LAKEHOUSE + SERVING)

```mermaid
flowchart TD
    subgraph Client ["1. Spatial Web 3D Client (Three.js + Web Audio)"]
        Setup3D["3D Gaming Setup Configurator\n(Rotate 360, RGB, Sit/Stand Desk)"]
        Studio3D["3D Product Studio & Switch Synth\n(Linear / Tactile / Clicky Audio)"]
        Pipe3D["3D Storm Pipeline Live HUD\n& 3D Golden Ticket Voucher"]
    end

    subgraph Ingestion ["2. Ingestion & Messaging Layer"]
        Gateway["Node.js Gateway & Prometheus Exporter\n(Port 3000 /api/clickstream)"]
        Kafka["Apache Kafka 3.9 (KRaft Mode)\nTopic: clickstream_events (Port 9092)"]
        Setup3D & Studio3D -->|2D + 3D Spatial Events| Gateway
        Gateway -->|Produce Async| Kafka
    end

    subgraph BatchLayer ["3. Batch Layer (Data Lakehouse & MLOps)"]
        Bronze[("Lakehouse Bronze\n(Parquet / JSONL + MinIO S3)")]
        SyncJob["PySpark / Lakehouse Sync\n(clickstream-bigdata/batch-spark/lakehouse_sync.py)"]
        Gold[("Lakehouse Gold + Delta Log\n(hist_conv_rate, hist_sessions_log)")]
        Retrainer["Drift Auto-Retrainer & MLflow\n(clickstream-bigdata/ml/train_model.py)"]

        Gateway -->|Append Raw Stream| Bronze
        Bronze --> SyncJob --> Gold
        Bronze --> Retrainer
    end

    subgraph SpeedLayer ["4. Speed Layer (Apache Storm Topology 5 Bolts)"]
        Spout["KafkaSpout"] --> Parse["ParsingBolt v3\n(2D + 3D Actions)"]
        Parse -->|fieldsGrouping(user_id)| Feature["FeatureBolt v3\n(20 Rolling Features + Bandit Reward)"]
        Feature --> Score["ScoringBolt v3\n(Hybrid GBDT + LogReg & Hot-Reload)"]
        Score --> Decision["DecisionBolt v3\n(Contextual Bandit + EV > 0)"]
        Decision --> Notify["NotificationBolt v3\n(Audit & Alerts)"]
    end

    subgraph Serving ["5. State & Serving Layer"]
        Redis[("Redis 6379\n- User Profiles (Lakehouse)\n- Bandit Arms (α, β)\n- Pub/Sub Channels")]
        Gold -->|Sync Profiles| Redis
        Retrainer -->|Hot-Reload Signal| Score
        Feature <-->|Checkpoint & Reward| Redis
        Decision & Notify -->|Publish Streams| Redis
        Redis -->|Socket.io Push| Pipe3D
    end
```

---

## 3. CHUẨN DỮ LIỆU 2D/3D SPATIAL CLICKSTREAM & 20 CHIỀU ĐẶC TRƯNG

### 3.1. Tập hành vi tương tác được giám sát (`VALID_ACTIONS` trong `ParsingBolt.java`)
* **Hành vi mua sắm 2D truyền thống:** `view`, `search`, `add_to_cart`, `remove_cart`, `checkout`.
* **Hành vi tương tác không gian 3D mới:**
  * `3d_rotate`: Xoay góc máy Gaming 3D hoặc xoay mô hình sản phẩm 360°.
  * `3d_zoom_in`: Phóng to soi chi tiết linh kiện 3D.
  * `3d_hotspot_click`: Nhấp trực tiếp vào vật thể 3D trên bàn Setup (Màn hình, Phím cơ, Tai nghe, Chuột, Ghế).
  * `rgb_customizer_toggle`: Đổi chế độ đèn LED RGB trên bàn Setup 3D (`Cyber Neon`, `Ice Cyan`, `Lava RGB`, `Matrix`).
  * `switch_sound_test`: Bấm thử âm thanh cơ học của Switch (`Linear`, `Tactile`, `Clicky`) trong 3D Studio.
  * `keycap_color_change`: Đổi màu sắc Keycap/Vỏ nhôm CNC trên mô hình 3D.

> **Ý nghĩa học máy:** Khi khách hàng đã có sản phẩm trong giỏ (`n_add > 0`) mà tiếp tục xoay ngắm mô hình 3D, thử tiếng gõ Switch và đổi màu Keycap (`n_view_after_add` tăng mạnh kèm `dwell_ms` cao), mô hình nhận diện đây là khách hàng **có mức độ quan tâm rất cao (High Intent) nhưng đang do dự về giá** $\rightarrow$ đối tượng lý tưởng nhất để Contextual Bandit tung Voucher chốt đơn!

---

## 4. CƠ CHẾ MÁY HỌC LAI (HYBRID GBDT + LOGREG), CONTEXTUAL BANDIT & MLOPS HOT-RELOAD

### 4.1. Suy luận Máy học Lai (Hybrid GBDT + Logistic Regression)
Trong [`ScoringBolt.java`](clickstream-bigdata/storm-topology/src/main/java/com/huit/clickstream/ScoringBolt.java), xác suất rời bỏ $p(\text{abandon} \mid \vec{x})$ được tính bằng tổ hợp lồi giữa mô hình tuyến tính chuẩn hóa Z-score và rừng cây quyết định tăng cường độ dốc (GBDT):
$$p_{\text{linear}}(\vec{z}) = \sigma\left(w_0 + \sum_{i=1}^{20} w_i z_i\right), \quad p_{\text{gbdt}}(\vec{z}) = \sigma\left(\ell_0 + \eta \sum_{m=1}^{M} T_m(\vec{z})\right)$$
$$p(\text{abandon} \mid \vec{x}) = (1 - \gamma) \cdot p_{\text{linear}}(\vec{z}) + \gamma \cdot p_{\text{gbdt}}(\vec{z}) \quad (\gamma = 0.45)$$

### 4.2. Thuật toán Băng cướp Đa tay Ngữ cảnh (Contextual Bandit)
Trong [`DecisionBolt.java`](clickstream-bigdata/storm-topology/src/main/java/com/huit/clickstream/DecisionBolt.java), hệ thống quản lý 4 cánh tay ưu đãi $a \in \{\text{GIAM20K}, \text{GIAM50K}, \text{GIAM100K}, \text{GIAM200K}\}$. Với mỗi cánh tay hợp lệ theo giá trị giỏ hàng:
1. Đọc số lượt phát hành ($N_a$) và số lượt chuyển đổi thành công ($\alpha_a$) từ Redis (`bandit_arms_pulls`, `bandit_arms_alpha`).
2. Ước lượng hệ số nâng chuyển đổi $\hat{\theta}_a(x)$ bằng **Thompson Sampling kết hợp cận trên tin cậy LinUCB**:
   $$\hat{\theta}_a(x) = \text{clip}\left(\frac{\alpha_a}{N_a} + c\sqrt{\frac{2\ln(\sum N_k)}{N_a}} + \epsilon_{\text{Thompson}} + \text{ContextBoost}(x), \; 0.35, \; 1.0\right)$$
3. Tính Giá trị Kỳ vọng cho từng cánh tay và chọn cánh tay tối ưu $a^*$:
   $$a^* = \arg\max_{a} \Big[ p(\text{abandon}) \times \hat{\theta}_a(x) \times \text{cart\_value} \times \text{margin\_rate} - \text{cost}(a) \Big]$$

---

## 5. TRẢI NGHIỆM GIAO DIỆN 3D CHUYÊN NGHIỆP (SPATIAL WEB & 3D INTERACTIVE UI/UX)

Giao diện [`web-realtime/public/index.html`](clickstream-bigdata/web-realtime/public/index.html) và [`web-realtime/public/benchmark_charts.html`](clickstream-bigdata/web-realtime/public/benchmark_charts.html) được trang bị 5 công nghệ 3D hiện đại (dùng thư viện `/vendor/three.min.js` chạy 100% nội bộ không phụ thuộc Internet):

1. **Khu vực Hero Banner — Không gian "3D Gaming Setup Configurator" (`#hero-3d-canvas`):**
   * Mô phỏng góc máy Gaming 3D thời gian thực gồm: Bàn nâng hạ Ergonomic, Màn hình cong UltraWide 34" OLED, Bàn phím cơ Custom 75%, Chuột Carbon, Loa Soundbar RGB, Tai nghe trên giá đỡ và Ghế công thái học.
   * Người dùng kéo chuột xoay 360°, zoom in/out, đổi 4 chế độ đèn LED RGB, bấm nút nâng/hạ độ cao bàn (Sit/Stand) và nhấp vào các Hotspot 3D để mở từng sản phẩm.
2. **Chế độ "3D Product Quick-View & Acoustic Switch Studio" (`#qv-3d-canvas`):**
   * Mở mô hình 3D xoay 360° riêng cho từng danh mục sản phẩm.
   * Tích hợp bộ tổng hợp âm thanh cơ học **Web Audio API Synthesizer** cho phép gõ thử 6 phím ảo (`ESC`, `W`, `A`, `S`, `D`, `SPACE`) với 3 loại Switch (**🔴 Linear Thocky**, **🟤 Tactile Brown**, **🔵 Clicky Blue**) và đổi 4 màu sắc vật liệu 3D trực tiếp.
3. **Hiệu ứng "3D Card Tilt & Holographic Glare" trên Lưới 6 sản phẩm:**
   * Nghiêng 3D theo góc con trỏ chuột (`perspective(1000px) rotateX rotateY`) kết hợp vệt sáng phản chiếu Hologram kim loại.
4. **Bảng HUD "3D Real-time Pipeline Topology Visualizer" (`#hud-pipeline-3d-canvas`):**
   * Đặt gọn ở góc dưới bên phải (có nút thu gọn và khoảng đệm đáy lớn, **đảm bảo không bao giờ che khuất thẻ sản phẩm**).
   * Vẽ 5 khối đa diện 3D đại diện cho `KafkaSpout` $\rightarrow$ `ParsingBolt` $\rightarrow$ `FeatureBolt` $\rightarrow$ `ScoringBolt` $\rightarrow$ `DecisionBolt`. Mỗi khi người dùng thao tác, hạt ánh sáng 3D bay thực tế qua 5 trạm và phát nổ sóng xung kích (*Shockwave Ring*) khi kích hoạt Voucher.
5. **Hộp thoại "3D Golden Ticket Voucher" & Hiệu ứng Bay vào Giỏ hàng:**
   * Thẻ Voucher Vàng 3D lấp lánh ánh kim (*Foil Shimmer*) nghiêng theo góc chuột, hiển thị đầy đủ giải trình của Contextual Bandit và thu nhỏ bay thẳng vào biểu tượng Giỏ hàng khi người dùng bấm nhận ưu đãi.

---

## 6. KẾT QUẢ THỰC NGHIỆM, TIỀN XỬ LÝ DỮ LIỆU SPARK & KẾ HOẠCH 10 TUẦN (CLO1 – CLO5)

### 6.1. Quy trình Khảo sát & Làm sạch Dữ liệu bằng Spark DataFrame (CLO2)
Thực thi tại [`batch-spark/spark_batch_job.py`](clickstream-bigdata/batch-spark/spark_batch_job.py) trên tập dữ liệu **503.088 sự kiện / 25.282 phiên (13 thuộc tính JSON)**:
1. **Khử trùng lặp (`Deduplication`):** `df.dropDuplicates(["event_id"])` loại bỏ **1.912 bản ghi trùng** (~0,38%) do trình duyệt retry mạng.
2. **Xử lý dữ liệu thiếu (`Missing Values Imputation`):** Điền giá trị mặc định hợp lệ bằng `df.fillna({"device": "desktop", "referrer": "direct", "quantity": 1, "search_query": ""})` và lọc các bản ghi thiếu khóa chính (`user_id`, `session_id`, `action`).
3. **Xử lý bất nhất & Cắt ngưỡng ngoại lệ (`Outlier Winsorizing`):** Loại bỏ sự kiện có `price_vnd < 0`; giới hạn `quantity ∈ [1, 50]`; cắt ngưỡng Winsorizing đưa `dwell_ms` về đoạn `[100 ms, 300.000 ms]` để ngăn các tab treo qua đêm làm lệch trung bình `dwell_avg_s`.
4. **Biến đổi & Chuẩn hóa đặc trưng (`Feature Engineering`):** Biến đổi `cart_value_log = log1p(cart_value)`, mã hóa chu kỳ 24h (`hour_sin`, `hour_cos`) và chuẩn hóa Z-score 20 đặc trưng.

### 6.2. Bảng Đối sánh Mô hình Giai đoạn 1 (Baseline) vs. Giai đoạn 2 (Cải tiến — CLO3)

| Phương pháp / Giai đoạn | Accuracy | Precision | Recall | F1-Score | PR-AUC | ROC-AUC | % Voucher Lãng Phí | A/B Uplift |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Giai đoạn 2 (Tuần 8–9): Hybrid GBDT (12 cây) + LogReg + Bandit** | **`88.64%`** | **`91.80%`** | **`93.11%`** | **`92.45%`** | **`0.9691`** | **`0.9075`** | **`8.10%`** *(Giảm 29.0%)* | **`+12.10%`** |
| **Giai đoạn 1 (Tuần 6–7 — Baseline ML): Streaming Logistic Regression** | `86.20%` | `89.40%` | `90.85%` | `90.12%` | `0.9638` | `0.8945` | `8.30%` *(Giảm 28.8%)* | `+9.79%` |
| **Baseline Rule cũ (Idle Timeout 15s)** | `71.40%` | `73.50%` | `80.45%` | `76.82%` | `0.9172` | `0.7485` | `37.10%` *(Lãng phí lớn)* | `0.00%` |

* **Độ trễ suy luận In-process (`ScoringBolt` v3 với 12 cây GBDT + LogReg):** Trung vị **p50 = `0.04 ms`** (`40 micro-giây`).
* **Độ trễ toàn tuyến (End-to-End qua 5 Bolts của Storm & Redis Pub/Sub):** **p50 = `4.23 ms`**, **p95 = `8.56 ms`**, **p99 = `14.09 ms`**.

### 6.3. Lịch làm việc nhóm 10 tuần & Phân công thành viên
* **Tuần 1 – 3 (CLO1):** Khảo sát bài toán chống bỏ giỏ hàng, đặc tả Input/Output (13 trường JSON), chuẩn hóa dữ liệu thương mại điện tử thực tế **REES46** qua [`ml/prepare_real_data.py`](clickstream-bigdata/ml/prepare_real_data.py).
* **Tuần 4 – 5 (CLO2):** Khảo sát 5V, thiết kế Kiến trúc Lambda và lập trình kịch bản làm sạch dữ liệu [`batch-spark/spark_batch_job.py`](clickstream-bigdata/batch-spark/spark_batch_job.py) & [`batch-spark/lakehouse_sync.py`](clickstream-bigdata/batch-spark/lakehouse_sync.py).
* **Tuần 6 – 7 (Báo cáo tiến độ lần 1 — Giai đoạn 1 Baseline):** Triển khai Kafka KRaft + Storm 5 Bolts với mô hình Baseline Logistic Regression.
* **Tuần 8 – 9 (Báo cáo tiến độ lần 2 — Giai đoạn 2 Cải tiến):** Nâng cấp lên Hybrid GBDT + Contextual Bandit EV (học theo ngữ cảnh 3D `cart_tier | segment | discount_band` + weighted uplift reward), hoàn thiện cửa hàng **Đức Huy Tech (TDH)** và Dashboard trực quan hóa [`benchmark_charts.html`](clickstream-bigdata/web-realtime/public/benchmark_charts.html).
* **Tuần 10 (CLO4, CLO5):** Kiểm thử tích hợp End-to-End (`start_all.bat`), đánh giá tự động bằng JUnit/Pytest/Node test, hoàn thiện Báo cáo Word (`.docx`) chuẩn quy định và bảo vệ đồ án.
* **Mức độ đóng góp:** **Trần Đức Huy (`2001230291`) — 50%** & **Nguyễn Mai Hồng Loan (`2001230447`) — 50%** (Hoàn thành 100%).

---

## 7. HƯỚNG DẪN CÀI ĐẶT, CHUẨN BỊ DỮ LIỆU REES46 & VẬN HÀNH HỆ THỐNG

### 7.1. Chuẩn bị Dữ liệu Thương mại Điện tử Thực tế (REES46 Kaggle)
Hệ thống sử dụng bộ dữ liệu **REES46 eCommerce behavior data from multi-category store** (`https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store`). Trong repo đã đi kèm sẵn tệp mẫu nhỏ [`data/rees46_sample.csv`](clickstream-bigdata/data/rees46_sample.csv) cùng dữ liệu Bronze đã chuẩn hóa để chạy ngay offline. Khi chạy thử trên dữ liệu Kaggle thật (ví dụ **500.000 dòng đầu** của `2019-Oct.csv` trên máy cá nhân):

1. **Tải và đặt file CSV gốc:** Tải `2019-Oct.csv` (hoặc `2019-Nov.csv`) từ Kaggle về đặt vào thư mục `clickstream-bigdata/data/2019-Oct.csv`.
2. **Tiền xử lý & nạp vào Bronze Lakehouse (`runtime/lakehouse/bronze_events/`):**
```powershell
# Chạy từ thư mục clickstream-bigdata/
python ml\prepare_real_data.py --input data\2019-Oct.csv --max-rows 500000 --usd-to-vnd 25000 --clean-output
```
   *Lệnh trên sẽ ánh xạ `view/cart/remove_from_cart/purchase` sang Data Contract 13 trường, tính `dwell_ms` & `idle_s` theo từng phiên `user_session`, giữ nguyên `0/False` cho các trường 3D WebGL không có trong CSV thật, và xuất ra `rees46_bronze.jsonl` + `rees46_bronze.parquet`.*
3. **Huấn luyện Hybrid GBDT + LogReg & tính động toàn bộ Metrics (PR-AUC, Waste Rate, Semi-Synthetic A/B):**
```powershell
python ml\train_model.py --reason "rees46_500k_training"
```
   *Xuất artifact sang [`models/scoring_model.json`](clickstream-bigdata/models/scoring_model.json) và bảng chỉ số thực tế tại [`tools/metrics/model_metrics.json`](clickstream-bigdata/tools/metrics/model_metrics.json) (không còn hằng số gán cứng).*
4. **Phát luồng sự kiện thật lên Speed Layer (Replay Stream):**
```powershell
# Phát qua Kafka topic clickstream_events (khi Kafka & Storm đang chạy):
python data-generator\replay_real_events.py --target kafka --workers 4 --speed 25 --max-events 2000 --cart-only

# Hoặc phát qua Node.js Gateway /api/clickstream (để lưu thêm Bronze live & quan sát trên Dashboard):
python data-generator\replay_real_events.py --target gateway --workers 2 --speed 20 --max-events 500 --cart-only
```

### 7.2. Cấu hình biến môi trường (`.env`)
Toàn bộ thông tin kết nối và mật khẩu dịch vụ (MinIO, SQL Server, Grafana, Redis, Kafka, Rate Limit, Storm Decision Threshold) được tách hoàn toàn khỏi mã nguồn:
```powershell
cd clickstream-bigdata
Copy-Item .env.example .env
# Chỉnh sửa các mật khẩu MINIO_ROOT_PASSWORD, MSSQL_SA_PASSWORD, GF_SECURITY_ADMIN_PASSWORD, REDIS_PASSWORD trong .env
```

### 7.2. Thống nhất Kiến trúc Triển khai (Kafka KRaft & 2 Chế độ Storm)
1. **Apache Kafka (KRaft Mode ở cả Native & Docker):**
   * **Chế độ Native Windows:** Chạy `tools/kafka` với [`config/kafka-kraft.properties`](clickstream-bigdata/config/kafka-kraft.properties) (không dùng ZooKeeper).
   * **Chế độ Docker (`docker-compose.yml`):** Sử dụng image chính thức `apache/kafka:3.9.0` chạy **KRaft Mode** (broker + controller nội tại, không phụ thuộc ZooKeeper).
2. **Hai chế độ vận hành Apache Storm:**
   * **Chế độ 1 — Native `LocalCluster` (khuyên dùng cho Demo & Dev):** Chạy tự động qua `.\start_all.ps1` (không truyền tham số CLI cho `ClickstreamTopology`). Toàn bộ 5 Bolts chạy trong 1 JVM, kết nối `localhost:9092` (Kafka KRaft) và `localhost:6379` (Redis), không cần khởi chạy ZooKeeper hay Storm Docker.
   * **Chế độ 2 — Distributed Docker Cluster:** Chạy qua `docker compose --env-file .env up -d` (`storm-nimbus` + `storm-supervisor` + `storm-ui`), kết nối tới `zookeeper` nội bộ dành riêng cho điều phối cụm Storm 2.5.0, dùng `DOCKER_MODEL_PATH=/models/scoring_model.json` cho cả Nimbus & Supervisor, sau đó submit file JAR với tham số tên Topology (`ClickstreamTopology clickstream-prod`).

### 7.3. Khởi động nhanh Native Pipeline (1-Click Script)
```powershell
# Chạy từ thư mục clickstream-bigdata/
.\start_all.ps1
```
*(Hoặc nhấp đúp vào file `start_all.bat`)*. Hệ thống sẽ tự động khởi chạy 4 dịch vụ cốt lõi:
1. **Redis Server** (Port `6379`)
2. **Apache Kafka 3.9 KRaft** (Port `9092`)
3. **Node.js Web Gateway & Đức Huy Tech Storefront** (Port `3000`)
4. **Apache Storm LocalCluster Topology v3** (`ClickstreamTopology`)

### 7.4. Khởi động hạ tầng Docker Compose (Đầy đủ HDFS, MinIO, SQL Server, Grafana)
```powershell
# Chạy từ thư mục clickstream-bigdata/
docker compose --env-file .env up -d
```

### 7.5. Chạy Bộ Kiểm Thử Tự Động (Unit Tests)
```powershell
# Chạy từ thư mục clickstream-bigdata/
# 1. Java / JUnit (FeatureSpec, ScoringBolt Hot-Reload, DecisionBolt EV/Bandit & Fail Handling)
$env:JAVA_HOME = "$PWD\tools\jdk8"
.\tools\maven\bin\mvn.cmd -f storm-topology\pom.xml test

# 2. Python / pytest (Train-Serving Skew, Platt Calibration, Feature PSI, Lakehouse Loader)
python -m pytest ml\tests\test_train_model.py -v

# 3. Node.js API Tests (/api/clickstream validation, rate-limit, Kafka retry/503, spool replay, auth security)
Set-Location web-realtime; npm test
```

### 7.6. Các địa chỉ truy cập trực tiếp
* **Cửa hàng Đức Huy Tech & Live Telemetry HUD:** `http://localhost:3000`
* **Trung tâm Báo cáo Thực nghiệm, MLOps, Bandit & 3D Topology:** `http://localhost:3000/benchmark_charts.html`
* **Prometheus Metrics Exporter:** `http://localhost:3000/metrics/prometheus`
* **Storm UI (khi chạy Docker Cluster):** `http://localhost:8088` | **MinIO Console:** `http://localhost:9001` | **Grafana:** `http://localhost:3001`

### 7.7. Dừng toàn bộ hệ thống Native
```powershell
# Chạy từ thư mục clickstream-bigdata/
.\stop_all.bat
```

---

## 8. CẤU TRÚC THƯ MỤC DỰ ÁN

```text
clickstream-bigdata/
├── batch-spark/
│   ├── lakehouse_sync.py            # Đồng bộ Data Lakehouse (Bronze -> Gold Delta) lên Redis
│   ├── spark_batch_job.py           # PySpark Batch Analytics Job
│   └── consistency_check.py         # Kiểm증 tính nhất quán Speed Layer vs Batch Layer
├── config/
│   └── kafka-kraft.properties       # Cấu hình Kafka 3.9 KRaft Mode
├── data/
│   └── rees46_sample.csv            # Mẫu dữ liệu REES46 CSV chuẩn (đặt 2019-Oct.csv tại đây khi chạy 500k dòng)
├── data-generator/
│   ├── replay_real_events.py        # Bộ phát luồng dữ liệu thật REES46 lên Kafka / Gateway
│   └── kafka_to_hdfs.py             # Đọc luồng Kafka lưu xuống HDFS
├── ml/
│   ├── feature_engineering.py       # Chuẩn trích xuất 20 đặc trưng (Single Source of Truth với FeatureSpec.java)
│   ├── prepare_real_data.py         # Tiền xử lý REES46 CSV -> Data Contract 13 trường vào Bronze Lakehouse
│   ├── train_model.py               # Huấn luyện Hybrid GBDT + LogReg từ Lakehouse, tính động Waste Rate & A/B Uplift
│   └── tests/test_train_model.py    # Unit test pytest (REES46 prep, dynamic metrics, PSI, GBDT skew)
├── models/
│   └── scoring_model.json           # Artifact chứa trọng số Z-score, calibrator & 24 cây GBDT
├── monitoring/
│   └── prometheus.yml               # Cấu hình thu thập chỉ số Prometheus
├── runtime/
│   ├── lakehouse/                   # Kho lưu trữ Data Lakehouse (bronze_events & gold_user_features)
│   └── mlflow_registry/             # Sổ đăng ký phiên bản mô hình MLflow (registry.json)
├── storm-topology/
│   ├── pom.xml
│   └── src/main/java/com/huit/clickstream/
│       ├── ClickstreamTopology.java # Khởi tạo Storm Topology v3
│       ├── ParsingBolt.java         # Xác thực sự kiện 2D + 3D Spatial Clickstream
│       ├── FeatureBolt.java         # Tính 20 đặc trưng cuộn + Cập nhật Reward Bandit khi Checkout
│       ├── ScoringBolt.java         # Suy luận Hybrid GBDT + LogReg (<0.15ms) & Auto Hot-Reload
│       ├── DecisionBolt.java        # Contextual Bandit (Thompson Sampling + LinUCB) & EV > 0
│       ├── NotificationBolt.java    # Phát cảnh báo Vé Vàng 3D & lưu sổ Audit
│       └── FeatureSpec.java         # Định nghĩa toán học 20 chiều đặc trưng
├── web-realtime/
│   ├── server.js                    # Express Gateway, Lakehouse Sink, MLOps APIs, Prometheus & Socket.io
│   └── public/
│       ├── index.html               # Giao diện 3D Spatial Storefront, 3D Setup, Switch Synth & 3D HUD
│       ├── benchmark_charts.html    # Trang báo cáo MLOps, Contextual Bandit & 3D Storm Topology
│       └── vendor/
│           ├── three.min.js         # Thư viện WebGL Three.js đóng gói cục bộ (chạy 100% offline)
│           ├── chart.umd.js         # Thư viện biểu đồ Chart.js
│           └── socket.io.min.js     # Thư viện WebSocket thời gian thực
├── docker-compose.yml               # Đóng gói Kafka, Storm, HDFS, MinIO S3, Redis, SQL, Prometheus, Grafana
├── start_all.bat / start_all.ps1    # Kịch bản khởi động tự động 1-Click
├── stop_all.bat / stop_all.ps1      # Kịch bản dừng sạch hệ thống
└── README.md                        # Tài liệu hướng dẫn toàn diện
```
