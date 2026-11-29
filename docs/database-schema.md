# Database Schema — PostgreSQL 16 Serving & Analytics Warehouse (`rcm_warehouse`)

Tài liệu mô tả cấu trúc 4 bảng của tầng kho dữ liệu phục vụ demo và đồng bộ sự kiện trực tiếp (`PostgreSQL 16`, container `postgres` trong [compose.demo.yaml](../compose.demo.yaml), DDL chuẩn tại [schema.sql](../tools/warehouse/schema.sql)).

## 1. Sơ đồ ERD tổng quan

![Sơ đồ Database Schema PostgreSQL rcm_warehouse](postgres-database-schema.png)

```mermaid
erDiagram
    users {
        varchar(128) user_id PK
        varchar(64) category PK
        integer user_idx
        varchar(16) user_type "CHECK ('cold','warm')"
        integer history_count
        boolean is_app_user
        varchar(256) persona_label
    }

    items {
        varchar(32) parent_asin PK
        varchar(64) category PK
        integer item_idx
        text title
        varchar(128) main_category
        varchar(256) store
        double price
        varchar(32) price_status
        double average_rating
        integer rating_number
        text image_url
        text description
        integer popularity_rank
    }

    reviews {
        bigserial id PK
        varchar(128) event_id UK
        varchar(128) user_id
        varchar(32) parent_asin
        varchar(64) category
        varchar(32) event_type
        double rating
        text review_title
        text review_text
        boolean verified_purchase
        integer helpful_vote
        timestamptz event_time
        timestamptz ingestion_time
        varchar(32) data_split
        boolean flume_synced
        varchar(128) flume_batch_id
    }

    recommendations {
        varchar(128) user_id PK
        varchar(64) category PK
        varchar(32) model_name PK
        jsonb top_items
        timestamptz updated_at
    }

    users ||--o{ recommendations : "1:N logic (category, user_id)"
    users ||--o{ reviews : "1:N logic (category, user_id)"
    items ||--o{ reviews : "1:N logic (category, parent_asin)"
    items ||--o{ recommendations : "enrich JSONB top_items[*].parent_asin"
```

> [!NOTE]
> Schema không ép ràng buộc `FOREIGN KEY` cứng ở mức SQL để: (1) nạp batch nhanh bằng `PostgreSQL COPY FROM STDIN` trong [bootstrap_warehouse.py](../tools/warehouse/bootstrap_warehouse.py), (2) hỗ trợ reset nhanh dữ liệu phiên thử nghiệm (`data_split = 'web_live'`) mà không chạm vào catalog/HDFS, và (3) cho phép khách hàng mới trên web tương tác ngay lập tức.

---

## 2. Chi tiết từng bảng

### 2.1. Bảng `items` — Danh mục sản phẩm ứng viên
- **Khóa chính:** `(category, parent_asin)`
- **Nguồn nạp:** Tập `parent_asin` từ Gold (`test/items/*.parquet`) làm giàu thông tin từ `meta_<category>.jsonl` trong `data/staging/amazon-reviews-2023/`.

| Cột | Kiểu dữ liệu | Ràng buộc / Mặc định | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| `parent_asin` | `VARCHAR(32)` | `PK`, `NOT NULL` | Mã định danh sản phẩm cha Amazon ASIN |
| `category` | `VARCHAR(64)` | `PK`, `NOT NULL` | Ngành hàng (`All_Beauty`, `Video_Games`, `Industrial_and_Scientific`) |
| `item_idx` | `INTEGER` | `NULL` | Chỉ số hàng tương ứng với vector serving trong `artifacts/serving/<category>/` |
| `title` | `TEXT` | `NOT NULL` | Tên sản phẩm (tối đa 512 ký tự khi nạp từ metadata) |
| `main_category` | `VARCHAR(128)` | `NULL` | Nhóm ngành phụ phục vụ bộ lọc trên Storefront |
| `store` | `VARCHAR(256)` | `NULL` | Tên cửa hàng / thương hiệu |
| `price` | `DOUBLE PRECISION` | `NULL` | Giá sản phẩm (USD) đã chuẩn hóa số |
| `price_status` | `VARCHAR(32)` | `NULL` | Trạng thái giá (`present`, `missing`, `invalid`) |
| `average_rating` | `DOUBLE PRECISION` | `NULL` | Điểm đánh giá trung bình |
| `rating_number` | `INTEGER` | `DEFAULT 0` | Tổng lượt đánh giá của sản phẩm |
| `image_url` | `TEXT` | `NULL` | URL ảnh sản phẩm (ưu tiên biến thể `MAIN`) |
| `description` | `TEXT` | `NULL` | Nội dung mô tả đã loại bỏ thẻ HTML |
| `popularity_rank` | `INTEGER` | `NULL` | Thứ hạng phổ biến toàn ngành (dùng cho Cold-Start fallback) |

- **Chỉ mục:**
  - `idx_items_category_pop`: `(category, popularity_rank ASC NULLS LAST)`
  - `idx_items_asin`: `(parent_asin)`
  - `idx_items_main_cat`: `(category, main_category)`

---

### 2.2. Bảng `users` — Hồ sơ người dùng (Amazon Showcase & Web Live)
- **Khóa chính:** `(category, user_id)`
- **Nguồn nạp:** Mẫu phân tầng Cold/Warm từ Gold (`test/cohorts`), tài khoản mặc định `demo_cold_<category>`, và người dùng tạo mới từ web (`app_user_*`).

| Cột | Kiểu dữ liệu | Ràng buộc / Mặc định | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| `user_id` | `VARCHAR(128)` | `PK`, `NOT NULL` | Mã người dùng Amazon hoặc `app_user_<hex>` / `demo_cold_<cat>` |
| `category` | `VARCHAR(64)` | `PK`, `NOT NULL` | Ngành hàng gắn với hồ sơ người dùng |
| `user_idx` | `INTEGER` | `NULL` | Chỉ số user từ Gold (`NULL` đối với người dùng web) |
| `user_type` | `VARCHAR(16)` | `NOT NULL`, `CHECK (user_type IN ('cold', 'warm'))` | Trạng thái phục vụ gợi ý: `cold` (chưa có tương tác dương tính) hoặc `warm` (đã có ít nhất 1 tương tác dương tính) |
| `history_count` | `INTEGER` | `NOT NULL`, `DEFAULT 0` | Số lượng sản phẩm khác nhau trong lịch sử tương tác |
| `is_app_user` | `BOOLEAN` | `NOT NULL`, `DEFAULT FALSE` | `TRUE` cho tài khoản tạo/dùng trực tiếp trên web demo |
| `persona_label` | `VARCHAR(256)` | `NULL` | Nhãn mô tả hiển thị trên UI (kèm số sản phẩm đoán trúng năm 2022 nếu có) |

- **Chỉ mục:** `idx_users_category_type` trên `(category, user_type, is_app_user)`

---

### 2.3. Bảng `reviews` — Kho sự kiện lịch sử & Live Web Events
- **Khóa chính:** `id` (`BIGSERIAL`) · **Khóa duy nhất:** `event_id`
- **Nguồn nạp:** Dữ liệu streaming lịch sử/test từ `<category>.jsonl` và các sự kiện ghi nhận thời gian thực từ `POST /api/interactions`.

| Cột | Kiểu dữ liệu | Ràng buộc / Mặc định | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| `id` | `BIGSERIAL` | `PK` | Khóa chính tự tăng |
| `event_id` | `VARCHAR(128)` | `UK`, `NOT NULL` | Định danh duy nhất chống trùng (`SHA-256[:40]` cho batch hoặc `web_<uuid>` cho live) |
| `user_id` | `VARCHAR(128)` | `NOT NULL` | Mã người dùng phát sinh sự kiện |
| `parent_asin` | `VARCHAR(32)` | `NOT NULL` | Mã sản phẩm tương tác |
| `category` | `VARCHAR(64)` | `NOT NULL` | Ngành hàng |
| `event_type` | `VARCHAR(32)` | `NOT NULL`, `DEFAULT 'review'` | Loại tương tác: `review`, `view`, `click`, `rate`, `buy_sim` |
| `rating` | `DOUBLE PRECISION` | `NULL` | Điểm sao (`1.0` – `5.0`) |
| `review_title` | `TEXT` | `NULL` | Tiêu đề nhận xét |
| `review_text` | `TEXT` | `NULL` | Nội dung nhận xét |
| `verified_purchase` | `BOOLEAN` | `DEFAULT FALSE` | Trạng thái mua xác thực (`TRUE` khi `buy_sim` hoặc từ tập gốc) |
| `helpful_vote` | `INTEGER` | `DEFAULT 0` | Số lượt bình chọn hữu ích |
| `event_time` | `TIMESTAMPTZ` | `NOT NULL` | Thời điểm phát sinh sự kiện |
| `ingestion_time` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT NOW()` | Thời điểm bản ghi đi vào PostgreSQL |
| `data_split` | `VARCHAR(32)` | `NOT NULL`, `DEFAULT 'train_history'` | Phân vùng dữ liệu: `train_history` (< 2022), `test_target` (nửa đầu 2022), `catalog_sample`, `web_live` |
| `flume_synced` | `BOOLEAN` | `NOT NULL`, `DEFAULT TRUE` | `FALSE` khi sự kiện `web_live` đang chờ đẩy sang Apache Flume; `TRUE` sau khi đã flush ra `data/spool/` |
| `flume_batch_id` | `VARCHAR(128)` | `NULL` | Tên batch `.jsonl` đã đồng bộ sang Flume spool |

- **Chỉ mục:**
  - `idx_reviews_user`: `(category, user_id, data_split, event_time DESC)`
  - `idx_reviews_item`: `(category, parent_asin, helpful_vote DESC, event_time DESC)`
  - `idx_reviews_flume_unsynced`: `(flume_synced, event_time ASC) WHERE data_split = 'web_live'`
  - `idx_reviews_web_live`: `(event_time DESC) WHERE data_split = 'web_live'`

---

### 2.4. Bảng `recommendations` — Cache Top-K gợi ý theo mô hình
- **Khóa chính:** `(category, user_id, model_name)`
- **Nguồn nạp:** Precompute từ `bootstrap_warehouse.py` (`popularity`, `unified_warm`), cập nhật kết quả Kaggle từ `pull_champion_models.py` (`content`, `tt2`, `als`), và upsert real-time khi user tương tác trên Web.

| Cột | Kiểu dữ liệu | Ràng buộc / Mặc định | Ý nghĩa |
| :--- | :--- | :--- | :--- |
| `user_id` | `VARCHAR(128)` | `PK`, `NOT NULL` | Mã người dùng |
| `category` | `VARCHAR(64)` | `PK`, `NOT NULL` | Ngành hàng |
| `model_name` | `VARCHAR(32)` | `PK`, `NOT NULL` | Tên mô hình (`popularity`, `unified_warm`, `content`, `tt2`, `als`) |
| `top_items` | `JSONB` | `NOT NULL` | Mảng Top-K phần tử `{parent_asin, rank, score, is_fallback, reason, is_hit}` |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL`, `DEFAULT NOW()` | Thời điểm cập nhật gợi ý gần nhất |
