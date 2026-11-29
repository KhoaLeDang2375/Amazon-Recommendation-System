# Đồ án Big Data — Hệ thống Gợi ý Sản phẩm Amazon Reviews 2023

## Bài toán và dữ liệu

Khi danh mục sản phẩm và lượng đánh giá tăng, người dùng khó tìm được sản phẩm phù hợp; hệ thống gợi ý hỗ trợ cá nhân hóa việc lựa chọn và khám phá sản phẩm. Đề tài xây dựng pipeline Big Data đầu-cuối (`Bronze → Silver → Gold → Warehouse & Serving`) để khai thác dữ liệu đánh giá và thông tin sản phẩm thuộc ba ngành hàng **All Beauty**, **Video Games** và **Industrial and Scientific** của bộ dữ liệu **Amazon Reviews 2023**.

Phạm vi chuẩn nằm trong [experiment-scope.json](ingestion/manifests/experiment-scope.json): ba ngành hàng, hai bảng `reviews` và `metadata`, tổng **7.136.947.646 bytes (~7,14 GB / 6,65 GiB JSONL không nén)** gồm **10.509.148** dòng review thô và **677.423** bản ghi metadata. Quy mô thực nghiệm này chạy trên cụm Docker đơn máy chủ (`1 NameNode + 3 DataNodes`, replication 1) kết hợp huấn luyện/benchmark trên Kaggle GPU T4 × 2; chưa phải bằng chứng benchmark mở rộng trên nhiều máy vật lý.

## Trạng thái hiện tại (Hoàn thiện pipeline, benchmark & ứng dụng Demo)

- **Hạ tầng lưu trữ & Ingestion (Bronze):** Cụm HDFS `hadoop-demo` (`1 NameNode + 3 DataNodes`, replication 1), nhánh nhập lô trực tiếp (`staging → direct HDFS put → raw`) và nhánh **Apache Flume** (`SpoolDir → File Channel → HDFS Sink`) phục vụ metadata Video Games và luồng sự kiện trực tiếp `web_events`.
- **EDA & Khóa giao thức đánh giá:** Ba lượt EDA full-category hoàn tất ngày 14/10/2026; EDA bổ sung trên Silver (18/10/2026) và Cutoff Study trên toàn bộ 27 tổ hợp (30/10/2026) đã khóa giao thức chống rò rỉ thời gian `fixed_origin_first_next_all_reviews_6m_v1` ([gold_protocol.json](processing/gold_protocol.json)): validation nửa đầu 2021 (`[2021-01-01, 2021-07-01)`), refit trước 2022 và test nửa đầu 2022 (`[2022-01-01, 2022-07-01)`), cùng cửa sổ 181 ngày UTC.
- **Tầng Silver (Parquet Snappy trên HDFS):** Hoàn tất cả ba ngành ngày 16/10/2026 — **10.395.239** reviews sạch, **677.423** dòng catalog, loại **113.909** bản sao chính xác (*exact dedup*), `quarantine = 0`, tổng **~4,14 GiB** Parquet, đã đối soát read-back và `fsck HEALTHY`. Xem [silver.md](docs/silver.md).
- **Tầng Gold & Embeddings ngữ nghĩa:** Hoàn tất Gold G0–G2 (`~6,75 GB` Parquet + gói text v2 `title + description`), xuất Kaggle Training Dataset `thoandanh/gold-training-v2` và mã hóa văn bản sản phẩm/review bằng `sentence-transformers/all-MiniLM-L6-v2` (384 chiều, chuẩn hóa L2) trên Kaggle GPU T4 × 2. Xem [gold.md](docs/gold.md).
- **Huấn luyện & Benchmark đầy đủ (10 phương pháp × 3 ngành):** Hoàn tất đánh giá exact full-catalog ranking (không sampled negatives) cho **9 mô hình + Popularity baseline** (`ALS`, `Content`, `NCF/NeuMF`, `DeepFM D0/D1/D2`, `Two-Tower TT0/TT1/TT2`) trên **519.698** test queries (`112.699` warm-full queries), kéo đầy đủ `22/22` artifacts/ngành (`err=0`) về local qua `Pull-KaggleBenchmark.py`:

| Ngành hàng | Test Queries (`all` / `warm_full`) | Mô hình Champion (`warm_full`) | `warm_full` NDCG@10 | So với Popularity (`warm_full`) |
| --- | :---: | :--- | :---: | :---: |
| **All Beauty** | `32.466` / `1.751` | `Content-Based (MiniLM 384-d)` | **0.014306** | `0.004061` (**3,52×**) |
| **Video Games** | `161.663` / `36.893` | `Two-Tower TT2 (+Text +History)` | **0.007616** | `0.004979` (**1,53×**) |
| **Industrial & Scientific** | `325.569` / `74.055` | `Implicit ALS (128 factors)` | **0.007736** | `0.006026` (**1,28×**) |

- **Kho dữ liệu Phục vụ, API & Ứng dụng Web Demo:**
  - **PostgreSQL 16 (`rcm_warehouse`):** 4 bảng `users`, `items`, `reviews`, `recommendations` khai báo trong [compose.demo.yaml](compose.demo.yaml) và [schema.sql](tools/warehouse/schema.sql); chi tiết ERD tại [database-schema.md](docs/database-schema.md).
  - **FastAPI Serving (`apps/api/`):** Phục vụ gợi ý Cold-Start (Popularity fallback) và Warm Champion theo từng ngành (`Content`, `TT2`, `ALS`), cập nhật cá nhân hóa tức thời theo tương tác Web và tích hợp **Flume Bridge** đồng bộ sự kiện `web_live` sang `data/spool/` → HDFS `/project/raw/web_events/v1`.
  - **Web Storefront (`apps/web/`):** Giao diện React + Vite + Tailwind gồm cửa hàng gợi ý (`StorefrontView`), chi tiết & đánh giá sản phẩm (`ItemDetailDrawer`), bảng phân tích kết quả benchmark (`BenchmarkView`) và giám sát luồng Flume (`FlumePipelineView`).
- **Báo cáo đồ án:** Đề cương chi tiết 7 mục (chuẩn IEEE) đã được cập nhật tại [docs/report-outline.md](docs/report-outline.md) để nhóm rà soát và duyệt.

---

## Bắt đầu nhanh — PowerShell host

Chạy tại Git root **project/**; không chạy script tương đối từ `C:/Windows/system32`.

### 1. Kiểm tra và khởi động hạ tầng HDFS

~~~powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose -f compose.yaml -f compose.datanodes.yaml config --quiet
docker compose -f compose.yaml -f compose.datanodes.yaml ps -a
~~~

Nếu các container HDFS đang dừng:

~~~powershell
docker compose -f compose.yaml -f compose.datanodes.yaml start namenode datanode1 datanode2 datanode3
docker compose exec -T namenode hdfs dfsadmin -report
~~~

Không thay volume hoặc giảm số DataNode để tiết kiệm RAM. Hướng dẫn clone mới/build nằm trong [operations.md](docs/operations.md); tải/nhập dữ liệu trong [data-management.md](docs/data-management.md).

### 2. Chạy lại batch EDA / Silver / Gold (khi cần)

~~~powershell
& ./tools/eda/Run-Eda.ps1 -Category All_Beauty
~~~

Wrapper kiểm tra tài nguyên, lưu log và dọn container sở hữu. Xem [eda.md](docs/eda.md), [silver.md](docs/silver.md), [gold.md](docs/gold.md) trước khi chạy; không bật notebook và Spark batch đồng thời.

### 3. Khởi chạy hệ thống Demo (PostgreSQL + Flume + FastAPI + React)

~~~powershell
# Khởi động PostgreSQL 16 và nhánh Flume đồng bộ web_events
docker compose -f compose.yaml -f compose.datanodes.yaml -f compose.demo.yaml up -d postgres flume

# Terminal 1 — FastAPI Serving Backend (cổng 8000)
uvicorn apps.api.main:app --host 127.0.0.1 --port 8000 --reload

# Terminal 2 — React Web Storefront (cổng 5173)
cd apps/web
npm install
npm run dev
~~~

---

## Tài liệu và cấu trúc thư mục

### Các notebook huấn luyện & phân tích trên Kaggle
- Encoding ngữ nghĩa: [05_kaggle_text_embeddings.ipynb](notebooks/05_kaggle_text_embeddings.ipynb), tải/đọc local: [06_download_read_embeddings.ipynb](notebooks/06_download_read_embeddings.ipynb).
- Huấn luyện mô hình: [07 ALS](notebooks/07_kaggle_als_full.ipynb), [08 Content-based](notebooks/08_kaggle_content_based.ipynb), [09 NCF/NeuMF](notebooks/09_kaggle_ncf.ipynb), [10 DeepFM D0/D1/D2](notebooks/10_kaggle_deepfm.ipynb), [11 Two-Tower TT0/TT1/TT2](notebooks/11_kaggle_two_tower.ipynb).
- Tổng hợp Benchmark RQ1–RQ7: [12 All Beauty](notebooks/12_kaggle_benchmark_all_beauty.ipynb), [13 Video Games](notebooks/13_kaggle_benchmark_video_games.ipynb), [14 Industrial and Scientific](notebooks/14_kaggle_benchmark_industrial.ipynb).

### Bản đồ tài liệu chính

| Nội dung | Điểm đọc chính |
| --- | --- |
| Đề cương báo cáo đồ án (7 mục, chuẩn IEEE) | [report-outline.md](docs/report-outline.md) |
| Kiến trúc hệ thống và sơ đồ tổng quan | [architecture.md](docs/architecture.md), [Big Data Architecture Infographic.png](docs/Big%20Data%20Architecture%20Infographic.png) |
| Database Schema PostgreSQL 16 (4 bảng & ERD) | [database-schema.md](docs/database-schema.md), [schema.sql](tools/warehouse/schema.sql) |
| Scope, tải dữ liệu, ingestion, manifests & retention | [data-management.md](docs/data-management.md) |
| Đặc tả EDA, Model Readiness & khóa Cutoff | [eda.md](docs/eda.md) |
| Phân tích EDA và thiết kế processing/Gold | [processing.md](docs/processing.md) |
| Code, vận hành và kết quả Silver | [silver.md](docs/silver.md) |
| Hợp đồng Gold G0–G2, Kaggle text & Dataset export | [gold.md](docs/gold.md) |
| Kế hoạch & vận hành mô hình + Benchmark Kaggle | [kaggle-recommendation-plan.md](docs/kaggle-recommendation-plan.md) |
| Khởi động/dừng, DataNodes, xử lý lỗi và bảo trì | [operations.md](docs/operations.md) |
| Bằng chứng kiểm chứng theo ngày | [history.md](docs/history.md) |
| Điều hướng source và Graphify | [project-map.md](docs/project-map.md), [graphify.md](docs/graphify.md) |
| Fixture và kiểm thử | [tests/README.md](tests/README.md) |
| Hồ sơ đợt dọn repo pha 0–6 | [KE_HOACH_DON_DEP_REPO.md](docs/KE_HOACH_DON_DEP_REPO.md) |

### Cấu trúc thư mục

| Thư mục | Vai trò |
| --- | --- |
| `infrastructure/` | Dockerfile, cấu hình Hadoop/HDFS, Flume, Spark, Graphify |
| `ingestion/` | Scope (`experiment-scope.json`), manifests và script tải/nhập |
| `processing/` | Producer Silver (`silver.py`), Gold (`gold.py`), export Kaggle (`gold_kaggle.py`), contract & protocol |
| `notebooks/` | Notebook EDA, pilot ALS, mã hóa embedding, train 9 mô hình & benchmark RQ1–RQ7 |
| `apps/api/` | FastAPI Serving Backend, Champion recommender, Benchmark reader, PostgreSQL pool & Flume bridge |
| `apps/web/` | Ứng dụng React + Vite + Tailwind (Storefront, BenchmarkView, FlumePipelineView) |
| `tools/` | Runner PowerShell/Python cho `eda/`, `silver/`, `gold/`, `warehouse/`, `graphify/`, `maintenance/` |
| `tests/` | Fixture nhỏ và kiểm thử tự động (ingestion, EDA, Silver, Gold, neural, benchmark, demo system) |
| `docs/` | Tài liệu kỹ thuật, sơ đồ kiến trúc/ERD và đề cương báo cáo |
| `graphify-out/` | Bản đồ điều hướng codebase được sinh từ Graphify |
| `data/`, `outputs/`, `artifacts/` | Dữ liệu local, kết quả benchmark/EDA, serving artifacts (không commit payload lớn) |

---

## Làm việc cùng nhóm

Commit code, cấu hình, manifest quản lý, tài liệu, fixture nhỏ và graph. Dữ liệu lớn, Docker volumes, `.env`, token, output và model payload không đi cùng Git/image. Backup notebook trước khi bỏ output; kiểm tra cả source cells để tránh đưa token vào Git. Dùng `git status`/`git diff` và chọn file có chủ đích; không stage toàn bộ dữ liệu.

Các hướng dẫn an toàn về Git, notebook, replication và khôi phục nằm trong [operations.md](docs/operations.md).
