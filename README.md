# Xây dựng Pipeline Dữ liệu lớn (Big Data) và Đánh giá Hệ thống Gợi ý Sản phẩm Đa ngành trên Bộ dữ liệu Amazon Reviews 2023

**Trường Đại học Công nghệ Thông tin — ĐHQG-HCM**  
**Khoa:** Khoa học và Kỹ thuật Thông tin  
**Môn học:** Dữ liệu lớn (*Big Data*) · **Giảng viên hướng dẫn:** TS. Hà Minh Tân

| Họ và tên | MSSV | Phụ trách chính |
| :--- | :---: | :--- |
| **Lê Đăng Khoa** | `23520740` | Nghiên cứu phương pháp gợi ý, huấn luyện mô hình trên Kaggle GPU và đánh giá thuật toán |
| **Nguyễn Đức Kiên** | `23520800` | Thiết kế kiến trúc hạ tầng Big Data (Docker, HDFS, Flume, PySpark) và xử lý dữ liệu Medallion |
| **Trình Như Hinh** | `23520499` | Xây dựng kho dữ liệu PostgreSQL 16, FastAPI Serving, giao diện Web Demo và đồng bộ sự kiện |

---

## 1. Giới thiệu bài toán và kiến trúc hệ thống

Đồ án giải quyết bài toán gợi ý Top-$K$ sản phẩm tiếp theo theo mốc thời gian (*Next-Item Recommendation*) trên ba ngành hàng có đặc trưng dữ liệu khác biệt của bộ dữ liệu **Amazon Reviews 2023**: **All Beauty** (siêu thưa), **Video Games** (giàu tương tác và văn bản *review*) và **Industrial and Scientific** (danh mục lớn hơn 364 nghìn sản phẩm ứng viên).

Phạm vi dữ liệu chuẩn được khai báo trong [experiment-scope.json](ingestion/manifests/experiment-scope.json), gồm tổng cộng **7,14 GB (6,65 GiB) JSONL thô** với **10.509.148** dòng *review* và **677.423** bản ghi *metadata*. Toàn bộ hệ thống được tổ chức thành 4 tầng liên kết:

1. **Tầng lưu trữ thô & thu thập sự kiện (Bronze):** Cụm HDFS `hadoop-demo` (`1 NameNode + 3 DataNodes`, `replication = 1`), nạp lô trực tiếp (*Direct HDFS Put*) kèm kiểm chứng SHA-256 và nhánh **Apache Flume** (`SpoolDir → File Channel → HDFS Sink`) thu thập luồng sự kiện `web_events`.
2. **Tầng làm sạch & chuẩn hóa dữ liệu (Silver & Gold — PySpark 3.5.6):** Vận hành ổn định trong giới hạn `2 CPU / 2 GiB RAM` cục bộ; khử trùng lặp *canonical JSON* SHA-256 thu được **10.395.239** *reviews* sạch (`4,14 GiB` Parquet Snappy, `0` dòng lỗi cấu trúc, `0` OOM); tách tập theo mốc thời gian cố định chống *data leakage* (Validation nửa đầu 2021, Refit và Test nửa đầu 2022, cửa sổ 181 ngày UTC — [gold_protocol.json](processing/gold_protocol.json)).
3. **Tầng trích xuất ngữ nghĩa & đánh giá mô hình (Kaggle GPU T4 × 2):** Mã hóa văn bản bằng `all-MiniLM-L6-v2` (384 chiều, *chunk-mean pooling*) và chấm điểm *exact full-catalog ranking* cho **10 phương pháp gợi ý** (`Popularity`, `Implicit ALS`, `Content-Based`, `NCF/NeuMF`, `DeepFM D0/D1/D2`, `Two-Tower TT0/TT1/TT2`) trên **519.698** truy vấn kiểm thử (`112.699` truy vấn `warm_full`):

| Ngành hàng | Truy vấn Test (`all` / `warm_full`) | Mô hình chủ lực (`warm_full`) | `warm_full` NDCG@10 | So với `Popularity` |
| :--- | :---: | :--- | :---: | :---: |
| **All Beauty** | `32.466` / `1.751` | `Content-Based (MiniLM 384-d)` | **0,014306** | `0,004061` (**3,52×**) |
| **Video Games** | `161.663` / `36.893` | `Two-Tower TT2 (+Text +History)` | **0,007616** | `0,004979` (**1,53×**) |
| **Industrial & Scientific** | `325.569` / `74.055` | `Implicit ALS (128 factors)` | **0,007736** | `0,006026` (**1,28×**) |

4. **Tầng Kho dữ liệu phục vụ & Ứng dụng Web Demo:** Kho dữ liệu **PostgreSQL 16** (`rcm_warehouse`, 4 bảng `items`, `users`, `reviews`, `recommendations`), backend **FastAPI** định tuyến mô hình chủ lực theo từng ngành kết hợp cập nhật trọng số tương tác tức thời theo phiên, giao diện **React + Vite + Tailwind** và cầu nối đồng bộ sự kiện trực tuyến qua Flume về lại HDFS `/project/raw/web_events/v1`.

---

## 2. Hướng dẫn dựng lại và khởi chạy hệ thống

> **Lưu ý môi trường:** Toàn bộ lệnh PowerShell bên dưới chạy trên **Host Windows PowerShell** tại thư mục gốc của repo (`project/`). Yêu cầu cài sẵn **Docker Desktop** (bật WSL2 backend), **Python >= 3.10** và **Node.js >= 18**.

### Bước 0. Chuẩn bị biến môi trường và cài đặt thư viện cục bộ

~~~powershell
# 1. Tạo tệp cấu hình môi trường Docker (nếu chưa có)
if (-not (Test-Path .env)) { Copy-Item .env.example .env }

# 2. Cài đặt thư viện Python cho tầng Serving API, nạp kho PostgreSQL và kiểm thử
pip install -r requirements.txt
# (Nếu tải mới dữ liệu thô từ Hugging Face: pip install -r ingestion/requirements-download.txt)

# 3. Cài đặt gói giao diện Web React/Vite
Push-Location apps/web
npm install
Pop-Location
~~~

### Bước 1. Khởi động cụm HDFS (1 NameNode + 3 DataNodes) và nạp dữ liệu Bronze

~~~powershell
# Kiểm tra cấu hình Compose và khởi động cụm HDFS
docker compose -f compose.yaml -f compose.datanodes.yaml config --quiet
docker compose -f compose.yaml -f compose.datanodes.yaml up -d namenode datanode1 datanode2 datanode3 hdfs-init

# Kiểm tra trạng thái các DataNode trong container NameNode
docker compose exec -T namenode hdfs dfsadmin -report
~~~

*(Nếu dựng mới hoàn toàn từ máy chưa có dữ liệu gốc trên HDFS: dùng `python ingestion/scripts/download_amazon_hf.py` để tải dữ liệu về `data/staging/` rồi đẩy lên HDFS qua `& ./ingestion/scripts/Put-AmazonRaw.ps1`. Xem chi tiết tại [docs/data-management.md](docs/data-management.md) và [docs/operations.md](docs/operations.md)).*

### Bước 2. Chạy pipeline xử lý dữ liệu PySpark cục bộ (EDA → Silver → Gold)

Các wrapper PowerShell tự đóng gói container PySpark giới hạn `2 CPU / 2 GiB RAM`, giám sát dung lượng đĩa trống và ghi `manifest.json` kèm mã băm SHA-256. Chạy tuần tự từng ngành hàng (`All_Beauty`, `Video_Games`, `Industrial_and_Scientific`), không chạy song song hai tiến trình Spark cùng lúc:

~~~powershell
# 1. Phân tích dữ liệu khám phá (EDA) trên dữ liệu gốc
& ./tools/eda/Run-Eda.ps1 -Category All_Beauty

# 2. Làm sạch, khử trùng lặp và chuẩn hóa sang tầng Silver (Parquet Snappy)
& ./tools/silver/Run-Silver.ps1 -Category All_Beauty

# 3. Tạo tập huấn luyện, truy vấn, nhãn và gói văn bản sạch ở tầng Gold
& ./tools/gold/Run-Gold.ps1 -Category All_Beauty
~~~

### Bước 3. Huấn luyện và đánh giá trên môi trường đám mây (Kaggle GPU T4 × 2)

Các notebook thực thi trên Kaggle nằm trong thư mục `notebooks/`:
- Trích xuất *embedding* văn bản `all-MiniLM-L6-v2`: [05_kaggle_text_embeddings.ipynb](notebooks/05_kaggle_text_embeddings.ipynb) (đọc kiểm tra local: [06_download_read_embeddings.ipynb](notebooks/06_download_read_embeddings.ipynb)).
- Huấn luyện & chấm điểm toàn danh mục: [07 ALS](notebooks/07_kaggle_als_full.ipynb), [08 Content-Based](notebooks/08_kaggle_content_based.ipynb), [09 NCF/NeuMF](notebooks/09_kaggle_ncf.ipynb), [10 DeepFM D0–D2](notebooks/10_kaggle_deepfm.ipynb), [11 Two-Tower TT0–TT2](notebooks/11_kaggle_two_tower.ipynb).
- Tổng hợp kết quả thực nghiệm 3 ngành: [12 All Beauty](notebooks/12_kaggle_benchmark_all_beauty.ipynb), [13 Video Games](notebooks/13_kaggle_benchmark_video_games.ipynb), [14 Industrial](notebooks/14_kaggle_benchmark_industrial.ipynb), kéo kết quả về local qua `python tools/gold/Pull-KaggleBenchmark.py`.

**Tài nguyên kết quả sau huấn luyện trên Kaggle (Mô hình chủ lực & Notebook tổng hợp):**

| Ngành hàng | Dataset mô hình chủ lực (Kaggle) | Notebook tổng hợp Benchmark (Kaggle) |
| :--- | :--- | :--- |
| **All Beauty** | `Content-Based (MiniLM-L6-v2)`: [gold-content-results-all-beauty-v1](https://www.kaggle.com/datasets/thoandanh/gold-content-results-all-beauty-v1) | [all-beauty-benchmark](https://www.kaggle.com/code/thoandanh/all-beauty-benchmark) |
| **Video Games** | `Two-Tower TT2`: [gold-tt2-results-video-games](https://www.kaggle.com/datasets/thoandanh/gold-tt2-results-video-games) | [video-games-benchmark](https://www.kaggle.com/code/thoandanh/video-games-benchmark) |
| **Industrial & Scientific** | `Implicit ALS (128-d)`: [gold-als-results-industrial-and-scientific-v1](https://www.kaggle.com/datasets/thoandanh/gold-als-results-industrial-and-scientific-v1) | [benchmark-industry](https://www.kaggle.com/code/thoandanh/benchmark-industry) |

### Bước 4. Khởi chạy hệ thống Serving & Web Demo

**Cách 1 — Chạy tự động toàn bộ bằng 1 lệnh ([Start-Demo.ps1](Start-Demo.ps1)):**

~~~powershell
# Tự bật PostgreSQL 16 + HDFS + Flume, tự nạp kho dữ liệu nếu trống, bật FastAPI (8000) và React UI (5173)
& ./Start-Demo.ps1

# Nếu chỉ cần chạy nhanh PostgreSQL + API + Web (tạm bỏ qua cụm HDFS/Flume):
& ./Start-Demo.ps1 -SkipHadoop

# Nếu muốn nạp mới lại hoàn toàn 4 bảng PostgreSQL từ dữ liệu Gold:
& ./Start-Demo.ps1 -Bootstrap

# (Nếu dựng trên máy mới sau khi bootstrap xong, tải 3 mô hình chủ lực từ Kaggle để đồng bộ Top-20 vào PostgreSQL)
python -X utf8 tools/warehouse/pull_champion_models.py

# Xóa nhanh các tương tác bấm thử (web_live) trong 1 giây khi đang chạy Demo:
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/api/session/reset"
~~~

*(Lưu ý: bước `pull_champion_models.py` chỉ cần chạy 1 lần sau khi bootstrap kho dữ liệu trên máy mới do `artifacts/serving/` nằm trong `.gitignore`; nếu bỏ qua, FastAPI sẽ tự động dùng nhánh dự phòng cục bộ `CF + TF-IDF`.)*

**Cách 2 — Chạy tách riêng từng cửa sổ PowerShell (để xem log trực tiếp):**

~~~powershell
# Cửa sổ 1: Bật PostgreSQL 16 và Apache Flume đồng bộ web_events
docker compose -f compose.yaml -f compose.datanodes.yaml -f compose.demo.yaml up -d postgres hdfs-init flume
# (Chỉ chạy 2 dòng dưới ở lần đầu sau khi dựng mới PostgreSQL để nạp dữ liệu và tải mô hình chủ lực từ Kaggle)
python -X utf8 tools/warehouse/bootstrap_warehouse.py
python -X utf8 tools/warehouse/pull_champion_models.py

# Cửa sổ 2: Chạy FastAPI Serving Backend (cổng 8000)
python -m uvicorn apps.api.main:app --host 127.0.0.1 --port 8000 --reload

# Cửa sổ 3: Chạy giao diện React Vite (cổng 5173)
cd apps/web
npm run dev -- --host 127.0.0.1 --port 5173
~~~

Các địa chỉ truy cập sau khi khởi chạy:
- **Giao diện Web Demo:** http://127.0.0.1:5173
- **Tài liệu API (Swagger UI):** http://127.0.0.1:8000/docs
- **Giao diện quản trị HDFS NameNode:** http://127.0.0.1:9870
- **Kết nối PostgreSQL 16 (DBeaver / pgAdmin):** `127.0.0.1:5432` · DB `rcm_warehouse` · User `bigdata` · Password `bigdata_rcm`

---

## 3. Cấu trúc thư mục và tài liệu kỹ thuật

| Thư mục | Vai trò |
| :--- | :--- |
| `infrastructure/` | Dockerfile và cấu hình cho Hadoop/HDFS, Apache Flume, PySpark |
| `ingestion/` | Phạm vi dữ liệu (`experiment-scope.json`), manifests và script tải/nạp dữ liệu thô |
| `processing/` | Mã nguồn xử lý tầng Silver (`silver.py`), tầng Gold (`gold.py`), xuất Kaggle (`gold_kaggle.py`) và cấu hình mốc cắt |
| `notebooks/` | Notebook EDA, trích xuất *embedding*, huấn luyện 9 mô hình cá nhân hóa và tổng hợp thực nghiệm |
| `apps/api/` | FastAPI Serving Backend, bộ gợi ý theo ngành hàng, kết nối PostgreSQL và cầu nối đồng bộ Flume |
| `apps/web/` | Ứng dụng giao diện Web Demo (React + Vite + Tailwind CSS) |
| `tools/` | Bộ script điều phối PowerShell và Python (`eda/`, `silver/`, `gold/`, `warehouse/`, `maintenance/`) |
| `tests/` | Tập dữ liệu mẫu (*fixtures*) và bộ kiểm thử tự động (`pytest -q`) cho toàn bộ các chặng |
| `docs/` | Tài liệu thiết kế kiến trúc, schema, xử lý dữ liệu và hướng dẫn vận hành từng tầng |

### Tài liệu tham chiếu chi tiết trong `docs/`

- Kiến trúc tổng thể hệ thống: [docs/architecture.md](docs/architecture.md)
- Thiết kế schema PostgreSQL 16 (4 bảng & ERD): [docs/database-schema.md](docs/database-schema.md), [tools/warehouse/schema.sql](tools/warehouse/schema.sql)
- Quản lý dữ liệu, nạp lô HDFS & Flume: [docs/data-management.md](docs/data-management.md)
- Phân tích EDA, tầng Silver & tầng Gold: [docs/eda.md](docs/eda.md), [docs/silver.md](docs/silver.md), [docs/gold.md](docs/gold.md)
- Kế hoạch huấn luyện & đánh giá mô hình trên Kaggle: [docs/kaggle-recommendation-plan.md](docs/kaggle-recommendation-plan.md)
- Vận hành cụm Docker, xử lý sự cố và bảo trì: [docs/operations.md](docs/operations.md)
