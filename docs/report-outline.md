# Đề cương chi tiết Báo cáo Đồ án Môn học

**Tên đề tài dự kiến:** *Xây dựng Pipeline Dữ liệu lớn (Big Data) và Đánh giá Hệ thống Gợi ý Sản phẩm Đa ngành trên Bộ dữ liệu Amazon Reviews 2023*

> [!NOTE]
> **Thông số thiết kế đề cương (bản trình nhóm xem xét & duyệt):**
> - **Cấu trúc:** Bám sát đúng **7 mục** theo yêu cầu đề bài; đặt *Phân tích bộ dữ liệu áp dụng & EDA* tại tiểu mục **5.1**; bổ sung **Phụ lục** cho bảng/hình chi tiết từng ngành.
> - **Tỷ trọng:** Cân bằng hai trụ cột (~**45%** Hạ tầng Big Data Medallion & Hệ thống Serving/Web Demo + ~**55%** Phương pháp gợi ý, Giao thức đánh giá & Benchmark RQ1–RQ7).
> - **Quy mô & định dạng:** Báo cáo đồ án đầy đủ **45–55 trang** (Word/LaTeX), trích dẫn chuẩn **IEEE** (`[1]`, `[2]`, ...), trình bày rõ công thức toán học và chọn lọc ~14–16 hình vẽ + ~14 bảng số liệu đắt giá nhất vào chính văn.

---

## Trang đầu & Các danh mục (~4–5 trang)
- Trang bìa, Lời cảm ơn, Tóm tắt (Abstract — tiếng Việt & tiếng Anh), Mục lục.
- Danh mục hình vẽ (List of Figures), Danh mục bảng biểu (List of Tables), Danh mục từ viết tắt (`HDFS`, `ETL`, `EDA`, `ALS`, `NCF`, `NeuMF`, `DeepFM`, `Two-Tower`, `BPR`, `NDCG`, `CI`, `ERD`, `API`).

---

## MỤC 1. PHẠM VI BÀI TOÁN (~3 trang)

### 1.1. Phát biểu bài toán (Problem Formulation)
- **Bài toán cốt lõi:** Xếp hạng Top-K sản phẩm cho bài toán *Next-Item Interaction Prediction* (dự đoán sản phẩm người dùng sẽ tương tác/viết review tiếp theo tại mốc thời gian cố định $t_0$).
- **Định nghĩa hình thức:** Tập người dùng $\mathcal{U}$, tập sản phẩm ứng viên $\mathcal{I}_{\text{cand}}$ (cấp `parent_asin`), chuỗi lịch sử tương tác quá khứ $\mathcal{H}_u(t_0) = \{(i, r, x_{\text{rev}}, t) : t < t_0\}$, đáp án tương tác kế tiếp đầu tiên $\mathcal{L}_u(t_0) \subseteq \mathcal{I}$ trong cửa sổ $[t_0, t_0 + \Delta t)$, hàm xếp hạng $f_\theta(u, i \mid \mathcal{H}_u(t_0), x_i)$.
- **Phân biệt rõ đầu vào và nhãn (ground truth):** Mọi đánh giá (không lọc `rating >= 4` hay `verified_purchase = true`) đều là sự kiện tương tác; rating/văn bản đánh giá quá khứ đóng vai trò **đặc trưng đầu vào**, không bị trộn lẫn với nhãn mục tiêu.

### 1.2. Phạm vi dữ liệu, hệ thống và giới hạn thực nghiệm
- **Phạm vi dữ liệu ([experiment-scope.json](../ingestion/manifests/experiment-scope.json)):** 3 ngành hàng đại diện cho 3 hình thái dữ liệu khác nhau trong **Amazon Reviews 2023**:
  1. `All_Beauty` (ngành làm đẹp — siêu thưa, 93,22% user chỉ tương tác 1 sản phẩm, nội dung sản phẩm giàu ngữ nghĩa).
  2. `Video_Games` (ngành giải trí — cấu trúc cộng tác dày, văn bản review dài nhất).
  3. `Industrial_and_Scientific` (ngành công nghiệp & khoa học — danh mục khổng lồ 427k metadata / 364k candidates, nhu cầu chuyên biệt).
- **Phạm vi kỹ thuật:**
  - *Tầng Big Data cục bộ (Docker Compose):* HDFS (`1 NameNode + 3 DataNodes`, replication 1), Apache Flume, PySpark 3.5.6 (`local[2]`, 2 GiB RAM), kiến trúc Medallion (`Bronze → Silver → Gold`).
  - *Tầng Huấn luyện & Benchmark đám mây (Kaggle GPU T4 × 2):* Mã hóa ngữ nghĩa `all-MiniLM-L6-v2` (384-d) và đánh giá đầy đủ **9 mô hình + Popularity baseline** trên toàn bộ tập ứng viên (*exact full-catalog ranking*).
  - *Tầng Kho dữ liệu & Ứng dụng Demo:* PostgreSQL 16 (`rcm_warehouse`, 4 bảng), FastAPI Serving (Champion model theo từng ngành), React/Vite Web Storefront & luồng đồng bộ sự kiện trực tiếp (`Web → PostgreSQL → Flume → HDFS`).
- **Giới hạn công bố minh bạch:** Cụm HDFS 3 DataNode chạy trên cùng một máy chủ vật lý (chưa đo benchmark mở rộng đa máy chủ); metadata sản phẩm là bản chụp tĩnh (*static snapshot*); bài toán huấn luyện độc lập theo từng `source_category`.

---

## MỤC 2. ĐỘNG LỰC CHỌN ĐỀ TÀI VÀ TIỀM NĂNG ỨNG DỤNG (~3 trang)

### 2.1. Động lực từ bài toán thực tiễn và thách thức Big Data
- **Quá tải thông tin trong Thương mại điện tử:** Khi danh mục đạt hàng trăm nghìn sản phẩm và hàng chục triệu đánh giá, tìm kiếm thủ công kém hiệu quả; hệ thống gợi ý quyết định tỷ lệ chuyển đổi và trải nghiệm khám phá sản phẩm dài hạn (*long-tail discovery*).
- **Khoảng cách giữa nghiên cứu học thuật và thực tế sản xuất:**
  - Nhiều nghiên cứu cũ lọc mạnh `5-core` hoặc chia ngẫu nhiên (*random split*), loại bỏ 73%–98% người dùng thật và vô tình tạo rò rỉ tương lai (*look-ahead bias*).
  - Trong thực tế, **73%–91%** truy vấn tương lai rơi vào nhóm **Cold-Start User**, đòi hỏi kiến trúc lai (*Personalized Model + Fallback*) và tách bạch đánh giá theo từng phân tầng lịch sử (*cohort stratification*).
- **Nhu cầu xử lý dữ liệu lớn trọn vòng đời:** Không chỉ dừng ở notebook huấn luyện mô hình trên tệp CSV nhỏ, mà cần chuỗi xử lý chuẩn kỹ nghệ dữ liệu lớn (kiểm toàn SHA-256, chống trùng lặp, cách ly dữ liệu lỗi `quarantine`, quản trị manifest, và vòng phản hồi sự kiện trực tuyến).

### 2.2. Tiềm năng ứng dụng và giá trị đóng góp của đề tài
- **Tiềm năng thực tiễn:** Khung thiết kế *per-category Champion routing* (chọn mô hình tốt nhất phù hợp mật độ từng ngành hàng: Content cho ngành siêu thưa, Two-Tower Hybrid cho ngành giải trí, Implicit ALS cho danh mục công nghiệp khổng lồ) kết hợp luồng thu thập sự kiện thời gian thực qua Flume có thể áp dụng trực tiếp cho các sàn TMĐT đa ngành.
- **Đóng góp chính của đồ án (3 điểm chốt):**
  1. Xây dựng hoàn chỉnh pipeline Big Data 4 tầng (`Bronze → Silver → Gold → Serving/Warehouse`) có kiểm chứng toàn vẹn dữ liệu và chống rò rỉ thời gian nghiêm ngặt.
  2. Thực nghiệm có hệ thống **10 phương pháp** (Baseline, MF, Content, Neural ID, DeepFM & Two-Tower Ablation) trên **3 ngành hàng** (tổng **519.698** truy vấn test) với kiểm định thống kê *Paired Bootstrap 95% CI*, phát hiện hiện tượng **Popularity Collapse** ở các mô hình Neural thuần ID.
  3. Triển khai hoàn chỉnh hệ thống Serving & Web Demo kết nối hai chiều với PostgreSQL 16 và Apache Flume/HDFS.

---

## MỤC 3. CÁC NGHIÊN CỨU LIÊN QUAN (~5–6 trang)

> [!TIP]
> Tổ chức theo **3 trụ cột tài liệu xuất bản** và kết thúc bằng **Bảng tổng hợp so sánh & Khoảng trống nghiên cứu (Research Gap)** dẫn thẳng sang Mục 4.

### 3.1. Nền tảng lưu trữ, xử lý dữ liệu lớn và kiến trúc Medallion
- Hệ thống tệp phân tán **HDFS** (Shvachko et al., IEEE MSST 2010 `[1]`) và cơ chế tách biệt NameNode/DataNode, lưu trữ khối lớn.
- Xử lý phân tán trong bộ nhớ **Apache Spark** & **Spark SQL / Parquet** (Zaharia et al., Commun. ACM 2016 `[2]`; Armbrust et al., SIGMOD 2015 `[3]`).
- Thu thập nhật ký/sự kiện tin cậy bằng **Apache Flume** (kiến trúc Source–Channel–Sink đảm bảo bền vững trạng thái) và tư duy **Lakehouse / Kiến trúc Medallion** (`Bronze–Silver–Gold`, Armbrust et al., CIDR 2021 `[4]`).

### 3.2. Sự tiến hóa của các thuật toán Hệ thống Gợi ý
- **Lọc cộng tác phản hồi ẩn (Implicit Feedback MF):**
  - *Implicit ALS* (Hu, Koren & Volinsky, ICDM 2008 `[5]`): biến đổi tương tác ẩn thành độ tin cậy $c_{ui} = 1 + \alpha p_{ui}$.
  - *Bayesian Personalized Ranking — BPR* (Rendle et al., UAI 2009 `[6]`): tối ưu xếp hạng cặp (*pairwise ranking loss*) cho dữ liệu ẩn.
- **Mô hình học sâu tương tác đặc trưng (Deep Interaction Models):**
  - *Neural Collaborative Filtering — NCF/NeuMF* (He et al., WWW 2017 `[7]`): kết hợp GMF và MLP học phi tuyến tương tác user–item.
  - *DeepFM* (Guo et al., IJCAI 2017 `[8]`): chia sẻ embedding giữa thành phần Factorization Machine bậc 2 và mạng sâu MLP.
- **Kiến trúc truy xuất hai tháp cho quy mô lớn (Two-Tower / Dual-Encoder):**
  - *YouTube DNN* (Covington et al., RecSys 2016 `[9]`) và *Sampling-Bias-Corrected Neural Modeling / Two-Tower* (Yi et al., RecSys 2019 `[10]`): tách độc lập User Tower và Item Tower để truy xuất nhanh bằng tích vô hướng.
- **Các cảnh báo phương pháp luận đánh giá RecSys:**
  - Sai lệch khi đánh giá bằng sampled negatives (Krichene & Rendle, KDD 2020 `[11]`) và vấn đề tái lập/so sánh công bằng với baseline đơn giản (Dacrema et al., RecSys 2019 `[12]`).

### 3.3. Khai thác ngữ nghĩa văn bản và Benchmark Amazon Reviews 2023 (BLaIR)
- **Biểu diễn câu hiệu quả:** *Sentence-BERT* (Reimers & Gurevych, EMNLP 2019 `[13]`) và mô hình chưng cất gọn nhẹ *MiniLM* (Wang et al., NeurIPS 2020 `[14]`) cho bài toán mã hóa văn bản sản phẩm/đánh giá ở quy mô hàng triệu bản ghi.
- **Bộ dữ liệu Amazon Reviews 2023 & Bài báo BLaIR** (Hou et al., 2024, `arXiv:2403.03952v2` `[15]`): cầu nối ngôn ngữ–sản phẩm bằng LLM encoders lớn kết hợp *UniSRec* (Hou et al., KDD 2022 `[16]`) và *AlphaRec*.
- **Phân tích khác biệt cốt lõi với BLaIR:** BLaIR hướng tới đánh giá năng lực LLM encoder lớn trên tập đã thu hẹp `user >= 2` (Table 3) và chia ngẫu nhiên `4:3:3` cho CF; chưa phản ánh áp lực **73%–91% Cold-Start thực tế** theo thời gian cố định và chi phí triển khai hệ thống Big Data đầu-cuối.

### 3.4. Bảng tổng hợp so sánh và Khoảng trống nghiên cứu (Research Gap)
- **Bảng 3.1:** So sánh các công trình tiêu biểu theo 6 tiêu chí: *Quy mô dữ liệu & lọc k-core*, *Cách chia tập (Random vs Fixed-Origin Temporal)*, *Đánh giá toàn catalog (Exact vs Sampled)*, *Tích hợp văn bản + lịch sử chống rò rỉ*, *Đo Popularity Collapse & Chi phí Pareto*, *Hạ tầng Big Data + Serving thực tế*.

---

## MỤC 4. PHƯƠNG PHÁP DÀNH CHO BÀI TOÁN — TRỌNG TÂM (~15–18 trang)

### 4.1. Kiến trúc tổng thể hệ thống Big Data & Serving (End-to-End Architecture)
- **Hình 4.1:** Sơ đồ kiến trúc tổng thể hệ thống ([Big Data Architecture Infographic.png](Big%20Data%20Architecture%20Infographic.png)).
- **Kiến trúc 4 tầng kết nối xuyên suốt:**
  1. **Ingestion & Bronze (Raw):** Tải dữ liệu kèm kiểm chứng SHA-256; hai nhánh nhập liệu: *Direct HDFS Put* cho dữ liệu lô lớn (`7,14 GB` JSONL giữ nguyên byte) và *Apache Flume* (`SpoolDir → File Channel → HDFS Sink`, gom khối 128 MiB) cho luồng metadata/sự kiện web.
  2. **Silver (Cleaned Parquet):** Chuẩn hóa kiểu dữ liệu, timestamp UTC chính xác tới millisecond, khử trùng lặp chính xác (*canonical JSON SHA-256 exact dedup*), tách bảng `reviews_clean`, `catalog`, `quarantine`, `duplicate_audit`, ghi định dạng Parquet Snappy kèm đọc lại đối soát (*read-back validation*) và *atomic rename*.
  3. **Gold (Feature & Experiment Protocol):** Tách bảng theo giao thức thời gian khóa chặt (`train_pairs`, `train_examples`, `queries`, `labels`, `candidates`, `cohorts`, `mappings`), đóng gói văn bản sản phẩm (`title + description`) & review sạch gửi lên Kaggle T4 × 2 mã hóa bằng `all-MiniLM-L6-v2` (chunk-mean 256 token/đoạn, L2-normalized, 384-d).
  4. **Warehouse, Serving API & Web Demo:** Kho phục vụ PostgreSQL 16, máy chủ suy luận FastAPI nạp trọng số Champion theo từng ngành, giao diện React/Vite và cầu nối *Flume Live Bridge* đẩy sự kiện tương tác mới về `/project/raw/web_events/v1`.
- **Quản trị tài nguyên và tính toàn vẹn:** Thiết kế chạy độc lập từng ngành hàng trong giới hạn `2 GiB RAM / 2 CPU`, cơ chế khóa chéo (`.eda.lock`), theo dõi cgroup/VHDX, pin SHA-256 code/manifest xuyên suốt chuỗi xử lý.

### 4.2. Thiết kế giao thức đánh giá chống rò rỉ thời gian (Leakage-Free Evaluation Protocol)
- **Giao thức khóa `fixed_origin_first_next_all_reviews_6m_v1` ([gold_protocol.json](../processing/gold_protocol.json)):**
  - *Validation:* Train `< 2021-01-01 UTC`, đánh giá `[2021-01-01, 2021-07-01)` (181 ngày).
  - *Refit & Test:* Refit `< 2022-01-01 UTC`, đánh giá `[2022-01-01, 2022-07-01)` (181 ngày, cùng mùa).
  - Căn cứ khoa học chọn cửa sổ 6 tháng từ lưới 27 tổ hợp (ngưỡng cỡ mẫu $n \ge \lceil 1.96^2 \times 0.25 / 0.02^2 \rceil = 2.401$ warm-full queries/ngành ở validation).
- **Quy tắc chống rò rỉ nghiêm ngặt (Strict-Before As-Of):**
  - Không lọc `user >= 2` hay `5-core` trên toàn bộ lịch sử (tránh *look-ahead bias*).
  - Với mọi mẫu huấn luyện tích cực `(u, i)` tại mốc `first_pair_time`, toàn bộ đặc trưng lịch sử rating/review của người dùng $u$ chỉ được tổng hợp từ các sự kiện có `timestamp < first_pair_time` (loại trừ cả nhóm đồng thời điểm).
  - Chuẩn hóa đặc trưng số (*scaler*) chỉ fit trên tập train.
- **Không gian ứng viên & Phân tầng báo cáo:**
  - Xếp hạng chính xác (*exact full-catalog ranking*) theo khối (*blocked GPU/CPU Top-K*), tuyệt đối không dùng sampled negatives.
  - Phân tách rõ **`all_queries`** (đo toàn hệ thống kèm *Popularity Fallback*), **`warm_full`** (đo năng lực cá nhân hóa thuần trên người dùng có lịch sử & đáp án thuộc catalog), và các lát cắt **`history_0 / 1 / 2 / 3–4 / ≥5`**, **`target_novel` vs `target_repeat`**.

### 4.3. Chi tiết các phương pháp mô hình gợi ý (9 Mô hình + Baseline)
Trình bày rõ cơ chế, kiến trúc mạng, công thức tính điểm $\hat{y}_{ui}$ và hàm mất mát cho từng họ:

1. **Baseline & Cold-Start Fallback — `Popularity`:** Xếp hạng theo số lượng người dùng riêng biệt tương tác với sản phẩm trong tập train; đảm nhận vai trò cứu cánh (*fallback*) cho mọi truy vấn cold-start.
2. **Matrix Factorization phản hồi ẩn — `Implicit ALS`:**
   - Ma trận thưa CSR nhị phân $p_{ui} \in \{0,1\}$, trọng số tin cậy $c_{ui} = 1 + \alpha p_{ui}$.
   - Tối ưu luân phiên bình phương tối thiểu có điều chuẩn $L_2$:
     $$\min_{X, Y} \sum_{u,i} c_{ui}(p_{ui} - \mathbf{x}_u^\top \mathbf{y}_i)^2 + \lambda \left(\sum_u \|\mathbf{x}_u\|_2^2 + \sum_i \|\mathbf{y}_i\|_2^2\right)$$
   - Chiến lược tìm siêu tham số có ngân sách 5 cấu hình (`A0–A4`: `factors` $\in \{16, 64, 128\}$, $\alpha \in \{1, 10, 40\}$, $\lambda \in \{0.1, 0.01\}$).
3. **Lọc theo nội dung phi tham số — `Content-Based (MiniLM Mean-Distinct)`:**
   - Mã hóa văn bản sản phẩm (`title + description`) thành vector $\mathbf{v}_i \in \mathbb{R}^{384}$ chuẩn hóa $L_2$.
   - Hồ sơ người dùng là trung bình chuẩn hóa các sản phẩm phân biệt trong lịch sử train: $\mathbf{u}^{\text{cnt}} = \frac{\sum_{j \in \mathcal{H}_u} \mathbf{v}_j}{\|\sum_{j \in \mathcal{H}_u} \mathbf{v}_j\|_2}$, điểm xếp hạng $\hat{y}_{ui} = (\mathbf{u}^{\text{cnt}})^\top \mathbf{v}_i$.
4. **Lọc cộng tác mạng nơ-ron thuần ID — `NCF / NeuMF`:**
   - Nhánh GMF ($\mathbf{p}_u^{\text{GMF}} \odot \mathbf{q}_i^{\text{GMF}}$) song song nhánh MLP ($\text{MLP}([\mathbf{p}_u^{\text{MLP}}; \mathbf{q}_i^{\text{MLP}}])$), ghép nối qua lớp tuyến tính đầu ra; cấu hình gọn *compact* (`ID dim = 8`, `MLP [32, 16]`).
5. **Chuỗi Ablation `DeepFM` (`D0 → D1 → D2`):**
   - Chia sẻ không gian nhúng ID cho thành phần tuyến tính + FM bậc 2 ($\langle \mathbf{e}_u, \mathbf{e}_i \rangle$) và nhánh Deep MLP.
   - **`D0` (ID-only):** Chỉ dùng `user_id`, `item_id`.
   - **`D1` (+ItemText):** Chiếu vector MiniLM 384-d của sản phẩm qua lớp tuyến tính (16-d) nạp vào nhánh Deep.
   - **`D2` (+UserHistory As-Of):** Bổ sung đặc trưng lịch sử rating (tổng số tương tác, điểm trung bình, độ lệch, tỷ lệ rating cao/thấp, độ tươi thời gian) và trung bình vector MiniLM của các review quá khứ trước `first_pair_time` (chiếu 16-d).
6. **Chuỗi Ablation `Two-Tower` (`TT0 → TT1 → TT2`):**
   - Kiến trúc hai tháp độc lập $\mathbf{z}_u = \text{UserTower}(u, \mathcal{H}_u) \in \mathbb{R}^d$, $\mathbf{z}_i = \text{ItemTower}(i, \mathbf{v}_i) \in \mathbb{R}^d$, tính điểm bằng tích vô hướng $\hat{y}_{ui} = \mathbf{z}_u^\top \mathbf{z}_i$ cho phép lưu đệm vector toàn catalog và tăng tốc suy luận vượt trội.
   - Thiết kế đối xứng 3 bậc thông tin **`TT0` (ID)** → **`TT1` (+ItemText)** → **`TT2` (+UserHistory)** để so sánh công bằng trực tiếp với `D0–D2`.
7. **Chiến lược huấn luyện chung cho các mô hình Neural:**
   - Negative sampling vector hóa đồng bộ theo `(example_id, epoch)` (giữ nguyên toàn bộ user/item/pairs), hàm mất mát ranking (BPR/BCE), trần 20 epochs, *Early Stopping* trên `warm_full NDCG@10` từ epoch 6 (`patience = 2`, `min_delta = 1e-5`), sau đó refit từ đầu đúng `selected_epoch` trên tập trước 2022.
- **Bảng 4.1:** Ma trận đối chiếu đặc trưng, kiến trúc, số lượng tham số và cơ chế suy luận của cả 10 phương pháp.

### 4.4. Thiết kế Kho dữ liệu Phục vụ, Cơ chế Serving Champion & Vòng phản hồi Trực tuyến
- **Thiết kế cơ sở dữ liệu PostgreSQL 16 (`rcm_warehouse` — [database-schema.md](database-schema.md)):**
  - **Hình 4.2:** Sơ đồ ERD 4 bảng `users`, `items`, `reviews`, `recommendations` ([postgres-database-schema.png](postgres-database-schema.png)) — giải thích thiết kế tối ưu cho batch `COPY FROM STDIN`, trường JSONB cache Top-K và tách luồng `data_split = 'web_live'`.
- **Cơ chế suy luận lai thời gian thực (`FastAPI` — [recommender.py](../apps/api/recommender.py)):**
  - *Cold user:* Trả danh sách Popularity tức thì kèm giải thích fallback.
  - *Warm user:* Định tuyến theo **Champion Model của từng ngành** (`Content MiniLM 384-d` cho All Beauty; `Two-Tower TT2` cho Video Games; `Implicit ALS 128-d` kèm fold-in Gram matrix cho Industrial), kết hợp trọng số tương tác có dấu theo loại hành vi/điểm sao (`compute_interaction_weight`, điểm thấp `< 2.5` nhận trọng số âm `-0.65`).
- **Vòng phản hồi sự kiện trực tuyến (`Flume Bridge`):** Hành vi mới trên Web (`view`, `click`, `rate`, `review`, `buy_sim`) ghi vào PostgreSQL (`flume_synced = false`), cập nhật gợi ý ngay lập tức và xả theo lô JSONL sang `data/spool/` để Apache Flume đưa về HDFS (`/project/raw/web_events/v1`).

### 4.5. Hệ thống độ đo đánh giá (Evaluation Metrics)
- Công thức chi tiết cho **NDCG@K** ($K \in \{10, 20\}$, giữ cả nhãn ngoài catalog trong mẫu số IDCG), **Recall@K**, **Catalog Coverage@10**, **Gini Index & Top-10 Items Share** (đo mức độ tập trung / Popularity Collapse), **Mean Jaccard@10** (đo độ trùng lặp danh sách giữa các mô hình), **Paired Bootstrap 95% Confidence Interval** (1.000 lần lặp), **Spearman $\rho$** (độ ổn định xếp hạng Val → Test), và **Chi phí tính toán** (thời gian chấm điểm, throughput `queries/s`, Peak RSS).

---

## MỤC 5. KẾT QUẢ ĐẠT ĐƯỢC (THỰC NGHIỆM) & ĐỊNH HƯỚNG TIẾP THEO (~18–22 trang)

### 5.1. Phân tích chi tiết Bộ dữ liệu áp dụng & Kết quả EDA
*(Đáp ứng trọn vẹn yêu cầu phân tích bộ dữ liệu của đề bài: số lượng mẫu, khung thời gian/độ dài văn bản thay cho "độ dài mấy giây", thành phần thuộc tính, phân bố và chất lượng dữ liệu)*
- **5.1.1. Quy mô, cấu trúc schema và khung thời gian dữ liệu:**
  - **Bảng 5.1:** Tổng hợp thống kê toàn bộ 3 ngành hàng (Raw JSONL `7,14 GB`, **10.509.148** reviews, **677.423** metadata → Silver Parquet `4,14 GiB`, **10.395.239** reviews sạch, loại **113.909** exact copies, `quarantine = 0`, `metadata coverage = 100%`).
  - **Bảng 5.2:** Đặc trưng thời gian và độ dài nội dung (quy đổi chuẩn cho dữ liệu TMĐT):
    - *Khung thời gian trải dài 23–25 năm:* All Beauty (`2000-11` → `2023-09`), Video Games (`1998-11` → `2023-09`), Industrial (`1998-04` → `2023-09`).
    - *Độ dài văn bản review (ký tự):* Mean `173 / 308 / 176`, Median `102 / 129 / 95`, P99 `1.144 / 2.971 / 1.259`, Max `14.989 / 36.893 / 33.276`.
    - *Độ dài văn bản sản phẩm mở rộng (`title+description`):* Tỷ lệ có mô tả bổ sung `15,73% / 64,20% / 66,65%`; P99 `2.606 / 6.425 / 3.282` ký tự.
    - *Độ trễ tương tác kế tiếp (Target Lag trong cửa sổ 6 tháng):* Median `75–86` ngày, P90 `158–160` ngày.
- **5.1.2. Các phát hiện chất lượng dữ liệu, độ thưa & tác động lọc k-core:**
  - Độ thưa ma trận cực đại (`> 99,99%`), phân bố long-tail và tỷ lệ người dùng chỉ có 1 sản phẩm (`93,22% / 73,12% / 77,90%`).
  - Thiếu dữ liệu có hệ thống ở trường `price` (chỉ có ở `15,73% / 45,15% / 52,14%` sản phẩm), `bought_together` toàn null, lỗi HTML/mojibake/lặp nội dung trong mô tả.
  - **Bảng 5.3:** Tác động "sụp đổ dữ liệu" khi lọc `user >= 2` và `user >= 5` (`5-core` làm mất `97,99%` review All Beauty, `78,27%` Video Games, `83,25%` Industrial).
  - **Hình 5.1 & 5.2:** Biểu đồ chọn mốc Cutoff & phân bố độ dài lịch sử tại tập Test ([cutoff-warm-support.png](cutoff-warm-support.png), [cutoff-test-history.png](cutoff-test-history.png)) kèm 1–2 hình EDA tiêu biểu (phân bố rating / long-tail từ `outputs/eda/`).

### 5.2. Môi trường thực nghiệm & Hiệu năng Pipeline Big Data (Bronze → Silver → Gold)
- Cấu hình phần cứng/phần mềm (Host Docker Compose 2 GiB/2 CPU cho Spark batch + HDFS 3 DataNodes; Kaggle T4 × 2 GPU cho MiniLM encoding & Neural training).
- **Bảng 5.4:** Tổng hợp kết quả vận hành & dung lượng qua các tầng (`Raw 7,14 GB` → `Silver Parquet 4,14 GiB` → `Gold Parquet 6,75 GB` + `ZIP text v2 2,14 GB`, peak scratch, trạng thái `fsck HEALTHY` & `0 OOM`; ghi chú trung thực sự kiện pause máy ở Silver Video Games).
- **Bảng 5.5:** Quy mô tập Train/Val/Test Gold cuối cùng (`All_Beauty`, `Video_Games`, `Industrial_and_Scientific`: tổng `8,67 triệu` refit pairs, `519.698` test queries, `112.699` warm-full queries) và cấu hình trial/epoch tốt nhất của 9 mô hình trên Validation.

### 5.3. Kết quả Benchmark Mô hình theo 7 Câu hỏi Nghiên cứu (RQ1–RQ7)
*(Nguồn số liệu local: `outputs/benchmark/kaggle_pull/`)*
- **5.3.1. RQ1 & RQ2 — Hiệu quả tổng thể & Kiến trúc ID trên 3 ngành hàng:**
  - **Bảng 5.6:** Bảng tổng hợp toàn cục Macro 3 ngành (`warm_full` & `all_queries` với Popularity Fallback vs Native) và **Bảng 5.7:** Xếp hạng chi tiết 3 ngành kèm Paired Bootstrap 95% CI.
  - **Hình 5.3:** Biểu đồ so sánh liên ngành (`outputs/benchmark/kaggle_pull/cross_category/cross_category_comparison.png`).
  - **Hình 5.4:** Biểu đồ Paired 95% CI Forest Plot tiêu biểu (chọn `Video_Games` và `Industrial_and_Scientific`).
  - *Phát hiện cốt lõi:* **Không tồn tại một mô hình duy nhất thống trị mọi ngành hàng** — `Content` áp đảo ở ngành siêu thưa `All_Beauty` (`0.014306`, gấp `3,52×` Popularity); `TT2` dẫn đầu ở `Video_Games` (`0.007616`); `ALS` dẫn đầu tuyệt đối ở danh mục khổng lồ `Industrial_and_Scientific` (`0.007736`).
- **5.3.2. RQ3 — Phân tích Ablation (Giá trị từng tầng thông tin `D0→D1→D2` & `TT0→TT1→TT2`):**
  - **Bảng 5.8:** Chênh lệch $\Delta\text{NDCG@10}$ & 95% CI của các bước thêm ItemText và UserHistory.
  - Chỉ thêm ItemText (`D1`, `TT1`) cho tác dụng trái chiều (tăng rõ ở `TT1` Video Games nhưng giảm ở `D1` Beauty/Industrial); **chỉ khi bổ sung User History (`D2`, `TT2`)** hiệu năng mới bứt phá có ý nghĩa thống kê ở các ngành đủ dày lịch sử (`Video_Games`, `Industrial`), còn ở ngành quá thưa text lịch sử (`All_Beauty`, chỉ `8,95%` anchor có review trước cutoff) thì `TT2` bị overfitting mạnh.
- **5.3.3. RQ4 & RQ5 — Phân tầng độ sâu lịch sử, Novel/Repeat & Phát hiện "Popularity Collapse":**
  - **Bảng 5.9:** Hiệu năng theo độ sâu lịch sử (`history_0 → history_5_plus`): `Popularity` lao dốc đơn điệu khi lịch sử tăng; tại `history_5_plus`, `D2`/`ALS`/`TT2` vượt Popularity **`3,01× – 3,59×`** ở Industrial và áp đảo ở Games.
  - **Hình 5.5:** Biểu đồ Cohort theo độ sâu lịch sử (`03_history_length_cohort.png` của Video Games / Industrial).
  - **Bảng 5.10 & Hình 5.6:** Hiện tượng **Popularity Collapse** (`recommendation_concentration.csv` & `05_top10_jaccard_heatmap.png`): `TT0` chỉ đề xuất **đúng 10 sản phẩm cố định** (`Gini = 0.0`) cho hàng vạn người dùng; `NCF` và `D0` tập trung `76%–99%` vào top phổ biến; bổ sung User History (`D2`, `TT2`) phá vỡ collapse, trong khi `ALS` (`4%–5,7%` trùng Popularity) và `Content` (phủ `13,6%–49,2%` catalog) thực sự khai thác long-tail. Đặc biệt `Jaccard@10` giữa `ALS` và `TT2`/`Content` chỉ `2%–6%` → dư địa cực lớn cho Hybrid Ensemble.
- **5.3.4. RQ6 & RQ7 — Độ ổn định Validation → Test & Đường biên Pareto Chi phí–Chất lượng:**
  - Phân tích dịch chuyển xếp hạng (`Spearman rho`: `0.515 / 0.418 / 0.285`) và đường cong hội tụ early stopping (`06_training_dynamics.png`).
  - **Bảng 5.11 & Hình 5.7:** So sánh chi phí suy luận (`07_cost_vs_quality_pareto.png`): `ALS` nằm trên biên Pareto ở cả 3 ngành (`0,26s / 1,60s / 8,88s`, `1,39–3,38 GiB` RAM); kiến trúc tách tháp giúp **`TT2` chấm điểm nhanh gấp `9,3× – 20,0×` so với `D2`** (`22,7s` vs `455,4s` ở Industrial).

### 5.4. Đối chiếu định lượng với Bài báo gốc BLaIR (`2403.03952v2`) & Thảo luận Phương pháp luận
- **Bảng 5.12:** So sánh trực tiếp `NDCG@20` / `NDCG@10` giữa đồ án và BLaIR Tables 8–9:
  - `Video_Games`: `TT2` (`0.00991`) và `ALS` (`0.00912`) **ngang ngửa hoàn toàn** các encoder mở `<1B` trong BLaIR (`0.0087–0.0101`).
  - `All_Beauty`: `Content` (`0.01588`) tiệm cận BLaIR (`0.0183`) dù catalog ứng viên lớn gấp **`2,32×`** (`102.003` vs `43.978`).
  - `Industrial_and_Scientific`: `ALS` (`0.00954`) cao gần gấp đôi `Baby_Products` trong BLaIR (`0.0037–0.0051`) dù catalog lớn gấp **`2,03×`**.
- **Chứng minh thực nghiệm sự khác biệt xử lý dữ liệu (`evidence.json` vs BLaIR Table 3)** và trình bày **4 luận điểm khoa học** bảo vệ thiết kế không lọc `k-core` / `user >= 2` (tránh sụp đổ dữ liệu, chống *look-ahead bias*, dùng *cohort stratification* thay cho xóa dữ liệu, bảo toàn bản chất Big Data).

### 5.5. Kết quả triển khai Hệ thống Serving & Ứng dụng Web Demo
- Trình diễn luồng người dùng đầu-cuối (chọn ngành hàng, chuyển đổi hồ sơ Cold/Warm Amazon Showcase & tạo tài khoản Web Live mới, xem giải thích gợi ý, tương tác đánh giá/mua mô phỏng và quan sát danh sách gợi ý tái xếp hạng tức thời).
- **Slot hình vẽ nhóm bổ sung trước khi hoàn thiện bản in:**
  - *Hình 5.8:* Giao diện Storefront (chế độ Cold-Start Popularity vs Warm Champion Personalized).
  - *Hình 5.9:* Ngăn chi tiết sản phẩm & tương tác đánh giá thời gian thực (`ItemDetailDrawer`).
  - *Hình 5.10:* Màn hình Phân tích Benchmark nội bộ trên Web (`BenchmarkView`).
  - *Hình 5.11:* Màn hình giám sát luồng đồng bộ `PostgreSQL → Flume Spool → HDFS` (`FlumePipelineView`).
- **Bảng 5.13 (Slot bổ sung số đo thực tế):** Bảng đo độ trễ API (`p50 / p95` ms cho truy vấn Cold/Warm từng ngành) và xác minh kiểm thử hệ thống (`tests/test_demo_system.py` + bằng chứng file `.jsonl` hạ cánh trên HDFS `/project/raw/web_events/v1`).

### 5.6. Định hướng tiếp theo ngắn hạn từ kết quả thực nghiệm
- Kết hợp hai tầng **Candidate Generation (`ALS + Content + TT2`) → Reranking (`D2 / LightGBM`)** tận dụng độ chồng lấp Jaccard cực thấp (`2%–6%`).
- Giải quyết *Popularity Collapse* bằng *in-batch negatives + logQ correction* hoặc hàm mất mát *Sampled Softmax / InfoNCE* thay cho BPR thuần.

---

## MỤC 6. KẾT LUẬN VÀ PHÁT TRIỂN TƯƠNG LAI (~2–3 trang)

### 6.1. Kết luận những gì phương pháp đã đạt được
- Tổng kết 4 thành quả chính: (1) Pipeline Big Data Medallion sạch, bất biến, kiểm toàn 100% trên 10,39 triệu bản ghi; (2) Giao thức đánh giá thời gian cố định không rò rỉ dữ liệu; (3) Chứng minh định lượng quy luật chọn mô hình theo đặc trưng ngành hàng, vai trò phá vỡ Popularity Collapse của User History, và vị thế ngang tầm bài báo gốc BLaIR ở cùng nhóm encoder gọn nhẹ; (4) Hoàn thiện hệ thống Serving Champion + Web Demo + Flume Live Feedback.
- Nhìn nhận trung thực 4 hạn chế còn tồn tại: cụm HDFS 3 DataNode đơn máy chủ; tỷ lệ Cold-Start 73%–91% tạo trần cải thiện trên `all_queries`; metadata sản phẩm là bản chụp tĩnh không có lịch sử phiên bản; encoder `MiniLM` giữ đóng băng (*frozen*).

### 6.2. Hướng phát triển tương lai (Dài hạn)
- **Mở rộng hạ tầng phân tán thật:** Triển khai cụm Spark on YARN/Kubernetes đa máy chủ, thay thế Flume SpoolDir bằng **Apache Kafka + Spark Structured Streaming** cho tải sự kiện độ trễ thấp, tích hợp **FAISS / Milvus (ANN)** phục vụ truy xuất vector quy mô hàng chục triệu sản phẩm.
- **Nâng cấp thuật toán & cá nhân hóa theo phiên:** Áp dụng mô hình tuần tự (SASRec / BERT4Rec) cho nhóm `history >= 2`, fine-tune encoder nhẹ theo miền (contrastive item–review alignment như BLaIR), triển khai *Online/Incremental Learning* và *A/B Testing* trên dữ liệu tương tác thực từ Web.

---

## MỤC 7. TÀI LIỆU THAM KHẢO — CHUẨN IEEE (~2 trang)

Danh mục dự kiến **18 tài liệu có xuất bản uy tín** (sẽ kiểm tra chuẩn xác thông tin tác giả, hội nghị/tạp chí, năm, trang/DOI khi viết full):
- **Nhánh Big Data & Lakehouse (`[1]`–`[4]`):**
  - `[1]` K. Shvachko et al., "The Hadoop Distributed File System," *Proc. IEEE MSST*, 2010.
  - `[2]` M. Zaharia et al., "Apache Spark: A Unified Engine for Big Data Processing," *Commun. ACM*, vol. 59, no. 11, 2016 (và *HotCloud*, 2010).
  - `[3]` M. Armbrust et al., "Spark SQL: Relational Data Processing in Spark," *Proc. ACM SIGMOD*, 2015.
  - `[4]` M. Armbrust et al., "Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics," *Proc. CIDR*, 2021.
- **Nhánh Thuật toán Hệ thống Gợi ý & Phương pháp luận Đánh giá (`[5]`–`[12]`):**
  - `[5]` Y. Hu, Y. Koren, and C. Volinsky, "Collaborative Filtering for Implicit Feedback Datasets," *Proc. IEEE ICDM*, 2008.
  - `[6]` S. Rendle et al., "BPR: Bayesian Personalized Ranking from Implicit Feedback," *Proc. UAI*, 2009.
  - `[7]` X. He et al., "Neural Collaborative Filtering," *Proc. WWW*, 2017.
  - `[8]` H. Guo et al., "DeepFM: A Factorization-Machine based Neural Network for CTR Prediction," *Proc. IJCAI*, 2017.
  - `[9]` P. Covington, J. Adams, and E. Sargin, "Deep Neural Networks for YouTube Recommendations," *Proc. ACM RecSys*, 2016.
  - `[10]` X. Yi et al., "Sampling-Bias-Corrected Neural Modeling for Large Corpus Item Recommendations," *Proc. ACM RecSys*, 2019.
  - `[11]` W. Krichene and S. Rendle, "On Sampled Metrics for Item Recommendation," *Proc. ACM SIGKDD*, 2020.
  - `[12]` M. Ferrari Dacrema, P. Cremonesi, and D. Jannach, "Are We Really Making Much Progress? A Worrying Analysis of Recent Neural Recommendation Approaches," *Proc. ACM RecSys*, 2019.
- **Nhánh Ngữ nghĩa Văn bản, Amazon Reviews 2023 & Kiểm định Thống kê (`[13]`–`[18]`):**
  - `[13]` N. Reimers and I. Gurevych, "Sentence-BERT: Sentence Embeddings using Siamese BERT-Networks," *Proc. EMNLP-IJCNLP*, 2019.
  - `[14]` W. Wang et al., "MiniLM: Deep Self-Attention Distillation for Task-Agnostic Compression of Pre-Trained Transformers," *Proc. NeurIPS*, 2020.
  - `[15]` Y. Hou et al., "Bridging Language and Items for Retrieval and Recommendation," *arXiv:2403.03952*, 2024 (Amazon Reviews 2023 & BLaIR).
  - `[16]` Y. Hou et al., "Towards Universal Sequence Representation Learning for Recommender Systems (UniSRec)," *Proc. ACM SIGKDD*, 2022.
  - `[17]` B. Efron and R. J. Tibshirani, *An Introduction to the Bootstrap*, Chapman & Hall/CRC, 1993.
  - `[18]` K. Järvelin and J. Kekäläinen, "Cumulated Gain-Based Evaluation of IR Techniques," *ACM Trans. Inf. Syst.*, vol. 20, no. 4, 2002.

---

## PHỤ LỤC (Không tính vào chính văn — ~6–8 trang)
- **Phụ lục A:** Bộ bảng và biểu đồ benchmark chi tiết đầy đủ cho từng ngành (`All_Beauty`, `Video_Games`, `Industrial_and_Scientific`: các hình `01`–`07` chưa đưa vào chính văn).
- **Phụ lục B:** Chi tiết `provenance_inventory.csv` (SHA-256 của Silver/Gold/Kaggle Dataset, danh sách Kaggle Kernels & cấu hình siêu tham số đầy đủ).
- **Phụ lục C:** Phân công công việc thành viên nhóm và hướng dẫn tái lập (Docker Compose + Scripts).

---

## Checklist chuẩn bị bổ sung trước khi viết báo cáo chi tiết

> [!IMPORTANT]
> Chỉ còn **2 việc nhỏ** cần hoàn tất trước khi viết trọn vẹn Mục 5 (toàn bộ phần còn lại đã có sẵn số liệu 100%):
> 1. **Chụp 4 ảnh giao diện Web Demo** (Storefront Cold vs Warm, Item Detail + Live Interaction, BenchmarkView, FlumePipelineView) và **đo 1 bảng độ trễ API** (`p50/p95` ms cho Cold/Warm trên 3 ngành + 1 bằng chứng file event trên HDFS `/project/raw/web_events/v1`).
> 2. **Gom bảng thời gian chạy & tài nguyên tầng Big Data local** (EDA / Silver / Gold) từ các file `run.json` & `resources.json` trong `outputs/` thành 1 bảng tổng hợp sạch.
