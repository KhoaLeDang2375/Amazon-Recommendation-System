# Graph Report - workspace  (2026-11-17)

## Corpus Check
- cluster-only mode — file stats not available

## Summary
- 1212 nodes · 2563 edges · 70 communities (41 shown, 29 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 98 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- Community 0
- Community 1
- Community 2
- Community 3
- Community 4
- Community 6
- Community 7
- Community 8
- Community 9
- Community 10
- Community 11
- Community 12
- Community 13
- Community 14
- Community 15
- Community 16
- Community 17
- Community 18
- Community 19
- Community 20
- Community 21
- Community 22
- Community 23
- Community 24
- Community 25
- Community 26
- Community 28
- Community 30
- Community 31
- Community 32
- Community 33
- Community 34
- Community 35
- Community 36
- Community 37
- Community 38
- Community 39
- Community 40
- Community 41
- Community 42
- Community 43
- Community 44
- Community 45
- Community 46
- Community 47
- Community 48
- Community 49
- Community 50
- Community 51
- Community 52
- Community 53
- Community 54
- Community 55
- Community 56
- Community 57
- Community 58
- Community 62
- Community 63
- Community 65

## God Nodes (most connected - your core abstractions)
1. `read_json()` - 32 edges
2. `run()` - 31 edges
3. `run()` - 28 edges
4. `Compose services, ports, mounts and resource limits` - 27 edges
5. `sha256()` - 23 edges
6. `save_json()` - 21 edges
7. `NeuralChecks` - 21 edges
8. `fit_trial()` - 20 edges
9. `bootstrap_category()` - 20 edges
10. `analyze_category()` - 18 edges

## Surprising Connections (you probably didn't know these)
- `transfer()` --indirect_call--> `content()`  [INFERRED]
  tests/test_download_amazon_hf.py → notebooks/eda_model_readiness.py
- `Get-ExperimentScope()` --calls--> `Get-Content()`  [INFERRED]
  ingestion/scripts/Get-ExperimentScope.ps1 → tests/test_scope_scripts.ps1
- `get_scope()` --calls--> `load_scope()`  [INFERRED]
  notebooks/eda_recommendation.py → ingestion/scripts/dataset_scope.py
- `transfer()` --indirect_call--> `work()`  [INFERRED]
  ingestion/scripts/download_amazon_hf.py → notebooks/kaggle_recommendation.py
- `build()` --calls--> `default_result_datasets()`  [INFERRED]
  tools/gold/Build-BenchmarkNotebooks.py → notebooks/kaggle_benchmark.py

## Import Cycles
- None detected.

## Communities (70 total, 29 thin omitted)

### Community 0 - "Community 0"
Cohesion: 0.21
Nodes (10): existing_file(), filenames(), main(), download(), transfer(), parse_args(), retry(), save_manifest() (+2 more)

### Community 1 - "Community 1"
Cohesion: 0.17
Nodes (7): main(), run_silver(), schema(), scope(), source_lineage(), validate_paths(), SilverChecks

### Community 2 - "Community 2"
Cohesion: 0.08
Nodes (27): build_executive_summary(), build_fallback_and_feature_diagnostics(), build_master_and_cohort_tables(), build_paired_comparisons(), load_pq(), build_provenance_table(), build_system_cost_table(), build_topk_overlap_and_diversity() (+19 more)

### Community 3 - "Community 3"
Cohesion: 0.18
Nodes (3): create_spark(), local_json(), verify()

### Community 4 - "Community 4"
Cohesion: 0.09
Nodes (36): dependencies, lucide-react, react, react-dom, devDependencies, tailwindcss, @tailwindcss/vite, vite (+28 more)

### Community 6 - "Community 6"
Cohesion: 0.07
Nodes (25): checkpoint_state(), default_config(), early_stop_state(), epoch_batches(), feature_arrays(), fit_trial(), load_examples(), make_model() (+17 more)

### Community 7 - "Community 7"
Cohesion: 0.13
Nodes (34): _verify_bundle_files(), atomic_checkpoint(), build_d2(), compact_d2(), load_review_vectors(), phase_valid(), predictions(), read_checkpoint() (+26 more)

### Community 8 - "Community 8"
Cohesion: 0.08
Nodes (8): configuration(), neural_fixture(), NeuralChecks, metrics(), scores(), scoring(), configuration(), TowerChecks

### Community 9 - "Community 9"
Cohesion: 0.05
Nodes (42): Kế hoạch notebook ALS, Content-based, NCF, DeepFM và Two-Tower trên Kaggle, 13.6. Scoring và đánh giá, 13.7. File cần triển khai và nghiệm thu, 14. Vận hành notebook Two-Tower (cập nhật 09/11/2026), 4. Notebook ALS, 15. Vận hành bộ 3 notebook Benchmark & Phân tích (12–14), Input Datasets cần gắn trên Kaggle, Tham số chính trong cell cấu hình (+34 more)

### Community 10 - "Community 10"
Cohesion: 0.06
Nodes (33): Processing: từ EDA đến Silver, Gold và dữ liệu đánh giá, 1.1. Đầu vào khác với đáp án cần dự đoán, 3.3. Một sản phẩm khác một review duy nhất, 3.4. Các nhóm đánh giá nằm trong cùng tập test, 4. Từ phát hiện EDA đến hành động, 5. Các bước processing cụ thể sẽ thực hiện, Bước 1. Khóa input, schema và cấu hình run, Bước 2. Parse và chuẩn hóa Silver (+25 more)

### Community 11 - "Community 11"
Cohesion: 0.07
Nodes (10): Get-ExperimentScope(), Invoke-Case(), Invoke-Case(), Get-Content(), Get-Item(), Invoke-Case(), Save-HostResources(), Save-ReadinessResources() (+2 more)

### Community 12 - "Community 12"
Cohesion: 0.07
Nodes (26): Kế hoạch điều chỉnh phạm vi và dọn code, tài liệu, dữ liệu, 4.4. Tài nguyên và bảo trì, 5. EDA phải đủ căn cứ cho processing, 6. Hợp nhất tài liệu, 7. Dọn dữ liệu có kiểm kê, 7.1. Dữ liệu giữ và dữ liệu ngoài phạm vi, 7.2. Trình tự dọn khi triển khai, 7.3. Quy tắc lưu trữ về sau (+18 more)

### Community 13 - "Community 13"
Cohesion: 0.10
Nodes (21): DatabasePool, benchmark_category(), benchmark_overview(), _compute_and_persist_recommendations(), create_app_user(), CreateUserRequest, _enrich_recommendations(), flume_status() (+13 more)

### Community 14 - "Community 14"
Cohesion: 0.07
Nodes (26): Đặc tả và vận hành EDA Recommendation, 2. Chạy an toàn — PowerShell host, 5.3. Duplicates và metadata conflicts, 5.4. Rating, text và price, 5.5. Thời gian, 5.6. Sparsity, long tail và tác động lọc, 5.7. Metadata coverage và join, 5.8. Gates, temporal split và chuyển sang processing (+18 more)

### Community 15 - "Community 15"
Cohesion: 0.08
Nodes (23): Lịch sử triển khai và bằng chứng kiểm chứng, 14/10/2026 — All Beauty hoàn tất, sửa thu log Windows PowerShell, 14/10/2026 — tăng CPU cho các batch tiếp theo, 14/10/2026 — ba full EDA hoàn tất và kế hoạch processing, 16/10/2026 — Silver triển khai và hoàn tất ba category, 18/10/2026 — EDA bổ sung trên Silver hoàn tất, 30/10/2026 — khóa cutoff bằng thống kê toàn Silver, 30/10/2026 — cập nhật kế hoạch Gold theo ba phiên bản DeepFM (+15 more)

### Community 16 - "Community 16"
Cohesion: 0.10
Nodes (20): als_predictions(), content_profiles(), evaluate(), Fold, group_masks(), Monitor, poll(), normalize_rows() (+12 more)

### Community 17 - "Community 17"
Cohesion: 0.14
Nodes (17): canonical(), key_value(), nested_issues(), bad(), depth(), numeric(), parse_partition(), resolve_timestamp() (+9 more)

### Community 18 - "Community 18"
Cohesion: 0.07
Nodes (20): BenchmarkReader, _clean_records(), AnchorSignal, CategoryServingIndex, compute_interaction_weight(), _safe_minmax_unit(), ServingRegistry, bootstrap_category() (+12 more)

### Community 19 - "Community 19"
Cohesion: 0.06
Nodes (47): evaluate(), fit_fold(), keep(), recommend(), query_population(), query_scores(), run_baseline(), _run_baseline() (+39 more)

### Community 20 - "Community 20"
Cohesion: 0.11
Nodes (4): build(), build(), build_two_tower(), build()

### Community 21 - "Community 21"
Cohesion: 0.16
Nodes (14): bins(), build_fold(), clean_text(), description_profile(), export_text(), file_hash(), identify(), item_text() (+6 more)

### Community 22 - "Community 22"
Cohesion: 0.13
Nodes (15): Repository navigation, Additional DataNode services and volumes, Compose services, ports, mounts and resource limits, Graphify cho điều hướng repository, Bản đồ đọc nhanh, Ingestion, data/staging mounted path, datanode-init Compose service (+7 more)

### Community 23 - "Community 23"
Cohesion: 0.10
Nodes (20): Silver: code, lưu trữ và vận hành, 5.2. Không đồng nhất ba DataNode với ba ổ vật lý, 6. Dự toán dung lượng và điều kiện dừng, 6.1. Phần đã biết và phần chưa đo, 6.2. Ngân sách thử, không phải dự đoán kích thước nén, 6.3. Cách kiểm chứng và điều chỉnh, 7. Hive ở đâu trong kế hoạch?, 8. Mốc kiểm tra và lệnh vận hành (+12 more)

### Community 24 - "Community 24"
Cohesion: 0.21
Nodes (12): child_path(), dataset_snapshot(), encode_batch(), encode_shard(), normalize_rows(), pending_tasks(), restore_shard(), run() (+4 more)

### Community 25 - "Community 25"
Cohesion: 0.27
Nodes (16): export_category(), export_tables(), emit(), finalize(), inside(), json_hash(), main(), make_plan() (+8 more)

### Community 26 - "Community 26"
Cohesion: 0.18
Nodes (8): configure_auth(), _format_session_log_text(), _locate_category_result_dir(), main(), pull_all_benchmarks(), pull_kernel_notebook_and_logs(), pull_kernel_output_files(), verify_downloaded_category()

### Community 28 - "Community 28"
Cohesion: 0.17
Nodes (3): configuration(), fixture(), RecommendationChecks

### Community 30 - "Community 30"
Cohesion: 0.12
Nodes (15): Gold G0–G2 và notebook Kaggle, Chạy trên máy local, G2 title + description ngày 03/11/2026, Kết quả G0–G2 ngày 30/10/2026, Chỉ chạy tiếp sau khi run trước complete và đã xem budget/resource report:, Tải và đọc embedding về máy local, Xuất Gold training thành một Kaggle Dataset, Mặc định chỉ in kế hoạch, không chạy Docker/export/upload: (+7 more)

### Community 31 - "Community 31"
Cohesion: 0.29
Nodes (3): rate(), read_csv(), summarize()

### Community 32 - "Community 32"
Cohesion: 0.14
Nodes (13): Vận hành, xử lý lỗi và bảo trì, Xử lý lỗi, Thu hồi dung lượng Docker, Chỉ dùng khi cần compact, không chạy sau mọi lượt EDA., Nếu Docker disk đã chuyển ổ, truyền đúng path thực tế:, Chia sẻ code và tái lập, Stage các file đã xem, sau đó rà nội dung:, Quy ước lệnh và bảo toàn (+5 more)

### Community 34 - "Community 34"
Cohesion: 0.15
Nodes (12): Phạm vi, ingestion và quản lý dữ liệu, Retention và dọn dữ liệu, Vị trí và hợp đồng dữ liệu, Scope và nguồn bằng chứng, Tải trên PowerShell host, Hoặc chỉ một category và một loại dữ liệu:, Nhập HDFS batch — PowerShell host, Giới hạn preview một category: (+4 more)

### Community 35 - "Community 35"
Cohesion: 0.28
Nodes (5): _download_bundle_file(), _download_category_files(), _l2_normalize_rows(), main(), update_database_with_champion()

### Community 36 - "Community 36"
Cohesion: 0.19
Nodes (7): digest(), device_topk(), worker(), rank_neural(), rank_tower(), ScoringFeatures, TowerScoringFeatures

### Community 38 - "Community 38"
Cohesion: 0.18
Nodes (9): artifacts mounted path, infrastructure/spark/conf mounted path, ingestion/manifests mounted path, ingestion/scripts mounted path, notebooks mounted path, outputs mounted path, tests mounted path, hdfs-init Compose service (+1 more)

### Community 39 - "Community 39"
Cohesion: 0.32
Nodes (3): BenchmarkChecks, _create_model_bundle(), _write_top20()

### Community 40 - "Community 40"
Cohesion: 0.18
Nodes (10): Kiểm thử nhỏ, Kiểm tra Gold G0–G2 và encoder notebook, Kiểm tra EDA cutoff, Kiểm tra baseline ALS, Scope và ingestion offline — PowerShell host, Smoke HDFS chỉ đọc, EDA Recommendation, Kiểm thử bổ sung pha 4 (+2 more)

### Community 42 - "Community 42"
Cohesion: 0.20
Nodes (6): JAVA_OPTS, flume-env.sh script, data/spool mounted path, infrastructure/flume/flume.conf mounted path, flume Compose service, flume-init Compose service

### Community 43 - "Community 43"
Cohesion: 0.53
Nodes (3): main(), validate_path(), verify()

### Community 48 - "Community 48"
Cohesion: 0.29
Nodes (6): Đồ án Big Data — hệ thống gợi ý sản phẩm, Làm việc cùng nhóm, Bài toán và dữ liệu, Bắt đầu trên máy đã có dữ liệu — PowerShell host, Tài liệu và cấu trúc, Trạng thái hiện tại

### Community 52 - "Community 52"
Cohesion: 0.33
Nodes (5): Kiến trúc và phạm vi triển khai, Hệ thống hiện tại, Mạng, lưu trữ và ingestion, Các tầng dữ liệu, Hướng mở rộng, chưa triển khai

### Community 57 - "Community 57"
Cohesion: 0.50
Nodes (3): Thử baseline implicit ALS trên Silver, Chạy notebook, Output và cách đọc

## Knowledge Gaps
- **249 isolated node(s):** `tailwindcss`, `JAVA_OPTS`, `data/staging mounted path`, `data/spool mounted path`, `infrastructure/flume/flume.conf mounted path` (+244 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 583 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **29 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Compose services, ports, mounts and resource limits` connect `Community 22` to `Community 32`, `Community 34`, `Community 38`, `Community 40`, `Community 9`, `Community 10`, `Community 42`, `Community 12`, `Community 14`, `Community 15`, `Community 48`, `Community 52`, `Community 23`, `Community 57`, `Community 30`?**
  _High betweenness centrality (0.046) - this node is a cross-community bridge._
- **Are the 2 inferred relationships involving `run()` (e.g. with `selection_score()` and `.fold()`) actually correct?**
  _`run()` has 2 INFERRED edges - model-reasoned connections that need verification._
- **What connects `tailwindcss`, `JAVA_OPTS`, `data/staging mounted path` to the rest of the system?**
  _249 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Community 2` be split into smaller, more focused modules?**
  _Cohesion score 0.08244897959183674 - nodes in this community are weakly interconnected._
- **Why does `NeuralChecks` connect `Community 8` to `Community 29`?**
  _High betweenness centrality (0.031) - this node is a cross-community bridge._
- **Should `Community 4` be split into smaller, more focused modules?**
  _Cohesion score 0.08776595744680851 - nodes in this community are weakly interconnected._
- **Why does `DemoSystemTests` connect `Community 45` to `Community 27`?**
  _High betweenness centrality (0.018) - this node is a cross-community bridge._