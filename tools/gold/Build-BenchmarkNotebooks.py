"""Build three standalone Kaggle benchmark & analysis notebooks (one per category)."""
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'notebooks'))
from kaggle_benchmark import default_config, default_result_datasets

NOTEBOOK_SPECS = [
    ('All_Beauty', '12_kaggle_benchmark_all_beauty.ipynb', 'all-beauty'),
    ('Video_Games', '13_kaggle_benchmark_video_games.ipynb', 'video-games'),
    ('Industrial_and_Scientific', '14_kaggle_benchmark_industrial.ipynb', 'industrial-and-scientific'),
]


def build(category, filename, slug):
    cells = []

    def md(text):
        cells.append(dict(cell_type='markdown', metadata={}, source=text.splitlines(keepends=True)))

    def code(text, hidden=False):
        cells.append(dict(
            cell_type='code',
            execution_count=None,
            outputs=[],
            metadata={'jupyter': {'source_hidden': True}} if hidden else {},
            source=text.splitlines(keepends=True),
        ))

    handles = default_result_datasets(category)
    dataset_rows = '\n'.join(f'| `{k}` | `{v}` |' for k, v in handles.items())

    md(f'''# Benchmark & Phân tích Thực nghiệm — {category} (Kaggle)

Notebook tự chứa tổng hợp, kiểm định thống kê và trực quan hóa toàn bộ kết quả thực nghiệm của ngành **{category}** trên cùng protocol `fixed_origin_first_next_all_reviews_6m_v1` (Validation nửa đầu 2021, Refit/Test nửa đầu 2022).

**Yêu cầu môi trường:** Chỉ cần **CPU kernel** (Python >= 3.10), **không cần GPU hoặc PyTorch**.
Bật Internet nếu dùng `DOWNLOAD_MISSING_DATASETS=True` hoặc `PUBLISH_BENCHMARK=True`.

## Các Dataset kết quả cần gắn vào Input của ngành `{category}`

| Model | Kaggle Dataset Handle mặc định |
|---|---|
{dataset_rows}

Có thể gắn thêm `thoandanh/gold-training-v2` và điền `GOLD_ROOT` để đối chiếu chéo chữ ký Gold gốc.
''')

    code('''import os, sys, json, subprocess
from pathlib import Path

ENVIRONMENT_READY = False
if sys.version_info < (3, 10):
    raise RuntimeError('Notebook cần Python >= 3.10.')

modern_python = sys.version_info >= (3, 13)
packages = (['numpy>=2.1,<3', 'scipy>=1.14.1,<2', 'pandas>=2.2.3,<4', 'pyarrow>=20,<24']
            if modern_python else ['numpy==1.26.4', 'scipy==1.14.1', 'pandas==2.2.3', 'pyarrow==20.0.0'])
packages += ['matplotlib', 'kagglehub>=1.0.3,<2']
subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', '--only-binary=:all:', *packages], check=True)
subprocess.run([sys.executable, '-c', 'import numpy, scipy, pandas, pyarrow, matplotlib, kagglehub; print("Benchmark dependencies OK")'], check=True)
ENVIRONMENT_READY = True
''')

    md('''## Source tự chứa

Hai cell thu gọn bên dưới nhúng trực tiếp mã nguồn đã kiểm thử (`kaggle_recommendation.py` và `kaggle_benchmark.py`). Notebook không cần upload file `.py` rời hay clone repo.
''')

    for module, source in [('gold_recommendation.py', 'kaggle_recommendation.py'),
                           ('gold_benchmark.py', 'kaggle_benchmark.py')]:
        code('%%writefile /kaggle/working/' + module + '\n' + (ROOT / 'notebooks' / source).read_text(encoding='utf-8'), True)

    config = default_config(category)
    md(f'''## Cấu hình Benchmark ({category})

- `ALLOW_PARTIAL_MODELS = False` (mặc định): yêu cầu đủ cả 9 mô hình hoàn tất `validation` và `test` cùng chữ ký Gold. Nếu bạn muốn phân tích sớm khi mới chạy xong một số mô hình, đổi thành `True` (hệ thống sẽ ghi rõ danh sách mô hình thiếu vào `benchmark_manifest.json`).
- `DOWNLOAD_MISSING_DATASETS = False`: bật `True` (kèm Kaggle Secrets `KAGGLE_API_TOKEN` hoặc `KAGGLE_USERNAME` + `KAGGLE_KEY`) nếu muốn notebook tự tải các Dataset còn thiếu từ `RESULT_DATASETS` thay vì gắn thủ công vào Input.
- `RUN_ROOTS`: điền đường dẫn cụ thể nếu có nhiều phiên bản run cùng mô hình trong Input.
''')

    code(f'''CATEGORY = {category!r}
RESULT_OWNER = 'thoandanh'
ALLOW_PARTIAL_MODELS = False
DOWNLOAD_MISSING_DATASETS = False
PUBLISH_BENCHMARK = False

MODELS_TO_INCLUDE = {config['models']!r}
PHASES_TO_INCLUDE = {config['phases']!r}
SEARCH_ROOTS = ['/kaggle/input', '/kaggle/working']
RUN_ROOTS = {{}}  # Ví dụ: {{'als': '/kaggle/input/gold-als-results-{slug}-v1'}}
GOLD_ROOT = None  # Tùy chọn: trỏ tới Gold Dataset để đối chiếu chữ ký
BOOTSTRAP_SAMPLES = 1000
SEED = 42
TOP_K_OVERLAP = 10
OUTPUT_ROOT = '/kaggle/working/benchmark_results'
BENCHMARK_DATASET = RESULT_OWNER + '/gold-benchmark-{slug}-v1'

RESULT_DATASETS = {{
    'als': RESULT_OWNER + '/gold-als-results-{slug}-v1',
    'content': RESULT_OWNER + '/gold-content-results-{slug}-v1',
    'ncf_id': RESULT_OWNER + '/gold-ncf-id-results-{slug}',
    'd0': RESULT_OWNER + '/gold-d0-results-{slug}',
    'd1': RESULT_OWNER + '/gold-d1-results-{slug}',
    'd2': RESULT_OWNER + '/gold-d2-results-{slug}',
    'tt0': RESULT_OWNER + '/gold-tt0-results-{slug}',
    'tt1': RESULT_OWNER + '/gold-tt1-results-{slug}',
    'tt2': RESULT_OWNER + '/gold-tt2-results-{slug}',
}}

CONFIG = {config!r}
CONFIG.update(
    category=CATEGORY,
    result_owner=RESULT_OWNER,
    models=MODELS_TO_INCLUDE,
    phases=PHASES_TO_INCLUDE,
    search_roots=SEARCH_ROOTS,
    run_roots=RUN_ROOTS,
    gold_root=GOLD_ROOT,
    result_datasets=RESULT_DATASETS,
    allow_partial_models=ALLOW_PARTIAL_MODELS,
    download_missing_datasets=DOWNLOAD_MISSING_DATASETS,
    bootstrap_samples=BOOTSTRAP_SAMPLES,
    seed=SEED,
    top_k_overlap=TOP_K_OVERLAP,
    output_root=OUTPUT_ROOT,
    publish_benchmark=PUBLISH_BENCHMARK,
    benchmark_dataset=BENCHMARK_DATASET,
)
CONFIG_PATH = Path('/kaggle/working/benchmark_config_' + CATEGORY.lower() + '.json')
''')

    md('''## 1. Kiểm định Hợp đồng & Chạy Tổng hợp Benchmark

Cell dưới đây xác minh checksum/chữ ký Gold/tính đồng nhất của `query_id` và `Popularity` giữa các mô hình, sau đó tính toàn bộ bảng phân tích RQ1–RQ7 và xuất gói báo cáo vào `/kaggle/working/benchmark_results/`.
''')

    code('''import sys
if not globals().get('ENVIRONMENT_READY', False):
    raise RuntimeError('Ô cài đặt dependency chưa hoàn tất.')
if '/kaggle/working' not in sys.path:
    sys.path.insert(0, '/kaggle/working')

import gold_benchmark as bm
CONFIG_PATH.write_text(json.dumps(CONFIG, indent=2), encoding='utf-8')
BENCHMARK_OUT = bm.run_category_benchmark(CONFIG)
TABLES = BENCHMARK_OUT['tables']
MANIFEST = BENCHMARK_OUT['manifest']
print('Benchmark status:', MANIFEST['status'], '| Output dir:', BENCHMARK_OUT['output_dir'])
print('Present models:', MANIFEST['present_models'])
if MANIFEST['missing_models']:
    print('Missing models:', MANIFEST['missing_models'])
display(TABLES['provenance_inventory'])
''')

    md('''## 2. RQ1 & RQ2 — Bảng Tổng hợp Kết quả Chính (Overall Ranking & ID Architectures)

So sánh 19 hệ thống (`Popularity` baseline + 9 mô hình ở cả 2 chế độ `native` và `popularity_fallback`) trên `warm_full` và `all_queries` ở Validation và Test.
''')

    code('''from IPython.display import Image, Markdown, display
import pandas as pd

master = TABLES['master_metrics']
for phase in PHASES_TO_INCLUDE:
    for cohort in ('warm_full', 'all_queries'):
        print(f'=== {CATEGORY} | {phase} | {cohort} ===')
        sub = master[(master['phase'] == phase) & (master['cohort'] == cohort)].sort_values('ndcg@10', ascending=False)
        cols = ['model_label', 'family', 'system_variant', 'queries', 'ndcg@10', 'recall@10',
                'ndcg@20', 'recall@20', 'catalog_coverage_at10', 'native_coverage', 'fallback_rate',
                'delta_ndcg10_vs_popularity', 'significant_vs_popularity']
        display(sub[cols].reset_index(drop=True))

fig1 = BENCHMARK_OUT['output_dir'] / 'figures/01_master_ndcg10_comparison.png'
if fig1.is_file():
    display(Image(filename=str(fig1)))
''')

    md('''## 3. RQ2 & RQ3 — Kiểm định Thống kê Cặp & Feature Ablation (`D0→D1→D2`, `TT0→TT1→TT2`)

Kiểm định paired bootstrap 95% CI (1.000 mẫu, `seed=42`) trên từng `query_id` cho:
- So sánh với `Popularity` và `ALS`
- Kiến trúc thuần ID (`ALS` vs `NCF_ID` vs `D0` vs `TT0`)
- Đóng góp Item Text (`D1 vs D0`, `TT1 vs TT0`) và Historical Rating/Review (`D2 vs D1`, `TT2 vs TT1`), đối chiếu với `Content-based` và `D1/D2` vs `TT1/TT2`.
''')

    code('''paired = TABLES['paired_comparisons']
focus_phase = 'test' if 'test' in PHASES_TO_INCLUDE else PHASES_TO_INCLUDE[0]
display(paired[(paired['phase'] == focus_phase) & (paired['cohort'] == 'warm_full') & (paired['system_variant'] == 'popularity_fallback')][
    ['question_group', 'comparison', 'queries', 'left_ndcg10', 'right_ndcg10',
     'delta_ndcg10', 'ndcg10_ci95_lo', 'ndcg10_ci95_hi', 'significant', 'verdict']
].reset_index(drop=True))

fig2 = BENCHMARK_OUT['output_dir'] / 'figures/02_paired_ci_forest_plot.png'
if fig2.is_file():
    display(Image(filename=str(fig2)))
''')

    md('''## 4. RQ4 — Phân tích Độ dài Lịch sử (Sparsity), Cold-Start & Fallback

Đánh giá hiệu quả theo 5 bin lịch sử (`history_0`, `1`, `2`, `3_4`, `5_plus`), tỷ lệ các lý do dùng fallback (`cold_user`, `no_usable_content_profile`, `zero_or_invalid_user_factor`, `partial_list_fill`) và độ phủ đặc trưng văn bản/lịch sử.
''')

    code('''cohorts = TABLES['cohort_metrics']
hsub = cohorts[(cohorts['phase'] == focus_phase) & (cohorts['cohort'].str.startswith('history_'))
               & (cohorts['system_variant'].isin(('baseline', 'popularity_fallback')))]
display(hsub.pivot(index='model_key', columns='cohort', values='ndcg@10'))
display(TABLES['fallback_diagnostics'][TABLES['fallback_diagnostics']['phase'] == focus_phase])
display(TABLES['feature_coverage'][TABLES['feature_coverage']['phase'] == focus_phase])

fig3 = BENCHMARK_OUT['output_dir'] / 'figures/03_history_length_cohorts.png'
if fig3.is_file():
    display(Image(filename=str(fig3)))
''')

    md('''## 5. RQ5 — Novel vs. Repeat Targets, Độ phủ Danh mục & Độ trùng lặp Top-10

Kiểm tra khả năng dự đoán sản phẩm mới (`target_novel`) so với lặp lại (`target_repeat`), mức độ tập trung gợi ý (Gini, Top-1% item share) và ma trận Jaccard@10 giữa các mô hình.
''')

    code('''tsub = cohorts[(cohorts['phase'] == focus_phase) & (cohorts['cohort'].isin(('target_novel', 'target_repeat', 'target_mixed')))
               & (cohorts['system_variant'].isin(('baseline', 'popularity_fallback')))]
display(tsub.pivot(index='model_key', columns='cohort', values='ndcg@10'))
display(TABLES['recommendation_concentration'][
    (TABLES['recommendation_concentration']['phase'] == focus_phase)
    & (TABLES['recommendation_concentration']['cohort'] == 'warm_full')
    & (TABLES['recommendation_concentration']['system_variant'] == 'popularity_fallback')
])

for fname in ('04_novel_vs_repeat_and_coverage.png', '05_top10_jaccard_heatmap.png'):
    fpath = BENCHMARK_OUT['output_dir'] / 'figures' / fname
    if fpath.is_file():
        display(Image(filename=str(fpath)))
''')

    md('''## 6. RQ6 — Động học Huấn luyện, Chọn Siêu tham số & Tính ổn định Validation → Test

Xem bảng tuning `A0–A4` của ALS, đường cong Train BCE / Validation NDCG@10 của các mô hình Neural và độ tương quan thứ hạng Spearman giữa Validation (2021) và Test (2022).
''')

    code('''if not TABLES['als_trials'].empty:
    print('=== ALS Tuning Trials (A0-A4) ===')
    display(TABLES['als_trials'])
if not TABLES['validation_vs_test_generalization'].empty:
    print('=== Validation vs Test Generalization ===')
    display(TABLES['validation_vs_test_generalization'])

fig6 = BENCHMARK_OUT['output_dir'] / 'figures/06_training_dynamics.png'
if fig6.is_file():
    display(Image(filename=str(fig6)))
''')

    md('''## 7. RQ7 — Chi phí Hệ thống & Đường biên Pareto Chất lượng – Chi phí

Phân rã thời gian Load / Feature / Train / Exact Block Scoring / Metric, Peak RAM/VRAM và đánh dấu đường biên Pareto giữa tốc độ suy luận và `NDCG@10`.
''')

    code('''display(TABLES['system_cost_summary'][TABLES['system_cost_summary']['phase'] == focus_phase].sort_values('score_seconds'))
fig7 = BENCHMARK_OUT['output_dir'] / 'figures/07_cost_vs_quality_pareto.png'
if fig7.is_file():
    display(Image(filename=str(fig7)))
''')

    md('''## 8. Tóm tắt Kết luận Tự động (Executive Summary)''')

    code('''display(Markdown(BENCHMARK_OUT['summary_markdown']))''')

    md('''## 9. Tùy chọn — Tổng hợp Liên ngành (Cross-Category Synthesis)

Sau khi đã chạy đủ 3 notebook (`All_Beauty`, `Video_Games`, `Industrial_and_Scientific`) và gắn/copy 3 thư mục `benchmark_results/<category>` vào Input hoặc Working, điền đường dẫn vào `CROSS_CATEGORY_ROOTS` để xuất bảng **Macro-Category Benchmark** và biểu đồ so sánh giữa 3 ngành hàng.
''')

    code('''CROSS_CATEGORY_ROOTS = {
    # 'All_Beauty': '/kaggle/input/gold-benchmark-all-beauty-v1',
    # 'Video_Games': '/kaggle/input/gold-benchmark-video-games-v1',
    # 'Industrial_and_Scientific': '/kaggle/input/gold-benchmark-industrial-and-scientific-v1',
}
if CROSS_CATEGORY_ROOTS:
    cross_out = bm.compare_across_categories(CROSS_CATEGORY_ROOTS, Path(OUTPUT_ROOT) / 'cross_category')
    display(cross_out['macro_summary'][(cross_out['macro_summary']['cohort'] == 'warm_full')
                                       & (cross_out['macro_summary']['system_variant'].isin(('baseline', 'popularity_fallback')))])
    if cross_out['chart_path']:
        display(Image(filename=str(cross_out['chart_path'])))
''')

    for index, cell in enumerate(cells):
        cell['id'] = f'bench-{slug}-{index:02d}'

    notebook = dict(
        nbformat=4,
        nbformat_minor=5,
        cells=cells,
        metadata=dict(
            kernelspec=dict(display_name='Python 3', language='python', name='python3'),
            language_info=dict(name='python', version='3.11'),
        ),
    )

    target = ROOT / 'notebooks' / filename
    if target.exists():
        backups = ROOT / 'outputs/validation/recommendation-notebook-backups'
        backups.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(target, backups / f'{target.stem}_{datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")}.ipynb')
    target.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
    print(target.name)


if __name__ == '__main__':
    for category, filename, slug in NOTEBOOK_SPECS:
        build(category, filename, slug)
