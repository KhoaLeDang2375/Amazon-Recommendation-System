"""Self-contained Gold recommendation benchmark aggregator, statistical analyzer, and chart builder."""
import argparse
import hashlib
import json
import math
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from scipy import stats as scipy_stats

try:
    import gold_recommendation as rec  # Generated standalone Kaggle notebook.
except ModuleNotFoundError as error:
    if error.name != 'gold_recommendation':
        raise
    import kaggle_recommendation as rec

PROTOCOL = rec.PROTOCOL
CATEGORIES = rec.CATEGORIES
PHASES = ('validation', 'test')
MODELS = ('als', 'content', 'ncf_id', 'd0', 'd1', 'd2', 'tt0', 'tt1', 'tt2')

MODEL_LABELS = {
    'popularity': 'Popularity',
    'als': 'Implicit ALS',
    'content': 'Content-Based',
    'ncf_id': 'NCF (NeuMF)',
    'd0': 'DeepFM D0 (ID)',
    'd1': 'DeepFM D1 (+ItemText)',
    'd2': 'DeepFM D2 (+History)',
    'tt0': 'Two-Tower TT0 (ID)',
    'tt1': 'Two-Tower TT1 (+ItemText)',
    'tt2': 'Two-Tower TT2 (+History)',
}

MODEL_FAMILIES = {
    'popularity': 'Baseline',
    'als': 'Matrix Factorization',
    'content': 'Content-Based',
    'ncf_id': 'Pairwise Neural (ID)',
    'd0': 'Pairwise Neural (ID)',
    'd1': 'Pairwise Neural (Hybrid)',
    'd2': 'Pairwise Neural (Hybrid)',
    'tt0': 'Two-Tower (ID)',
    'tt1': 'Two-Tower (Hybrid)',
    'tt2': 'Two-Tower (Hybrid)',
}

PRIMARY_COHORTS = ('warm_full', 'all_queries')
HISTORY_COHORTS = ('history_0', 'history_1', 'history_2', 'history_3_4', 'history_5_plus')
TARGET_COHORTS = ('target_novel', 'target_repeat', 'target_mixed')

PAIRED_SPECS = [
    *[('popularity', m, 'RQ1_vs_popularity', f'{m} vs popularity') for m in MODELS],
    *[('als', m, 'RQ1_vs_als', f'{m} vs als') for m in MODELS if m != 'als'],
    ('als', 'ncf_id', 'RQ2_id_architecture', 'ncf_id vs als'),
    ('als', 'd0', 'RQ2_id_architecture', 'd0 vs als'),
    ('als', 'tt0', 'RQ2_id_architecture', 'tt0 vs als'),
    ('ncf_id', 'd0', 'RQ2_id_architecture', 'd0 vs ncf_id'),
    ('d0', 'tt0', 'RQ2_id_architecture', 'tt0 vs d0'),
    ('ncf_id', 'tt0', 'RQ2_id_architecture', 'tt0 vs ncf_id'),
    ('d0', 'd1', 'RQ3_deepfm_ablation', 'd1 vs d0 (item text)'),
    ('d1', 'd2', 'RQ3_deepfm_ablation', 'd2 vs d1 (history)'),
    ('d0', 'd2', 'RQ3_deepfm_ablation', 'd2 vs d0 (full hybrid)'),
    ('content', 'd1', 'RQ3_deepfm_ablation', 'd1 vs content'),
    ('content', 'd2', 'RQ3_deepfm_ablation', 'd2 vs content'),
    ('tt0', 'tt1', 'RQ3_two_tower_ablation', 'tt1 vs tt0 (item text)'),
    ('tt1', 'tt2', 'RQ3_two_tower_ablation', 'tt2 vs tt1 (history)'),
    ('tt0', 'tt2', 'RQ3_two_tower_ablation', 'tt2 vs tt0 (full hybrid)'),
    ('content', 'tt1', 'RQ3_two_tower_ablation', 'tt1 vs content'),
    ('content', 'tt2', 'RQ3_two_tower_ablation', 'tt2 vs content'),
    ('d1', 'tt1', 'RQ3_cross_hybrid', 'tt1 vs d1'),
    ('d2', 'tt2', 'RQ3_cross_hybrid', 'tt2 vs d2'),
]


def default_result_datasets(category, owner='thoandanh'):
    """Return canonical private Kaggle Dataset handles produced by notebooks 07-11."""
    if category not in CATEGORIES:
        raise ValueError(f'Unknown category: {category}')
    slug = category.lower().replace('_', '-')
    handles = {
        'als': f'{owner}/gold-als-results-{slug}-v1',
        'content': f'{owner}/gold-content-results-{slug}-v1',
        'ncf_id': f'{owner}/gold-ncf-id-results-{slug}',
    }
    for key in ('d0', 'd1', 'd2', 'tt0', 'tt1', 'tt2'):
        handles[key] = f'{owner}/gold-{key}-results-{slug}'
    return handles


def default_config(category, owner='thoandanh'):
    """Return standard benchmark configuration for one Gold category."""
    if category not in CATEGORIES:
        raise ValueError(f'Unknown category: {category}')
    slug = category.lower().replace('_', '-')
    return {
        'category': category,
        'result_owner': owner,
        'models': list(MODELS),
        'phases': list(PHASES),
        'search_roots': ['/kaggle/input', '/kaggle/working'],
        'run_roots': {},
        'gold_root': None,
        'result_datasets': default_result_datasets(category, owner),
        'allow_partial_models': False,
        'download_missing_datasets': False,
        'bootstrap_samples': 1000,
        'seed': 42,
        'top_k_overlap': 10,
        'output_root': '/kaggle/working/benchmark_results',
        'publish_benchmark': False,
        'benchmark_dataset': f'{owner}/gold-benchmark-{slug}-v1',
        'min_free_gib': 2,
    }


def validate_config(config):
    """Validate benchmark configuration types, ranges, and allowed values."""
    if config.get('category') not in CATEGORIES:
        raise ValueError('category must be one of ' + str(CATEGORIES))
    models = config.get('models')
    if not models or len(set(models)) != len(models) or any(m not in MODELS for m in models):
        raise ValueError('models must be a non-empty unique subset of ' + str(MODELS))
    phases = config.get('phases')
    if not phases or len(set(phases)) != len(phases) or any(p not in PHASES for p in phases):
        raise ValueError('phases must be a non-empty unique subset of ' + str(PHASES))
    for key in ('bootstrap_samples', 'min_free_gib'):
        if type(config.get(key)) is not int or config[key] < (1 if key == 'bootstrap_samples' else 0):
            raise ValueError(f'Invalid integer config for {key}')
    if type(config.get('seed')) is not int or not 0 <= config['seed'] < 2**32:
        raise ValueError('seed must be uint32')
    if config.get('top_k_overlap') not in (10, 20):
        raise ValueError('top_k_overlap must be 10 or 20')
    for key in ('allow_partial_models', 'download_missing_datasets', 'publish_benchmark'):
        if type(config.get(key)) is not bool:
            raise ValueError(f'{key} must be boolean')


def _model_key_from_signature(signature):
    if 'variant' in signature and signature['variant']:
        return str(signature['variant']).lower()
    return str(signature['algorithm']).lower()


def _verify_bundle_files(bundle_path):
    """Verify result_bundle.json structure and SHA256 for every listed result artifact."""
    bundle = rec.read_json(bundle_path)
    if bundle.get('format') != 'gold_recommendation_results_v1':
        raise ValueError('Unexpected result_bundle format: ' + str(bundle_path))
    run_name = bundle.get('run')
    if not run_name:
        raise ValueError('Missing run name in result_bundle: ' + str(bundle_path))
    run_root = bundle_path.parent / 'recommendation_results' / run_name
    if not run_root.is_dir():
        raise ValueError('Missing recommendation_results directory in bundle: ' + str(bundle_path))
    files = bundle.get('files', {})
    if not files:
        raise ValueError('Empty file inventory in result_bundle: ' + str(bundle_path))
    for rel, meta in files.items():
        target = rec.child(run_root, rel)
        if not target.is_file():
            raise ValueError(f'Missing bundle artifact {rel} under {run_root}')
        if target.stat().st_size != meta['bytes'] or rec.sha256(target) != meta['sha256']:
            raise ValueError(f'Bundle artifact checksum/size mismatch: {target}')
    return run_root, bundle


def _verify_single_run(run_root, category, phases, bundle=None):
    """Validate run.json, phase_complete.json, evaluation_manifest.json, and artifact hashes."""
    run_root = Path(run_root).resolve()
    run_meta = rec.read_json(run_root / 'run.json')
    if run_meta.get('status') != 'complete':
        raise ValueError(f'Run is not complete: {run_root}')
    signature = run_meta['signature']
    gold_sig = signature.get('gold', {})
    if gold_sig.get('category') != category:
        raise ValueError(f'Run category mismatch ({gold_sig.get("category")} != {category}): {run_root}')
    model_key = _model_key_from_signature(signature)
    if model_key not in MODELS:
        raise ValueError(f'Unsupported model key {model_key} in {run_root}')
    if bundle is not None and bundle.get('source') != signature:
        raise ValueError(f'Bundle source mismatch for {run_root}')

    eval_manifests = {}
    for phase in phases:
        complete_path = run_root / phase / 'phase_complete.json'
        if not complete_path.is_file():
            raise ValueError(f'Missing {phase}/phase_complete.json in {run_root}')
        complete = rec.read_json(complete_path)
        if (complete.get('status') != 'complete' or complete.get('fold') != phase
                or complete.get('source') != signature):
            raise ValueError(f'Invalid {phase}/phase_complete.json in {run_root}')
        artifacts = complete.get('artifacts', {})
        if not artifacts:
            raise ValueError(f'Empty artifacts in {complete_path}')
        # Verify lightweight/evaluation artifacts directly; skip heavy .pt hashing if bundle already verified.
        for rel, digest in artifacts.items():
            target = rec.child(run_root, rel)
            if not target.is_file():
                raise ValueError(f'Missing phase artifact {rel} in {run_root}')
            if bundle is None or not rel.endswith('.pt'):
                if rec.sha256(target) != digest:
                    raise ValueError(f'Artifact SHA256 mismatch for {rel} in {run_root}')

        eval_path = run_root / phase / 'evaluation/evaluation_manifest.json'
        if not eval_path.is_file():
            raise ValueError(f'Missing evaluation_manifest.json for {phase} in {run_root}')
        eval_meta = rec.read_json(eval_path)
        if (eval_meta.get('status') != 'complete' or eval_meta.get('fold') != phase
                or eval_meta.get('model') != model_key or eval_meta.get('source') != gold_sig):
            raise ValueError(f'Evaluation manifest mismatch for {phase} in {run_root}')
        eval_manifests[phase] = eval_meta

    return {
        'model_key': model_key,
        'run_root': run_root,
        'run_meta': run_meta,
        'signature': signature,
        'gold_signature': gold_sig,
        'bundle': bundle,
        'eval_manifests': eval_manifests,
    }


def _register_candidate(discovered, candidate):
    key = candidate['model_key']
    if key in discovered:
        prev = discovered[key]
        if prev['run_root'] == candidate['run_root']:
            return
        if prev['signature'] == candidate['signature']:
            return
        raise ValueError(
            f'Multiple distinct runs found for model "{key}" ({prev["run_root"]} vs {candidate["run_root"]}). '
            'Specify RUN_ROOTS[model] explicitly.'
        )
    discovered[key] = candidate


def discover_and_verify_runs(config):
    """Discover, optionally download, verify checksums, and cross-check Gold population parity."""
    category = config['category']
    phases = config['phases']
    requested = config['models']
    discovered = {}

    explicit = {k: v for k, v in (config.get('run_roots') or {}).items() if v}
    for model_key, raw_path in explicit.items():
        if model_key not in MODELS:
            raise ValueError(f'Unknown model key in run_roots: {model_key}')
        path = Path(raw_path).resolve()
        bundle_file = path / 'result_bundle.json'
        if bundle_file.is_file():
            run_root, bundle = _verify_bundle_files(bundle_file)
            info = _verify_single_run(run_root, category, phases, bundle=bundle)
        else:
            info = _verify_single_run(path, category, phases, bundle=None)
        if info['model_key'] != model_key:
            raise ValueError(f'RUN_ROOTS[{model_key}] points to model {info["model_key"]}')
        _register_candidate(discovered, info)

    search_roots = [Path(p) for p in (config.get('search_roots') or []) if p and Path(p).exists()]
    seen_run_roots = {v['run_root'] for v in discovered.values()}

    for root in search_roots:
        for bundle_path in sorted(root.rglob('result_bundle.json')):
            bundle_peek = rec.read_json(bundle_path)
            if bundle_peek.get('format') != 'gold_recommendation_results_v1':
                continue
            src = bundle_peek.get('source', {})
            if src.get('gold', {}).get('category') != category:
                continue
            mkey = _model_key_from_signature(src)
            if mkey not in requested or mkey in explicit:
                continue
            run_root, bundle = _verify_bundle_files(bundle_path)
            info = _verify_single_run(run_root, category, phases, bundle=bundle)
            _register_candidate(discovered, info)
            seen_run_roots.add(info['run_root'])

    for root in search_roots:
        for run_path in sorted(root.rglob('run.json')):
            run_dir = run_path.parent.resolve()
            if run_dir in seen_run_roots:
                continue
            meta = rec.read_json(run_path)
            if meta.get('status') != 'complete':
                continue
            src = meta.get('signature', {})
            if src.get('gold', {}).get('category') != category:
                continue
            mkey = _model_key_from_signature(src)
            if mkey not in requested or mkey in explicit:
                continue
            info = _verify_single_run(run_dir, category, phases, bundle=None)
            _register_candidate(discovered, info)
            seen_run_roots.add(info['run_root'])

    missing = [m for m in requested if m not in discovered]
    if missing and config.get('download_missing_datasets', False):
        import kagglehub
        rec.configure_kaggle_auth()
        handles = config.get('result_datasets', {})
        for m in list(missing):
            handle = handles.get(m)
            if not handle:
                continue
            try:
                dl_root = Path(kagglehub.dataset_download(handle))
            except Exception as exc:
                if not config.get('allow_partial_models', False):
                    raise RuntimeError(f'Failed to download result dataset {handle} for {m}: {exc}') from exc
                continue
            bundle_file = dl_root / 'result_bundle.json'
            if not bundle_file.is_file():
                raise ValueError(f'Downloaded dataset {handle} missing result_bundle.json')
            run_root, bundle = _verify_bundle_files(bundle_file)
            info = _verify_single_run(run_root, category, phases, bundle=bundle)
            if info['model_key'] != m:
                raise ValueError(f'Dataset {handle} contains model {info["model_key"]}, expected {m}')
            _register_candidate(discovered, info)
        missing = [m for m in requested if m not in discovered]

    if not discovered:
        raise ValueError(f'No completed model runs found for category {category}.')
    if missing and not config.get('allow_partial_models', False):
        raise ValueError(
            f'Missing completed runs for category {category}: {missing}. '
            'Attach/download all 9 result datasets or set ALLOW_PARTIAL_MODELS=True for an interim preview.'
        )

    # Cross-model Gold & population parity checks.
    gold_signatures = {m: info['gold_signature'] for m, info in discovered.items()}
    ref_model = next(iter(discovered))
    ref_gold = gold_signatures[ref_model]
    for m, gsig in gold_signatures.items():
        if gsig != ref_gold:
            raise ValueError(f'Gold signature mismatch between {ref_model} and {m}: {ref_gold} != {gsig}')

    if config.get('gold_root'):
        gold = rec.Gold(config['gold_root'], category)
        if gold.signature != ref_gold:
            raise ValueError(f'Attached Gold dataset signature differs from run results: {gold.signature} != {ref_gold}')

    for phase in phases:
        ref_eval = discovered[ref_model]['eval_manifests'][phase]
        ref_pop = pd.read_parquet(discovered[ref_model]['run_root'] / phase / 'evaluation/popularity_per_query.parquet')
        for m, info in discovered.items():
            em = info['eval_manifests'][phase]
            if (em['queries'], em['warm_full']) != (ref_eval['queries'], ref_eval['warm_full']):
                raise ValueError(f'Query/warm_full count mismatch in {phase} between {ref_model} and {m}')
            pop = pd.read_parquet(info['run_root'] / phase / 'evaluation/popularity_per_query.parquet')
            if len(pop) != len(ref_pop):
                raise ValueError(f'Popularity query length mismatch in {phase} between {ref_model} and {m}')
            if not (pop['query_id'].equals(ref_pop['query_id'])
                    and pop['warm_full'].equals(ref_pop['warm_full'])
                    and np.allclose(pop['ndcg@10'].to_numpy(), ref_pop['ndcg@10'].to_numpy(), atol=1e-7)):
                raise ValueError(f'Popularity baseline differs in {phase} between {ref_model} and {m}')

    ordered = {m: discovered[m] for m in requested if m in discovered}
    return ordered, missing


def _extract_model_metadata(model_key, info):
    """Extract selected trial/epoch, parameter count, and device info without reading .pt payloads."""
    root = info['run_root']
    meta = dict(selected_trial=None, selected_epoch=None, stopped_epoch=None,
                stop_reason=None, parameter_count=None, train_device=None, score_devices=None)
    if model_key == 'als':
        best_path = root / 'best_config.json'
        if best_path.is_file():
            best = rec.read_json(best_path).get('best', {})
            meta['selected_trial'] = best.get('trial')
            meta['selected_epoch'] = best.get('parameters', {}).get('iterations')
            meta['stop_reason'] = 'fixed_iterations'
        hw = info['run_meta'].get('hardware', {})
        meta['train_device'] = hw.get('als_fit_device') or info['run_meta'].get('config', {}).get('als_backend')
        meta['score_devices'] = ','.join(hw.get('score_devices', []))
    elif model_key == 'content':
        meta['selected_trial'] = 'mean_distinct'
        meta['stop_reason'] = 'non_parametric_profile'
        hw = info['run_meta'].get('hardware', {})
        meta['train_device'] = 'cpu'
        meta['score_devices'] = ','.join(hw.get('score_devices', []))
    else:
        best_path = root / 'best_config.json'
        if best_path.is_file():
            best = rec.read_json(best_path).get('best', {})
            meta['selected_trial'] = best.get('trial')
            meta['selected_epoch'] = best.get('selected_epoch') or best.get('epoch')
            meta['stopped_epoch'] = best.get('stopped_epoch')
            meta['stop_reason'] = best.get('stop_reason')
            meta['parameter_count'] = best.get('parameter_count')
        cfg = info['run_meta'].get('config', {})
        meta['train_device'] = cfg.get('train_device')
        meta['score_devices'] = ','.join(cfg.get('score_devices', []))
    return meta


def build_provenance_table(runs_info, config):
    """Build provenance_inventory DataFrame covering all requested models."""
    handles = config.get('result_datasets', {})
    rows = []
    for model_key in config['models']:
        present = model_key in runs_info
        row = dict(
            category=config['category'],
            model_key=model_key,
            model_label=MODEL_LABELS[model_key],
            family=MODEL_FAMILIES[model_key],
            status='present' if present else 'missing',
            dataset_handle=handles.get(model_key),
            bundle_sha256=None,
            run_name=None,
            gold_category_manifest_sha256=None,
            selected_trial=None,
            selected_epoch=None,
            stopped_epoch=None,
            stop_reason=None,
            parameter_count=None,
            train_device=None,
            score_devices=None,
        )
        if present:
            info = runs_info[model_key]
            row['run_name'] = info['run_root'].name
            row['bundle_sha256'] = info['bundle'].get('bundle_sha256') if info['bundle'] else None
            row['gold_category_manifest_sha256'] = info['gold_signature'].get('category_manifest')
            row.update(_extract_model_metadata(model_key, info))
        rows.append(row)
    return pd.DataFrame(rows)


def build_master_and_cohort_tables(runs_info, phases):
    """Aggregate metrics.csv and confidence_vs_popularity.json across all models and phases."""
    rows = []
    ref_model = next(iter(runs_info))
    category = runs_info[ref_model]['gold_signature']['category']

    for phase in phases:
        # Popularity baseline appears identically in every run; keep one canonical copy per phase.
        pop_df = pd.read_csv(runs_info[ref_model]['run_root'] / phase / 'evaluation/metrics.csv')
        pop_df = pop_df[pop_df['model'] == 'popularity'].copy()
        pop_df.insert(0, 'category', category)
        pop_df.insert(1, 'phase', phase)
        pop_df['model_key'] = 'popularity'
        pop_df['model_label'] = MODEL_LABELS['popularity']
        pop_df['family'] = MODEL_FAMILIES['popularity']
        pop_df['system_variant'] = 'baseline'
        pop_df['delta_ndcg10_vs_popularity'] = 0.0
        pop_df['ci95_lo_vs_popularity'] = 0.0
        pop_df['ci95_hi_vs_popularity'] = 0.0
        pop_df['significant_vs_popularity'] = False
        rows.append(pop_df)

        for model_key, info in runs_info.items():
            eval_dir = info['run_root'] / phase / 'evaluation'
            df = pd.read_csv(eval_dir / 'metrics.csv')
            df = df[df['model'] != 'popularity'].copy()
            ci_data = rec.read_json(eval_dir / 'confidence_vs_popularity.json')

            df.insert(0, 'category', category)
            df.insert(1, 'phase', phase)
            df['model_key'] = model_key
            df['model_label'] = MODEL_LABELS[model_key]
            df['family'] = MODEL_FAMILIES[model_key]
            df['system_variant'] = np.where(
                df['model'].str.endswith('_native'), 'native', 'popularity_fallback'
            )

            deltas, lo_vals, hi_vals, sig_vals = [], [], [], []
            for model_name, cohort_name in zip(df['model'], df['cohort']):
                ci_key = f'{model_name}/{cohort_name}'
                entry = ci_data.get(ci_key)
                if entry is not None:
                    lo, hi = entry['ci95']
                    deltas.append(float(entry['mean_delta']))
                    lo_vals.append(float(lo))
                    hi_vals.append(float(hi))
                    sig_vals.append(bool(lo > 0 or hi < 0))
                else:
                    deltas.append(np.nan)
                    lo_vals.append(np.nan)
                    hi_vals.append(np.nan)
                    sig_vals.append(np.nan)
            df['delta_ndcg10_vs_popularity'] = deltas
            df['ci95_lo_vs_popularity'] = lo_vals
            df['ci95_hi_vs_popularity'] = hi_vals
            df['significant_vs_popularity'] = sig_vals
            rows.append(df)

    cohort_df = pd.concat(rows, ignore_index=True)
    master_df = cohort_df[cohort_df['cohort'].isin(PRIMARY_COHORTS)].copy().reset_index(drop=True)
    return master_df, cohort_df


def _per_query_file(runs_info, phase, model_key, system_variant):
    if model_key == 'popularity':
        ref = next(iter(runs_info))
        return runs_info[ref]['run_root'] / phase / 'evaluation/popularity_per_query.parquet'
    suffix = '_native_per_query.parquet' if system_variant == 'native' else '_popularity_per_query.parquet'
    return runs_info[model_key]['run_root'] / phase / 'evaluation' / (model_key + suffix)


def build_paired_comparisons(runs_info, phases, samples=1000, seed=42):
    """Compute paired bootstrap 95% CIs on NDCG@10 and Recall@10 across RQ1-RQ3 model pairs."""
    ref_model = next(iter(runs_info))
    category = runs_info[ref_model]['gold_signature']['category']
    rows = []

    for phase in phases:
        cache = {}
        def load_pq(mkey, sys_var):
            ckey = ('popularity', 'baseline') if mkey == 'popularity' else (mkey, sys_var)
            if ckey not in cache:
                path = _per_query_file(runs_info, phase, mkey, sys_var)
                cache[ckey] = pd.read_parquet(
                    path, columns=['query_id', 'warm_full', 'ndcg@10', 'recall@10']
                )
            return cache[ckey]

        for left, right, qgroup, label in PAIRED_SPECS:
            if (left != 'popularity' and left not in runs_info) or right not in runs_info:
                continue
            for sys_var in ('popularity_fallback', 'native'):
                lf = load_pq(left, sys_var)
                rf = load_pq(right, sys_var)
                merged = lf.merge(
                    rf, on='query_id', how='outer', suffixes=('_l', '_r'),
                    validate='one_to_one', indicator=True,
                )
                if not (merged['_merge'] == 'both').all() or not (merged['warm_full_l'] == merged['warm_full_r']).all():
                    raise ValueError(f'Population mismatch in paired comparison {label} ({phase})')
                warm_mask = merged['warm_full_l'].to_numpy(bool)
                all_mask = np.ones(len(merged), dtype=bool)
                for cohort, mask in (('warm_full', warm_mask), ('all_queries', all_mask)):
                    if not mask.any():
                        continue
                    ndcg_l = merged['ndcg@10_l'].to_numpy()[mask]
                    ndcg_r = merged['ndcg@10_r'].to_numpy()[mask]
                    rec_l = merged['recall@10_l'].to_numpy()[mask]
                    rec_r = merged['recall@10_r'].to_numpy()[mask]
                    delta_ndcg = ndcg_r - ndcg_l
                    delta_rec = rec_r - rec_l
                    ci_ndcg = rec.paired_ci(delta_ndcg, samples=samples, seed=seed)
                    ci_rec = rec.paired_ci(delta_rec, samples=samples, seed=seed)
                    lo, hi = ci_ndcg['ci95']
                    sig = bool(lo > 0 or hi < 0)
                    verdict = 'right_wins' if lo > 0 else ('left_wins' if hi < 0 else 'inconclusive')
                    rows.append({
                        'category': category,
                        'phase': phase,
                        'question_group': qgroup,
                        'comparison': label,
                        'left_model': left,
                        'right_model': right,
                        'system_variant': sys_var,
                        'cohort': cohort,
                        'queries': int(mask.sum()),
                        'left_ndcg10': float(np.mean(ndcg_l)),
                        'right_ndcg10': float(np.mean(ndcg_r)),
                        'delta_ndcg10': ci_ndcg['mean_delta'],
                        'ndcg10_ci95_lo': float(lo),
                        'ndcg10_ci95_hi': float(hi),
                        'delta_recall10': ci_rec['mean_delta'],
                        'recall10_ci95_lo': float(ci_rec['ci95'][0]),
                        'recall10_ci95_hi': float(ci_rec['ci95'][1]),
                        'right_better_queries': int((delta_ndcg > 1e-12).sum()),
                        'left_better_queries': int((delta_ndcg < -1e-12).sum()),
                        'tied_queries': int((np.abs(delta_ndcg) <= 1e-12).sum()),
                        'significant': sig,
                        'verdict': verdict,
                    })
    return pd.DataFrame(rows)


def build_fallback_and_feature_diagnostics(runs_info, phases):
    """Summarize fallback_reason distributions and item/review feature coverage."""
    ref_model = next(iter(runs_info))
    category = runs_info[ref_model]['gold_signature']['category']
    fb_rows = []
    feat_rows = []

    for phase in phases:
        for model_key, info in runs_info.items():
            pq_path = info['run_root'] / phase / 'evaluation' / f'{model_key}_popularity_per_query.parquet'
            df = pd.read_parquet(pq_path, columns=['warm_full', 'native_available', 'fallback_used', 'fallback_reason'])
            for cohort, mask in (('all_queries', np.ones(len(df), dtype=bool)),
                                 ('warm_full', df['warm_full'].to_numpy(bool))):
                sub = df.loc[mask]
                n = len(sub)
                counts = sub['fallback_reason'].value_counts().to_dict()
                for reason in ('none', 'cold_user', 'no_usable_content_profile', 'zero_or_invalid_user_factor', 'partial_list_fill'):
                    c = int(counts.get(reason, 0))
                    if c == 0 and reason not in ('none', 'cold_user', 'partial_list_fill'):
                        continue
                    fb_rows.append({
                        'category': category,
                        'phase': phase,
                        'model_key': model_key,
                        'cohort': cohort,
                        'queries': n,
                        'fallback_reason': reason,
                        'count': c,
                        'share': float(c / n) if n else 0.0,
                    })

            phase_root = info['run_root'] / phase
            if model_key == 'content' and (phase_root / 'content_profiles.json').is_file():
                cp = rec.read_json(phase_root / 'content_profiles.json')
                emb = cp.get('embedding', {})
                prof = cp.get('profiles', {})
                feat_rows.append({
                    'category': category,
                    'phase': phase,
                    'model_key': model_key,
                    'candidate_items': emb.get('candidate_items'),
                    'items_with_vectors': emb.get('items_with_vectors'),
                    'item_text_coverage': (emb.get('items_with_vectors', 0) / emb['candidate_items']) if emb.get('candidate_items') else None,
                    'known_queries': prof.get('known_queries'),
                    'usable_profile_queries': prof.get('usable_profile_queries'),
                    'empty_history_or_profile_queries': prof.get('queries_with_no_usable_history'),
                    'anchors': None,
                    'empty_rating_anchors': None,
                    'empty_review_anchors': None,
                })
            elif (phase_root / 'item_features.json').is_file() or (phase_root / 'features/features.json').is_file():
                item_info = rec.read_json(phase_root / 'item_features.json') if (phase_root / 'item_features.json').is_file() else {}
                d2_info = rec.read_json(phase_root / 'features/features.json') if (phase_root / 'features/features.json').is_file() else {}
                cand = item_info.get('candidate_items')
                with_vec = item_info.get('items_with_vectors')
                feat_rows.append({
                    'category': category,
                    'phase': phase,
                    'model_key': model_key,
                    'candidate_items': cand,
                    'items_with_vectors': with_vec,
                    'item_text_coverage': (with_vec / cand) if cand else None,
                    'known_queries': None,
                    'usable_profile_queries': None,
                    'empty_history_or_profile_queries': None,
                    'anchors': d2_info.get('anchors'),
                    'empty_rating_anchors': d2_info.get('empty_rating_anchors'),
                    'empty_review_anchors': d2_info.get('empty_review_anchors'),
                })

    return pd.DataFrame(fb_rows), pd.DataFrame(feat_rows)


def _read_topk_matrix(path, k):
    table = pq.read_table(path, columns=['query_id', 'item_indices'])
    qids = table.column('query_id').to_pylist()
    raw = table.column('item_indices').to_pylist()
    arr = np.full((len(raw), k), -1, dtype=np.int32)
    for idx, row in enumerate(raw):
        take = min(k, len(row))
        if take:
            arr[idx, :take] = row[:take]
    return qids, arr


def _mean_jaccard_at_k(a, b, block_size=4096):
    total = 0.0
    n = len(a)
    if n == 0:
        return np.nan
    for start in range(0, n, block_size):
        stop = min(start + block_size, n)
        ab = a[start:stop]
        bb = b[start:stop]
        valid_a = (ab >= 0).sum(axis=1)
        valid_b = (bb >= 0).sum(axis=1)
        inter = ((ab[:, :, None] == bb[:, None, :]) & (ab[:, :, None] >= 0)).any(axis=2).sum(axis=1)
        union = valid_a + valid_b - inter
        jac = np.where(union > 0, inter / np.maximum(union, 1), 1.0)
        total += float(jac.sum())
    return total / n


def _gini_from_counts(counts):
    if len(counts) == 0 or counts.sum() == 0:
        return 0.0
    sorted_c = np.sort(counts.astype(np.float64))
    n = len(sorted_c)
    index = np.arange(1, n + 1, dtype=np.float64)
    return float((2.0 * np.sum(index * sorted_c) / (n * np.sum(sorted_c))) - (n + 1.0) / n)


def build_topk_overlap_and_diversity(runs_info, phases, k=10):
    """Compute pairwise Top-K Jaccard overlap and recommendation concentration/Gini metrics."""
    ref_model = next(iter(runs_info))
    category = runs_info[ref_model]['gold_signature']['category']
    jaccard_rows = []
    conc_rows = []

    for phase in phases:
        items_dir = runs_info[ref_model]['run_root'] / phase / 'mappings/items'
        total_candidates = None
        if items_dir.is_dir():
            total_candidates = sum(pq.ParquetFile(p).metadata.num_rows for p in items_dir.glob('*.parquet'))

        pop_meta = pd.read_parquet(
            runs_info[ref_model]['run_root'] / phase / 'evaluation/popularity_per_query.parquet',
            columns=['query_id', 'warm_full'],
        )
        warm_mask = pop_meta['warm_full'].to_numpy(bool)
        all_mask = np.ones(len(pop_meta), dtype=bool)
        ref_qids = pop_meta['query_id'].tolist()

        for sys_var in ('popularity_fallback', 'native'):
            # Collect top-K arrays for popularity (for fallback mode) + available models
            model_arrays = {}
            if sys_var == 'popularity_fallback':
                qids, arr = _read_topk_matrix(
                    runs_info[ref_model]['run_root'] / phase / 'evaluation/popularity_top20.parquet', k
                )
                if qids != ref_qids:
                    raise ValueError(f'Top-20 query_id order mismatch for popularity in {phase}')
                model_arrays['popularity'] = arr

            for mkey, info in runs_info.items():
                suffix = '_native_top20.parquet' if sys_var == 'native' else '_popularity_top20.parquet'
                qids, arr = _read_topk_matrix(info['run_root'] / phase / 'evaluation' / (mkey + suffix), k)
                if qids != ref_qids:
                    raise ValueError(f'Top-20 query_id order mismatch for {mkey} in {phase}')
                model_arrays[mkey] = arr

            # Concentration / Gini per model and cohort
            for mkey, arr in model_arrays.items():
                for cohort, mask in (('warm_full', warm_mask), ('all_queries', all_mask)):
                    if not mask.any():
                        continue
                    sub = arr[mask]
                    flat = sub[sub >= 0]
                    if len(flat) == 0:
                        conc_rows.append({
                            'category': category, 'phase': phase, 'model_key': mkey,
                            'system_variant': sys_var, 'cohort': cohort, 'k': k,
                            'queries': int(mask.sum()), 'total_slots_filled': 0,
                            'distinct_recommended_items': 0,
                            'catalog_coverage_at_k': 0.0 if total_candidates else None,
                            'top1_item_share': 0.0, 'top10_items_share': 0.0,
                            'top1pct_items_share': 0.0, 'gini_index': 0.0, 'normalized_entropy': 0.0,
                        })
                        continue
                    _, counts = np.unique(flat, return_counts=True)
                    counts_desc = np.sort(counts)[::-1]
                    total_slots = int(counts.sum())
                    distinct = len(counts)
                    probs = counts_desc / total_slots
                    entropy = float(-np.sum(probs * np.log(probs)))
                    norm_entropy = float(entropy / math.log(distinct)) if distinct > 1 else 0.0
                    top1pct_n = max(1, int(math.ceil((total_candidates or distinct) * 0.01)))
                    conc_rows.append({
                        'category': category,
                        'phase': phase,
                        'model_key': mkey,
                        'system_variant': sys_var,
                        'cohort': cohort,
                        'k': k,
                        'queries': int(mask.sum()),
                        'total_slots_filled': total_slots,
                        'distinct_recommended_items': int(distinct),
                        'catalog_coverage_at_k': float(distinct / total_candidates) if total_candidates else None,
                        'top1_item_share': float(counts_desc[0] / total_slots),
                        'top10_items_share': float(counts_desc[:10].sum() / total_slots),
                        'top1pct_items_share': float(counts_desc[:top1pct_n].sum() / total_slots),
                        'gini_index': _gini_from_counts(counts),
                        'normalized_entropy': norm_entropy,
                    })

            # Pairwise Jaccard@k across models
            keys = list(model_arrays.keys())
            for cohort, mask in (('warm_full', warm_mask), ('all_queries', all_mask)):
                if not mask.any():
                    continue
                for i, ma in enumerate(keys):
                    for j, mb in enumerate(keys):
                        if j < i:
                            continue
                        val = 1.0 if i == j else _mean_jaccard_at_k(model_arrays[ma][mask], model_arrays[mb][mask])
                        jaccard_rows.append({
                            'category': category, 'phase': phase, 'system_variant': sys_var,
                            'cohort': cohort, 'k': k, 'model_a': ma, 'model_b': mb,
                            'mean_jaccard': float(val),
                        })
                        if i != j:
                            jaccard_rows.append({
                                'category': category, 'phase': phase, 'system_variant': sys_var,
                                'cohort': cohort, 'k': k, 'model_a': mb, 'model_b': ma,
                                'mean_jaccard': float(val),
                            })

    return pd.DataFrame(jaccard_rows), pd.DataFrame(conc_rows)


def build_training_dynamics(runs_info, master_df):
    """Aggregate ALS trials, neural loss/validation curves, and validation-to-test generalization."""
    ref_model = next(iter(runs_info))
    category = runs_info[ref_model]['gold_signature']['category']

    als_rows = []
    if 'als' in runs_info:
        als_root = runs_info['als']['run_root']
        if (als_root / 'trials.csv').is_file():
            trials_df = pd.read_csv(als_root / 'trials.csv')
            best_trial = rec.read_json(als_root / 'best_config.json').get('best', {}).get('trial')
            for rec_row in trials_df.to_dict(orient='records'):
                tname = rec_row['trial']
                tjson = als_root / 'trials' / tname / 'trial_result.json'
                fit_sec = rank_sec = None
                if tjson.is_file():
                    tr = rec.read_json(tjson)
                    fit_sec = tr.get('fit_resources', {}).get('seconds')
                    rank_sec = tr.get('ranking_resources', {}).get('seconds')
                rec_row.update({
                    'category': category,
                    'is_selected': (tname == best_trial),
                    'fit_seconds': fit_sec,
                    'ranking_seconds': rank_sec,
                })
                als_rows.append(rec_row)
    als_trials_df = pd.DataFrame(als_rows)

    loss_frames = []
    val_frames = []
    for mkey, info in runs_info.items():
        if mkey in ('als', 'content'):
            continue
        root = info['run_root']
        best_meta = rec.read_json(root / 'best_config.json').get('best', {}) if (root / 'best_config.json').is_file() else {}
        selected_epoch = best_meta.get('selected_epoch') or best_meta.get('epoch')
        stopped_epoch = best_meta.get('stopped_epoch')
        stop_reason = best_meta.get('stop_reason')
        for phase, trial_dir in [('validation', p) for p in sorted((root / 'trials').glob('*')) if p.is_dir()] + [
            ('test_refit', root / 'test/model')
        ]:
            loss_path = trial_dir / 'loss.csv'
            if loss_path.is_file():
                ldf = pd.read_csv(loss_path)
                ldf.insert(0, 'category', category)
                ldf.insert(1, 'model_key', mkey)
                ldf.insert(2, 'fit_phase', phase)
                ldf.insert(3, 'trial_name', trial_dir.name if phase == 'validation' else 'refit')
                ldf['selected_epoch'] = selected_epoch
                ldf['stopped_epoch'] = stopped_epoch
                ldf['stop_reason'] = stop_reason
                loss_frames.append(ldf)
            val_path = trial_dir / 'validation.csv'
            if phase == 'validation' and val_path.is_file():
                vdf = pd.read_csv(val_path)
                vdf.insert(0, 'category', category)
                vdf.insert(1, 'model_key', mkey)
                vdf.insert(2, 'trial_name', trial_dir.name)
                vdf['selected_epoch'] = selected_epoch
                vdf['stopped_epoch'] = stopped_epoch
                vdf['stop_reason'] = stop_reason
                val_frames.append(vdf)

    neural_loss_df = pd.concat(loss_frames, ignore_index=True) if loss_frames else pd.DataFrame()
    neural_val_df = pd.concat(val_frames, ignore_index=True) if val_frames else pd.DataFrame()

    # Validation vs Test generalization comparison
    gen_rows = []
    if {'validation', 'test'}.issubset(set(master_df['phase'].unique())):
        sub = master_df[master_df['system_variant'].isin(('baseline', 'popularity_fallback'))].copy()
        for cohort in PRIMARY_COHORTS:
            csub = sub[sub['cohort'] == cohort]
            val_s = csub[csub['phase'] == 'validation'].set_index('model_key')
            test_s = csub[csub['phase'] == 'test'].set_index('model_key')
            common = [m for m in val_s.index if m in test_s.index]
            if not common:
                continue
            val_ndcg = val_s.loc[common, 'ndcg@10']
            test_ndcg = test_s.loc[common, 'ndcg@10']
            val_ranks = val_ndcg.rank(ascending=False, method='min')
            test_ranks = test_ndcg.rank(ascending=False, method='min')
            rho = float(scipy_stats.spearmanr(val_ndcg.to_numpy(), test_ndcg.to_numpy()).statistic) if len(common) >= 3 else np.nan
            for m in common:
                gen_rows.append({
                    'category': category,
                    'cohort': cohort,
                    'model_key': m,
                    'model_label': MODEL_LABELS[m],
                    'validation_ndcg10': float(val_ndcg.loc[m]),
                    'test_ndcg10': float(test_ndcg.loc[m]),
                    'relative_change_pct': float((test_ndcg.loc[m] - val_ndcg.loc[m]) / max(val_ndcg.loc[m], 1e-12) * 100.0),
                    'validation_rank': int(val_ranks.loc[m]),
                    'test_rank': int(test_ranks.loc[m]),
                    'rank_shift': int(val_ranks.loc[m] - test_ranks.loc[m]),
                    'spearman_rho_val_test': rho,
                })
    generalization_df = pd.DataFrame(gen_rows)
    return als_trials_df, neural_loss_df, neural_val_df, generalization_df


def _read_resource_seconds_and_mem(path):
    if not path.is_file():
        return 0.0, 0, 0
    data = rec.read_json(path)
    sec = float(data.get('seconds', 0.0) or 0.0)
    rss = int(data.get('sampled_peak_rss_bytes', 0) or 0)
    vram_dict = data.get('sampled_device_used_vram_bytes', {}) or {}
    vram = max((int(v) for v in vram_dict.values()), default=0)
    return sec, rss, vram


def _pareto_flags(points_df, time_col, quality_col):
    """Mark rows where no other row has both strictly better quality and <= time (or <= time and > quality)."""
    flags = np.ones(len(points_df), dtype=bool)
    times = points_df[time_col].to_numpy(dtype=np.float64)
    quals = points_df[quality_col].to_numpy(dtype=np.float64)
    for i in range(len(points_df)):
        if not np.isfinite(times[i]) or not np.isfinite(quals[i]):
            flags[i] = False
            continue
        dominated = ((times <= times[i]) & (quals >= quals[i]) & ((times < times[i]) | (quals > quals[i]))).any()
        flags[i] = not bool(dominated)
    return flags


def build_system_cost_table(runs_info, master_df, phases):
    """Collect per-phase execution time, memory, throughput, parameters, and Pareto flags."""
    ref_model = next(iter(runs_info))
    category = runs_info[ref_model]['gold_signature']['category']
    rows = []

    for phase in phases:
        for model_key, info in runs_info.items():
            root = info['run_root']
            phase_root = root / phase
            eval_meta = info['eval_manifests'][phase]
            queries = int(eval_meta['queries'])

            load_s, load_rss, load_vram = _read_resource_seconds_and_mem(phase_root / 'load_resources.json')
            feat_s, feat_rss, feat_vram = _read_resource_seconds_and_mem(phase_root / 'feature_resources.json')
            score_s, score_rss, score_vram = _read_resource_seconds_and_mem(phase_root / 'score_resources.json')
            export_s, export_rss, export_vram = _read_resource_seconds_and_mem(phase_root / 'tower_export_resources.json')
            metric_s, metric_rss, metric_vram = _read_resource_seconds_and_mem(phase_root / 'metric_resources.json')

            fit_s = 0.0
            fit_rss = 0
            fit_vram = 0
            param_count = None
            selected_epoch = None
            stopped_epoch = None
            stop_reason = None

            if model_key == 'als':
                best_trial = rec.read_json(root / 'best_config.json').get('best', {}).get('trial')
                fit_manifest = (root / 'trials' / best_trial / 'fit_manifest.json') if phase == 'validation' else (phase_root / 'model/fit_manifest.json')
                if fit_manifest.is_file():
                    res = rec.read_json(fit_manifest).get('resources', {})
                    fit_s = float(res.get('seconds', 0.0) or 0.0)
                    fit_rss = int(res.get('sampled_peak_rss_bytes', 0) or 0)
                    fit_vram = max((int(v) for v in (res.get('sampled_device_used_vram_bytes') or {}).values()), default=0)
                if phase == 'validation' and (root / 'trials.csv').is_file():
                    # Sum tuning fit + warm scoring across all trials for full validation cost transparency.
                    tuning_sec = 0.0
                    for tjson in (root / 'trials').glob('*/trial_result.json'):
                        tr = rec.read_json(tjson)
                        tuning_sec += float(tr.get('fit_resources', {}).get('seconds', 0.0) or 0.0)
                        tuning_sec += float(tr.get('ranking_resources', {}).get('seconds', 0.0) or 0.0)
                    fit_s = tuning_sec if tuning_sec > 0 else fit_s
                stop_reason = 'fixed_iterations'
            elif model_key == 'content':
                if (phase_root / 'content_profiles.json').is_file():
                    res = rec.read_json(phase_root / 'content_profiles.json').get('resources', {})
                    feat_s = float(res.get('seconds', 0.0) or 0.0)
                    feat_rss = int(res.get('sampled_peak_rss_bytes', 0) or 0)
                    feat_vram = max((int(v) for v in (res.get('sampled_device_used_vram_bytes') or {}).values()), default=0)
                stop_reason = 'non_parametric_profile'
            else:
                best_meta = rec.read_json(root / 'best_config.json').get('best', {})
                selected_trial = best_meta.get('trial', 'C8')
                selected_epoch = best_meta.get('selected_epoch') or best_meta.get('epoch')
                stopped_epoch = best_meta.get('stopped_epoch')
                stop_reason = best_meta.get('stop_reason')
                param_count = best_meta.get('parameter_count')
                tdir = (root / 'trials' / selected_trial) if phase == 'validation' else (phase_root / 'model')
                if (tdir / 'fit_budget.json').is_file() and param_count is None:
                    param_count = rec.read_json(tdir / 'fit_budget.json').get('parameters')
                if (tdir / 'trial.json').is_file():
                    tj = rec.read_json(tdir / 'trial.json')
                    for ep in tj.get('epochs', []):
                        ep_res = ep.get('resources', {})
                        fit_s += float(ep_res.get('seconds', ep.get('seconds', 0.0)) or 0.0)
                        fit_rss = max(fit_rss, int(ep_res.get('sampled_peak_rss_bytes', 0) or 0))
                        fit_vram = max(fit_vram, max((int(v) for v in (ep_res.get('sampled_device_used_vram_bytes') or {}).values()), default=0))
                    if phase == 'validation':
                        for ev in tj.get('evaluations', []):
                            ev_res = ev.get('scoring_resources', {})
                            fit_s += float(ev_res.get('seconds', 0.0) or 0.0)
                            fit_rss = max(fit_rss, int(ev_res.get('sampled_peak_rss_bytes', 0) or 0))
                            fit_vram = max(fit_vram, max((int(v) for v in (ev_res.get('sampled_device_used_vram_bytes') or {}).values()), default=0))

            total_s = load_s + feat_s + fit_s + score_s + export_s + metric_s
            peak_rss = max(load_rss, feat_rss, fit_rss, score_rss, export_rss, metric_rss)
            peak_vram = max(load_vram, feat_vram, fit_vram, score_vram, export_vram, metric_vram)

            warm_row = master_df[
                (master_df['phase'] == phase)
                & (master_df['model_key'] == model_key)
                & (master_df['system_variant'] == 'popularity_fallback')
                & (master_df['cohort'] == 'warm_full')
            ]
            all_row = master_df[
                (master_df['phase'] == phase)
                & (master_df['model_key'] == model_key)
                & (master_df['system_variant'] == 'popularity_fallback')
                & (master_df['cohort'] == 'all_queries')
            ]
            warm_ndcg = float(warm_row['ndcg@10'].iloc[0]) if len(warm_row) else np.nan
            all_ndcg = float(all_row['ndcg@10'].iloc[0]) if len(all_row) else np.nan
            native_cov = float(all_row['native_coverage'].iloc[0]) if len(all_row) else np.nan
            scored_queries = queries * native_cov if np.isfinite(native_cov) else queries

            rows.append({
                'category': category,
                'phase': phase,
                'model_key': model_key,
                'model_label': MODEL_LABELS[model_key],
                'family': MODEL_FAMILIES[model_key],
                'parameter_count': param_count,
                'selected_epoch': selected_epoch,
                'stopped_epoch': stopped_epoch,
                'stop_reason': stop_reason,
                'load_seconds': round(load_s, 3),
                'feature_seconds': round(feat_s, 3),
                'fit_and_val_seconds': round(fit_s, 3),
                'score_seconds': round(score_s, 3),
                'tower_export_seconds': round(export_s, 3),
                'metric_seconds': round(metric_s, 3),
                'total_phase_seconds': round(total_s, 3),
                'queries_per_second': round(scored_queries / max(score_s, 1e-9), 2) if score_s > 0 else np.nan,
                'peak_rss_gib': round(peak_rss / (1024**3), 4),
                'peak_vram_gib': round(peak_vram / (1024**3), 4),
                'warm_full_ndcg10': warm_ndcg,
                'all_queries_ndcg10': all_ndcg,
                'is_pareto_score_time': False,
                'is_pareto_total_time': False,
            })

    cost_df = pd.DataFrame(rows)
    for phase in phases:
        mask = cost_df['phase'] == phase
        if not mask.any():
            continue
        cost_df.loc[mask, 'is_pareto_score_time'] = _pareto_flags(cost_df.loc[mask], 'score_seconds', 'warm_full_ndcg10')
        cost_df.loc[mask, 'is_pareto_total_time'] = _pareto_flags(cost_df.loc[mask], 'total_phase_seconds', 'warm_full_ndcg10')
    return cost_df


def _save_fig(fig, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout()
    fig.savefig(path, dpi=150, bbox_inches='tight')
    plt.close(fig)


def generate_charts(tables, figures_dir, category):
    """Generate 7 standardized publication-ready PNG figures for RQ1-RQ7."""
    matplotlib.use('Agg')
    figures_dir = Path(figures_dir)
    figures_dir.mkdir(parents=True, exist_ok=True)
    generated = []

    master = tables['master_metrics']
    paired = tables['paired_comparisons']
    cohorts = tables['cohort_metrics']
    jaccard = tables['top10_jaccard_overlap']
    conc = tables['recommendation_concentration']
    loss_df = tables['neural_loss_curves']
    val_df = tables['neural_validation_curves']
    cost_df = tables['system_cost_summary']

    focus_phase = 'test' if 'test' in master['phase'].unique() else master['phase'].iloc[0]

    # 1. Master NDCG@10 bar chart
    sub = master[(master['system_variant'].isin(('baseline', 'popularity_fallback')))].copy()
    if not sub.empty:
        fig, axes = plt.subplots(1, 2, figsize=(14, 5.5), sharey=True)
        order = ['popularity'] + [m for m in MODELS if m in sub['model_key'].unique()]
        for ax, cohort in zip(axes, PRIMARY_COHORTS):
            piv = sub[sub['cohort'] == cohort].pivot(index='model_key', columns='phase', values='ndcg@10').reindex(order)
            piv.index = [MODEL_LABELS[k] for k in piv.index]
            piv.plot.barh(ax=ax, width=0.72)
            ax.invert_yaxis()
            ax.set_title(f'{category} — {cohort}')
            ax.set_xlabel('NDCG@10 (+Popularity fallback)')
            ax.grid(axis='x', linestyle='--', alpha=0.4)
        fig.suptitle(f'RQ1/RQ2: Overall Ranking Quality ({category})', fontsize=13, fontweight='bold')
        p = figures_dir / '01_master_ndcg10_comparison.png'
        _save_fig(fig, p)
        generated.append(p)

    # 2. Paired CI Forest Plot (test or focus phase, warm_full, popularity_fallback)
    psub = paired[(paired['phase'] == focus_phase) & (paired['cohort'] == 'warm_full') & (paired['system_variant'] == 'popularity_fallback')]
    if not psub.empty:
        fig, ax = plt.subplots(figsize=(10, max(4.5, 0.38 * len(psub))))
        y = np.arange(len(psub))
        deltas = psub['delta_ndcg10'].to_numpy()
        err_lo = deltas - psub['ndcg10_ci95_lo'].to_numpy()
        err_hi = psub['ndcg10_ci95_hi'].to_numpy() - deltas
        colors = ['#1f77b4' if s else '#7f7f7f' for s in psub['significant']]
        ax.axvline(0.0, color='red', linestyle='--', linewidth=1.1)
        for idx in range(len(psub)):
            ax.errorbar(deltas[idx], y[idx], xerr=[[err_lo[idx]], [err_hi[idx]]], fmt='o', color=colors[idx], capsize=3)
        ax.set_yticks(y)
        ax.set_yticklabels([f"[{r.question_group}] {r.comparison}" for r in psub.itertuples(index=False)], fontsize=9)
        ax.invert_yaxis()
        ax.set_xlabel('Delta NDCG@10 (95% Paired Bootstrap CI)')
        ax.set_title(f'RQ2/RQ3: Paired Effect Sizes & Ablation ({category} / {focus_phase} / warm_full)')
        ax.grid(axis='x', linestyle='--', alpha=0.4)
        p = figures_dir / '02_paired_ci_forest_plot.png'
        _save_fig(fig, p)
        generated.append(p)

    # 3. History length cohorts line plot
    hsub = cohorts[(cohorts['phase'] == focus_phase) & (cohorts['cohort'].isin(HISTORY_COHORTS)) & (cohorts['system_variant'].isin(('baseline', 'popularity_fallback')))].copy()
    if not hsub.empty:
        fig, ax = plt.subplots(figsize=(11, 5.5))
        bins = [c for c in HISTORY_COHORTS if c in hsub['cohort'].unique()]
        for mkey in ['popularity'] + [m for m in MODELS if m in hsub['model_key'].unique()]:
            mdf = hsub[hsub['model_key'] == mkey].set_index('cohort').reindex(bins)
            ax.plot(bins, mdf['ndcg@10'], marker='o', label=MODEL_LABELS[mkey])
        ax.set_ylabel('NDCG@10')
        ax.set_xlabel('User History Length Bin (Train Distinct Items)')
        ax.set_title(f'RQ4: Performance Across History Sparsity ({category} / {focus_phase})')
        ax.grid(True, linestyle='--', alpha=0.4)
        ax.legend(bbox_to_anchor=(1.02, 1), loc='upper left', fontsize=8)
        p = figures_dir / '03_history_length_cohorts.png'
        _save_fig(fig, p)
        generated.append(p)

    # 4. Novel vs Repeat & Catalog Coverage trade-off
    fig, axes = plt.subplots(1, 2, figsize=(14, 5.2))
    tsub = cohorts[(cohorts['phase'] == focus_phase) & (cohorts['cohort'].isin(('target_novel', 'target_repeat'))) & (cohorts['system_variant'].isin(('baseline', 'popularity_fallback')))]
    if not tsub.empty:
        order = ['popularity'] + [m for m in MODELS if m in tsub['model_key'].unique()]
        piv = tsub.pivot(index='model_key', columns='cohort', values='ndcg@10').reindex(order)
        piv.index = [MODEL_LABELS[k] for k in piv.index]
        piv.plot.bar(ax=axes[0], rot=30)
        axes[0].set_ylabel('NDCG@10')
        axes[0].set_title(f'RQ5a: Novel vs Repeat Targets ({focus_phase})')
        axes[0].grid(axis='y', linestyle='--', alpha=0.4)
    csub = master[(master['phase'] == focus_phase) & (master['cohort'] == 'warm_full') & (master['system_variant'].isin(('baseline', 'popularity_fallback')))]
    if not csub.empty:
        axes[1].scatter(csub['catalog_coverage_at10'], csub['ndcg@10'], s=70, color='#2ca02c')
        for mkey, cov, ndcg in zip(csub['model_key'], csub['catalog_coverage_at10'], csub['ndcg@10']):
            if pd.notna(cov) and pd.notna(ndcg):
                axes[1].annotate(str(mkey).upper(), (cov, ndcg), fontsize=8, xytext=(4, 4), textcoords='offset points')
        axes[1].set_xlabel('CatalogCoverage@10')
        axes[1].set_ylabel('Warm-full NDCG@10')
        axes[1].set_title(f'RQ5b: Accuracy vs Catalog Coverage ({focus_phase})')
        axes[1].grid(True, linestyle='--', alpha=0.4)
    p = figures_dir / '04_novel_vs_repeat_and_coverage.png'
    _save_fig(fig, p)
    generated.append(p)

    # 5. Top-10 Jaccard Overlap Heatmap
    jsub = jaccard[(jaccard['phase'] == focus_phase) & (jaccard['cohort'] == 'warm_full') & (jaccard['system_variant'] == 'popularity_fallback')]
    if not jsub.empty:
        order = ['popularity'] + [m for m in MODELS if m in jsub['model_a'].unique()]
        mat = jsub.pivot(index='model_a', columns='model_b', values='mean_jaccard').reindex(index=order, columns=order)
        fig, ax = plt.subplots(figsize=(8.5, 7))
        im = ax.imshow(mat.to_numpy(dtype=float), vmin=0.0, vmax=1.0, cmap='YlGnBu')
        ax.set_xticks(np.arange(len(order)))
        ax.set_yticks(np.arange(len(order)))
        ax.set_xticklabels([m.upper() for m in order], rotation=35, ha='right', fontsize=9)
        ax.set_yticklabels([m.upper() for m in order], fontsize=9)
        for i in range(len(order)):
            for j in range(len(order)):
                val = mat.iloc[i, j]
                if np.isfinite(val):
                    ax.text(j, i, f'{val:.2f}', ha='center', va='center', color='white' if val > 0.55 else 'black', fontsize=8)
        fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04, label='Mean Jaccard@10')
        ax.set_title(f'RQ5c: Top-10 Prediction Overlap ({category} / {focus_phase} / warm_full)')
        p = figures_dir / '05_top10_jaccard_heatmap.png'
        _save_fig(fig, p)
        generated.append(p)

    # 6. Training Dynamics (Loss + Validation NDCG@10)
    if not loss_df.empty or not val_df.empty:
        fig, axes = plt.subplots(1, 2, figsize=(14, 5))
        if not loss_df.empty:
            vloss = loss_df[loss_df['fit_phase'] == 'validation']
            for mkey, grp in vloss.groupby('model_key', sort=False):
                axes[0].plot(grp['epoch'], grp['loss'], marker='.', label=MODEL_LABELS.get(mkey, mkey))
            axes[0].set_title('RQ6a: Validation Phase Train BCE Loss')
            axes[0].set_xlabel('Epoch')
            axes[0].set_ylabel('Mean BCE Loss')
            axes[0].grid(True, linestyle='--', alpha=0.4)
            axes[0].legend(fontsize=8)
        if not val_df.empty:
            for mkey, grp in val_df.groupby('model_key', sort=False):
                axes[1].plot(grp['epoch'], grp['ndcg_at10'], marker='o', label=MODEL_LABELS.get(mkey, mkey))
            axes[1].set_title('RQ6b: Validation Warm-Full NDCG@10 Trajectory')
            axes[1].set_xlabel('Epoch')
            axes[1].set_ylabel('Warm-full NDCG@10')
            axes[1].grid(True, linestyle='--', alpha=0.4)
            axes[1].legend(fontsize=8)
        p = figures_dir / '06_training_dynamics.png'
        _save_fig(fig, p)
        generated.append(p)

    # 7. System Cost vs Quality Pareto
    cs = cost_df[cost_df['phase'] == focus_phase]
    if not cs.empty:
        fig, axes = plt.subplots(1, 2, figsize=(14, 5.2))
        labels = [MODEL_LABELS[k] for k in cs['model_key']]
        cols = ['load_seconds', 'feature_seconds', 'fit_and_val_seconds', 'score_seconds', 'tower_export_seconds', 'metric_seconds']
        bottom = np.zeros(len(cs))
        x = np.arange(len(cs))
        for col in cols:
            vals = cs[col].fillna(0).to_numpy()
            axes[0].bar(x, vals, bottom=bottom, label=col.replace('_seconds', ''))
            bottom += vals
        axes[0].set_xticks(x)
        axes[0].set_xticklabels([k.upper() for k in cs['model_key']], rotation=30, ha='right', fontsize=9)
        axes[0].set_ylabel('Seconds')
        axes[0].set_title(f'RQ7a: Phase Execution Time Breakdown ({focus_phase})')
        axes[0].legend(fontsize=8)
        axes[0].grid(axis='y', linestyle='--', alpha=0.4)

        valid_sc = cs[cs['score_seconds'] > 0]
        if not valid_sc.empty:
            for is_p, color, label in ((True, '#d62728', 'Pareto Frontier'), (False, '#1f77b4', 'Dominated')):
                part = valid_sc[valid_sc['is_pareto_score_time'] == is_p]
                if not part.empty:
                    axes[1].scatter(part['score_seconds'], part['warm_full_ndcg10'], color=color, s=75, label=label)
            for r in valid_sc.itertuples(index=False):
                axes[1].annotate(r.model_key.upper(), (r.score_seconds, r.warm_full_ndcg10), fontsize=8, xytext=(4, 4), textcoords='offset points')
            axes[1].set_xscale('log')
            axes[1].set_xlabel('Exact Scoring Time (seconds, log scale)')
            axes[1].set_ylabel('Warm-full NDCG@10')
            axes[1].set_title(f'RQ7b: Scoring Cost vs Ranking Quality ({focus_phase})')
            axes[1].legend(fontsize=8)
            axes[1].grid(True, linestyle='--', alpha=0.4)
        p = figures_dir / '07_cost_vs_quality_pareto.png'
        _save_fig(fig, p)
        generated.append(p)

    return generated


def build_executive_summary(category, tables, missing_models):
    """Synthesize quantitative findings answering RQ1-RQ7 into JSON and Markdown."""
    master = tables['master_metrics']
    paired = tables['paired_comparisons']
    cohorts = tables['cohort_metrics']
    cost_df = tables['system_cost_summary']
    loss_df = tables['neural_loss_curves']
    focus_phase = 'test' if 'test' in master['phase'].unique() else master['phase'].iloc[0]

    sys_sub = master[(master['phase'] == focus_phase) & (master['system_variant'].isin(('baseline', 'popularity_fallback')))]
    warm_df = sys_sub[sys_sub['cohort'] == 'warm_full'].sort_values('ndcg@10', ascending=False)
    all_df = sys_sub[sys_sub['cohort'] == 'all_queries'].sort_values('ndcg@10', ascending=False)

    best_warm = warm_df.iloc[0].to_dict() if len(warm_df) else {}
    best_all = all_df.iloc[0].to_dict() if len(all_df) else {}
    pop_warm = warm_df[warm_df['model_key'] == 'popularity'].iloc[0].to_dict() if (warm_df['model_key'] == 'popularity').any() else {}

    def lookup_pair(left, right, cohort='warm_full', sys_var='popularity_fallback'):
        sub = paired[
            (paired['phase'] == focus_phase) & (paired['left_model'] == left) & (paired['right_model'] == right)
            & (paired['cohort'] == cohort) & (paired['system_variant'] == sys_var)
        ]
        return sub.iloc[0].to_dict() if len(sub) else None

    findings = {
        'category': category,
        'focus_phase': focus_phase,
        'missing_models': list(missing_models),
        'rq1_best_warm_full': {k: best_warm.get(k) for k in ('model_key', 'ndcg@10', 'recall@10', 'queries')},
        'rq1_best_all_queries': {k: best_all.get(k) for k in ('model_key', 'ndcg@10', 'recall@10', 'queries')},
        'rq1_popularity_warm_full_ndcg10': pop_warm.get('ndcg@10'),
        'rq3_ablations_warm_full': {
            label: lookup_pair(l, r)
            for l, r, _, label in PAIRED_SPECS
            if _ in ('RQ3_deepfm_ablation', 'RQ3_two_tower_ablation', 'RQ3_cross_hybrid') and lookup_pair(l, r) is not None
        },
        'rq7_pareto_models': cost_df[(cost_df['phase'] == focus_phase) & (cost_df['is_pareto_score_time'])]['model_key'].tolist(),
    }

    lines = [
        f'# Benchmark Executive Summary — {category}',
        '',
        f'- **Protocol:** `{PROTOCOL}` | **Focus Phase:** `{focus_phase}`',
        f'- **Missing Models:** `{missing_models}`' if missing_models else '- **Completeness:** Đủ cả 9 mô hình + Popularity baseline.',
        '',
        '## RQ1 & RQ2 — Hiệu quả tổng thể & Kiến trúc ID',
    ]
    if best_warm:
        lines.append(
            f"- **Warm-full ({int(best_warm['queries']):,} queries):** Dẫn đầu là `{best_warm['model_key']}` "
            f"(`NDCG@10={best_warm['ndcg@10']:.6f}`, `Recall@10={best_warm['recall@10']:.6f}`), so với Popularity "
            f"(`NDCG@10={pop_warm.get('ndcg@10', float('nan')):.6f}`)."
        )
    if best_all:
        lines.append(
            f"- **All-queries ({int(best_all['queries']):,} queries):** Dẫn đầu là `{best_all['model_key']}` "
            f"(`NDCG@10={best_all['ndcg@10']:.6f}`, `Recall@10={best_all['recall@10']:.6f}`)."
        )
    lines.append('')
    lines.append('## RQ3 — Ablation Nội dung & Lịch sử (D0→D1→D2, TT0→TT1→TT2)')
    if findings['rq3_ablations_warm_full']:
        for label, item in findings['rq3_ablations_warm_full'].items():
            lines.append(
                f"- `{label}`: `delta_NDCG@10={item['delta_ndcg10']:+.6f}` "
                f"(95% CI `[{item['ndcg10_ci95_lo']:+.6f}, {item['ndcg10_ci95_hi']:+.6f}]`, `{item['verdict']}`)."
            )
    else:
        lines.append('- Chưa đủ cặp mô hình để kết luận ablation.')

    lines.append('')
    lines.append('## RQ4 & RQ5 — Sparsity, Novel/Repeat & Độ phủ')
    for cname in ('history_1', 'history_5_plus', 'target_novel', 'target_repeat'):
        csub = cohorts[(cohorts['phase'] == focus_phase) & (cohorts['cohort'] == cname) & (cohorts['system_variant'].isin(('baseline', 'popularity_fallback')))].sort_values('ndcg@10', ascending=False)
        if len(csub):
            top = csub.iloc[0]
            lines.append(f"- Nhóm `{cname}` ({int(top['queries']):,} queries): cao nhất là `{top['model_key']}` (`NDCG@10={top['ndcg@10']:.6f}`).")

    lines.append('')
    lines.append('## RQ6 & RQ7 — Hội tụ & Đường biên Chi phí – Chất lượng')
    if not loss_df.empty:
        stop_summary = loss_df[loss_df['fit_phase'] == 'validation'][['model_key', 'selected_epoch', 'stopped_epoch', 'stop_reason']].drop_duplicates()
        for r in stop_summary.itertuples(index=False):
            lines.append(f"- `{r.model_key}`: selected_epoch={r.selected_epoch}, stopped_epoch={r.stopped_epoch}, stop_reason=`{r.stop_reason}`.")
    cs = cost_df[cost_df['phase'] == focus_phase].sort_values('score_seconds')
    if len(cs):
        fastest = cs.iloc[0]
        lines.append(f"- Scoring nhanh nhất ở `{focus_phase}`: `{fastest['model_key']}` ({fastest['score_seconds']:.2f}s). Pareto frontier: `{findings['rq7_pareto_models']}`.")

    return findings, '\n'.join(lines) + '\n'


def run_category_benchmark(config):
    """Run complete benchmark verification, statistical aggregation, chart generation, and export."""
    validate_config(config)
    category = config['category']
    phases = config['phases']
    runs_info, missing = discover_and_verify_runs(config)

    out_dir = Path(config['output_root']).resolve() / category
    fig_dir = out_dir / 'figures'
    out_dir.mkdir(parents=True, exist_ok=True)
    rec.disk_guard(out_dir, reserve_gib=config['min_free_gib'])

    provenance_df = build_provenance_table(runs_info, config)
    master_df, cohort_df = build_master_and_cohort_tables(runs_info, phases)
    paired_df = build_paired_comparisons(runs_info, phases, samples=config['bootstrap_samples'], seed=config['seed'])
    fallback_df, feature_df = build_fallback_and_feature_diagnostics(runs_info, phases)
    jaccard_df, conc_df = build_topk_overlap_and_diversity(runs_info, phases, k=config['top_k_overlap'])
    als_trials_df, neural_loss_df, neural_val_df, generalization_df = build_training_dynamics(runs_info, master_df)
    cost_df = build_system_cost_table(runs_info, master_df, phases)

    tables = {
        'provenance_inventory': provenance_df,
        'master_metrics': master_df,
        'cohort_metrics': cohort_df,
        'paired_comparisons': paired_df,
        'fallback_diagnostics': fallback_df,
        'feature_coverage': feature_df,
        'top10_jaccard_overlap': jaccard_df,
        'recommendation_concentration': conc_df,
        'als_trials': als_trials_df,
        'neural_loss_curves': neural_loss_df,
        'neural_validation_curves': neural_val_df,
        'validation_vs_test_generalization': generalization_df,
        'system_cost_summary': cost_df,
    }

    figures = generate_charts(tables, fig_dir, category)
    findings, summary_md = build_executive_summary(category, tables, missing)

    for name, df in tables.items():
        df.to_csv(out_dir / f'{name}.csv', index=False)
    rec.save_json(out_dir / 'findings_summary.json', findings)
    (out_dir / 'EXECUTIVE_SUMMARY.md').write_text(summary_md, encoding='utf-8')

    ref_gold = runs_info[next(iter(runs_info))]['gold_signature']
    artifact_hashes = {
        p.relative_to(out_dir).as_posix(): rec.sha256(p)
        for p in sorted(out_dir.rglob('*'))
        if p.is_file() and p.name != 'benchmark_manifest.json'
    }
    manifest = {
        'status': 'complete' if not missing else 'partial',
        'format': 'gold_benchmark_summary_v1',
        'category': category,
        'protocol': PROTOCOL,
        'phases': phases,
        'gold_signature': ref_gold,
        'present_models': list(runs_info.keys()),
        'missing_models': missing,
        'bootstrap_samples': config['bootstrap_samples'],
        'seed': config['seed'],
        'top_k_overlap': config['top_k_overlap'],
        'figures': [p.relative_to(out_dir).as_posix() for p in figures],
        'artifacts': artifact_hashes,
    }
    rec.save_json(out_dir / 'benchmark_manifest.json', manifest)

    upload_receipt = None
    if config.get('publish_benchmark', False):
        import kagglehub
        rec.configure_kaggle_auth()
        handle = config['benchmark_dataset']
        rec.result_dataset_private(handle)
        kagglehub.dataset_upload(handle, str(out_dir), version_notes=f'Benchmark {category}; {len(runs_info)} models')
        upload_receipt = {'status': 'submitted_processing', 'handle': handle}
        rec.save_json(out_dir / 'upload_receipt.json', upload_receipt)

    return {
        'output_dir': out_dir,
        'manifest': manifest,
        'tables': tables,
        'figures': figures,
        'findings': findings,
        'summary_markdown': summary_md,
        'upload': upload_receipt,
    }


def compare_across_categories(summary_roots, output_root):
    """Synthesize exported category benchmark_results packages into Macro-Category tables & chart."""
    matplotlib.use('Agg')
    roots = list(summary_roots.values()) if isinstance(summary_roots, dict) else list(summary_roots)
    if not roots:
        raise ValueError('Provide at least one category benchmark output directory')

    master_parts = []
    paired_parts = []
    cost_parts = []
    categories_seen = []
    for raw in roots:
        root = Path(raw).resolve()
        manifest = rec.read_json(root / 'benchmark_manifest.json')
        if manifest.get('format') != 'gold_benchmark_summary_v1':
            raise ValueError(f'Invalid benchmark summary manifest: {root}')
        categories_seen.append(manifest['category'])
        master_parts.append(pd.read_csv(root / 'master_metrics.csv'))
        paired_parts.append(pd.read_csv(root / 'paired_comparisons.csv'))
        cost_parts.append(pd.read_csv(root / 'system_cost_summary.csv'))

    if len(set(categories_seen)) != len(categories_seen):
        raise ValueError('Duplicate category in cross-category synthesis: ' + str(categories_seen))

    out_dir = Path(output_root).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    cross_master = pd.concat(master_parts, ignore_index=True)
    cross_paired = pd.concat(paired_parts, ignore_index=True)
    cross_cost = pd.concat(cost_parts, ignore_index=True)

    macro = (
        cross_master.groupby(['phase', 'cohort', 'model_key', 'model_label', 'family', 'system_variant'], as_index=False)
        .agg(
            categories_count=('category', 'nunique'),
            macro_ndcg10=('ndcg@10', 'mean'),
            macro_recall10=('recall@10', 'mean'),
            macro_ndcg20=('ndcg@20', 'mean'),
            macro_recall20=('recall@20', 'mean'),
            macro_catalog_coverage_at10=('catalog_coverage_at10', 'mean'),
            macro_fallback_rate=('fallback_rate', 'mean'),
            total_queries=('queries', 'sum'),
        )
    )

    ablation_groups = ('RQ3_deepfm_ablation', 'RQ3_two_tower_ablation', 'RQ3_cross_hybrid')
    cross_ablation = cross_paired[cross_paired['question_group'].isin(ablation_groups)].copy()

    cross_master.to_csv(out_dir / 'cross_category_master.csv', index=False)
    macro.to_csv(out_dir / 'macro_category_summary.csv', index=False)
    cross_ablation.to_csv(out_dir / 'cross_category_ablation.csv', index=False)
    cross_cost.to_csv(out_dir / 'cross_category_cost.csv', index=False)

    focus_phase = 'test' if 'test' in cross_master['phase'].unique() else cross_master['phase'].iloc[0]
    sub = cross_master[(cross_master['phase'] == focus_phase) & (cross_master['cohort'] == 'warm_full') & (cross_master['system_variant'].isin(('baseline', 'popularity_fallback')))]
    chart_path = out_dir / 'cross_category_comparison.png'
    if not sub.empty:
        order = ['popularity'] + [m for m in MODELS if m in sub['model_key'].unique()]
        piv = sub.pivot(index='model_key', columns='category', values='ndcg@10').reindex(order)
        piv.index = [MODEL_LABELS[k] for k in piv.index]
        fig, ax = plt.subplots(figsize=(11, 5.5))
        piv.plot.bar(ax=ax, rot=25)
        ax.set_ylabel('Warm-full NDCG@10')
        ax.set_title(f'Cross-Category Warm-Full NDCG@10 ({focus_phase})')
        ax.grid(axis='y', linestyle='--', alpha=0.4)
        _save_fig(fig, chart_path)

    report_lines = [
        '# Cross-Category Benchmark Synthesis',
        '',
        f'- **Categories ({len(categories_seen)}):** {", ".join(categories_seen)}',
        f'- **Focus Phase:** `{focus_phase}`',
        '',
        '## Macro-Category Warm-Full Summary',
    ]
    m_warm = macro[(macro['phase'] == focus_phase) & (macro['cohort'] == 'warm_full') & (macro['system_variant'].isin(('baseline', 'popularity_fallback')))].sort_values('macro_ndcg10', ascending=False)
    for r in m_warm.itertuples(index=False):
        report_lines.append(f"- `{r.model_key}` ({int(r.categories_count)} cats): macro_NDCG@10=`{r.macro_ndcg10:.6f}`, macro_Recall@10=`{r.macro_recall10:.6f}`, macro_Coverage@10=`{r.macro_catalog_coverage_at10:.4f}`.")
    (out_dir / 'CROSS_CATEGORY_REPORT.md').write_text('\n'.join(report_lines) + '\n', encoding='utf-8')

    return {
        'output_dir': out_dir,
        'categories': categories_seen,
        'cross_master': cross_master,
        'macro_summary': macro,
        'cross_ablation': cross_ablation,
        'cross_cost': cross_cost,
        'chart_path': chart_path if chart_path.is_file() else None,
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    arguments = parser.parse_args()
    run_category_benchmark(rec.read_json(arguments.config))
