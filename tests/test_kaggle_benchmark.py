"""Offline unit tests for Kaggle benchmark aggregator, gates, metrics, charts, and notebooks."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'notebooks'))
import kaggle_benchmark as bm
import kaggle_recommendation as rec


def _write_top20(path, query_ids, matrix, fallback):
    schema = pa.schema([
        ('query_id', pa.string()),
        ('item_indices', pa.list_(pa.int32())),
        ('fallback', pa.bool_()),
    ])
    table = pa.Table.from_arrays([
        pa.array(query_ids),
        pa.array(matrix.tolist(), type=pa.list_(pa.int32())),
        pa.array(fallback.tolist(), type=pa.bool_()),
    ], schema=schema)
    pq.write_table(table, path)


def _create_model_bundle(bundle_root, category, model_key, gold_sig, queries, warm_mask,
                         pop_ndcg, native_ndcg, fb_ndcg, pop_top20, model_top20,
                         score_seconds=10.0, fit_seconds=5.0, param_count=1000):
    """Create a complete gold_recommendation_results_v1 bundle for one model."""
    is_als = model_key == 'als'
    is_content = model_key == 'content'
    algorithm = model_key if (is_als or is_content) else ('ncf' if model_key == 'ncf_id' else ('two_tower' if model_key.startswith('tt') else 'deepfm'))

    signature = {
        'gold': gold_sig,
        'algorithm': algorithm,
        'seed': 42,
        'policy': bm.PROTOCOL,
    }
    if not (is_als or is_content):
        signature['variant'] = model_key.upper()

    run_name = f'{model_key}_{category}_fixture'
    run_root = bundle_root / 'recommendation_results' / run_name
    run_root.mkdir(parents=True, exist_ok=True)

    config = {
        'category': category,
        'algorithm': algorithm,
        'train_device': 'cuda:0' if not (is_als or is_content) else None,
        'score_devices': ['cuda:0', 'cuda:1'],
        'als_backend': 'gpu' if is_als else None,
    }
    run_meta = {
        'status': 'complete',
        'phase': 'test',
        'signature': signature,
        'config': config,
        'hardware': {
            'als_fit_device': 'cuda:0' if is_als else None,
            'score_devices': ['cuda:0', 'cuda:1'],
        },
    }
    rec.save_json(run_root / 'run.json', run_meta)

    if is_als:
        best = {
            'trial': 'A1',
            'parameters': {'factors': 64, 'regularization': 0.1, 'confidence_alpha': 10, 'iterations': 20},
            'ndcg@10': float(np.mean(fb_ndcg[warm_mask])),
            'recall@10': float(np.mean(fb_ndcg[warm_mask])),
            'ndcg@20': float(np.mean(fb_ndcg[warm_mask])),
            'recall@20': float(np.mean(fb_ndcg[warm_mask])),
        }
        rec.save_json(run_root / 'best_config.json', {'status': 'locked', 'source': signature, 'best': best})
        pd.DataFrame([
            {'trial': 'A0', 'factors': 16, 'regularization': 0.1, 'confidence_alpha': 1, 'iterations': 5,
             'ndcg@10': 0.01, 'recall@10': 0.02, 'ndcg@20': 0.02, 'recall@20': 0.03},
            {'trial': 'A1', 'factors': 64, 'regularization': 0.1, 'confidence_alpha': 10, 'iterations': 20,
             'ndcg@10': best['ndcg@10'], 'recall@10': best['recall@10'], 'ndcg@20': best['ndcg@20'], 'recall@20': best['recall@20']},
        ]).to_csv(run_root / 'trials.csv', index=False)
        for tname in ('A0', 'A1'):
            tdir = run_root / 'trials' / tname
            tdir.mkdir(parents=True, exist_ok=True)
            rec.save_json(tdir / 'trial_result.json', {
                'status': 'complete',
                'trial': tname,
                'fit_resources': {'seconds': fit_seconds / 2, 'sampled_peak_rss_bytes': 100 * 1024**2, 'sampled_device_used_vram_bytes': {'cuda:0': 50 * 1024**2}},
                'ranking_resources': {'seconds': 1.0},
            })
        rec.save_json(run_root / 'trials/A1/fit_manifest.json', {
            'status': 'complete',
            'resources': {'seconds': fit_seconds, 'sampled_peak_rss_bytes': 200 * 1024**2, 'sampled_device_used_vram_bytes': {'cuda:0': 100 * 1024**2}},
        })
    elif not is_content:
        best = {
            'epoch': 6, 'selected_epoch': 6, 'stopped_epoch': 12, 'stop_reason': 'ranking_plateau',
            'trial': 'C8' if not model_key.startswith('tt') else 'T8',
            'parameter_count': param_count,
            'ndcg_at10': float(np.mean(fb_ndcg[warm_mask])),
            'recall_at10': float(np.mean(fb_ndcg[warm_mask])),
            'checkpoint': 'trials/' + ('T8' if model_key.startswith('tt') else 'C8') + '/best.pt',
        }
        rec.save_json(run_root / 'best_config.json', {'status': 'locked', 'source': signature, 'best': best})
        tdir = run_root / 'trials' / best['trial']
        tdir.mkdir(parents=True, exist_ok=True)
        (tdir / 'best.pt').write_bytes(b'weights')
        rec.save_json(tdir / 'fit_budget.json', {'parameters': param_count})
        rec.save_json(tdir / 'trial.json', {
            'status': 'complete',
            'selected_epoch': 6,
            'stopped_epoch': 12,
            'stop_reason': 'ranking_plateau',
            'epochs': [{'epoch': ep, 'seconds': fit_seconds / 2, 'resources': {'seconds': fit_seconds / 2, 'sampled_peak_rss_bytes': 300 * 1024**2, 'sampled_device_used_vram_bytes': {'cuda:0': 200 * 1024**2}}} for ep in (1, 2)],
            'evaluations': [{'epoch': 1, 'scoring_resources': {'seconds': 0.5, 'sampled_peak_rss_bytes': 300 * 1024**2, 'sampled_device_used_vram_bytes': {'cuda:0': 150 * 1024**2}}}],
        })
        pd.DataFrame({'epoch': [1, 2], 'loss': [0.65, 0.45]}).to_csv(tdir / 'loss.csv', index=False)
        pd.DataFrame({'epoch': [1, 6], 'trial': [best['trial'], best['trial']], 'ndcg_at10': [0.02, best['ndcg_at10']], 'recall_at10': [0.04, 0.08]}).to_csv(tdir / 'validation.csv', index=False)
        pd.DataFrame([best]).to_csv(run_root / 'trials.csv', index=False)

    n_items = 20
    items_df = pd.DataFrame({'parent_asin': [f'item_{i}' for i in range(n_items)], 'item_idx': np.arange(n_items, dtype=np.int32)})

    for phase in bm.PHASES:
        phase_root = run_root / phase
        (phase_root / 'mappings/items').mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pandas(items_df, preserve_index=False), phase_root / 'mappings/items/part.parquet')

        rec.save_json(phase_root / 'load_resources.json', {'seconds': 0.5, 'sampled_peak_rss_bytes': 150 * 1024**2, 'sampled_device_used_vram_bytes': {}})
        rec.save_json(phase_root / 'score_resources.json', {'seconds': score_seconds, 'sampled_peak_rss_bytes': 400 * 1024**2, 'sampled_device_used_vram_bytes': {'cuda:0': 250 * 1024**2}})
        rec.save_json(phase_root / 'metric_resources.json', {'seconds': 0.2, 'sampled_peak_rss_bytes': 180 * 1024**2, 'sampled_device_used_vram_bytes': {}})
        if not (is_als or is_content):
            rec.save_json(phase_root / 'feature_resources.json', {'seconds': 0.4, 'sampled_peak_rss_bytes': 220 * 1024**2, 'sampled_device_used_vram_bytes': {}})
        if model_key.startswith('tt'):
            rec.save_json(phase_root / 'tower_export_resources.json', {'seconds': 0.1, 'sampled_peak_rss_bytes': 200 * 1024**2, 'sampled_device_used_vram_bytes': {}})

        if is_content:
            rec.save_json(phase_root / 'content_profiles.json', {
                'embedding': {'candidate_items': n_items, 'items_with_vectors': 15, 'distinct_item_texts': 15},
                'profiles': {'known_queries': 3, 'usable_profile_queries': 3, 'queries_with_no_usable_history': 0},
                'resources': {'seconds': 0.8, 'sampled_peak_rss_bytes': 210 * 1024**2, 'sampled_device_used_vram_bytes': {}},
            })
        elif model_key in ('d1', 'd2', 'tt1', 'tt2'):
            rec.save_json(phase_root / 'item_features.json', {'candidate_items': n_items, 'items_with_vectors': 15, 'distinct_item_texts': 15})
        if model_key in ('d2', 'tt2'):
            (phase_root / 'features').mkdir(parents=True, exist_ok=True)
            rec.save_json(phase_root / 'features/features.json', {
                'status': 'complete', 'anchors': 10, 'empty_rating_anchors': 2, 'empty_review_anchors': 3,
            })

        if phase == 'test':
            (phase_root / 'model').mkdir(parents=True, exist_ok=True)
            if is_als:
                rec.save_json(phase_root / 'model/fit_manifest.json', {
                    'status': 'complete',
                    'resources': {'seconds': fit_seconds, 'sampled_peak_rss_bytes': 250 * 1024**2, 'sampled_device_used_vram_bytes': {'cuda:0': 120 * 1024**2}},
                })
            elif not is_content:
                rec.save_json(phase_root / 'model/trial.json', {
                    'status': 'complete',
                    'epochs': [{'epoch': 1, 'seconds': fit_seconds, 'resources': {'seconds': fit_seconds, 'sampled_peak_rss_bytes': 320 * 1024**2, 'sampled_device_used_vram_bytes': {'cuda:0': 210 * 1024**2}}}],
                })
                pd.DataFrame({'epoch': [1], 'loss': [0.5]}).to_csv(phase_root / 'model/loss.csv', index=False)

        eval_dir = phase_root / 'evaluation'
        eval_dir.mkdir(parents=True, exist_ok=True)
        n = len(queries)
        native_avail = np.array([True, True, True, False])
        fb_used = np.array([False, False, False, True])
        reasons = np.array(['none', 'none', 'none', 'cold_user'], dtype=object)

        for name, vals, nav, fbu, rs in (
            ('popularity', pop_ndcg, np.zeros(n, bool), np.zeros(n, bool), np.full(n, 'none', dtype=object)),
            (f'{model_key}_native', native_ndcg, native_avail, np.zeros(n, bool), np.full(n, 'none', dtype=object)),
            (f'{model_key}_popularity', fb_ndcg, native_avail, fb_used, reasons),
        ):
            pd.DataFrame({
                'query_id': queries,
                'warm_full': warm_mask,
                'native_available': nav,
                'fallback_used': fbu,
                'fallback_reason': rs,
                'recall@10': vals * 1.5,
                'ndcg@10': vals,
                'recall@20': vals * 1.8,
                'ndcg@20': vals * 1.1,
                'hit@10': (vals > 0).astype(float),
            }).to_parquet(eval_dir / f'{name}_per_query.parquet', index=False)

        _write_top20(eval_dir / 'popularity_top20.parquet', queries, pop_top20, np.zeros(n, bool))
        _write_top20(eval_dir / f'{model_key}_native_top20.parquet', queries, model_top20, np.zeros(n, bool))
        fb_top = model_top20.copy()
        fb_top[3] = pop_top20[3]
        _write_top20(eval_dir / f'{model_key}_popularity_top20.parquet', queries, fb_top, fb_used)

        cohorts = {
            'all_queries': np.ones(n, bool),
            'warm_full': warm_mask,
            'history_0': np.array([False, False, False, True]),
            'history_1': np.array([True, False, False, False]),
            'history_2': np.array([False, True, False, False]),
            'history_3_4': np.array([False, False, True, False]),
            'history_5_plus': np.array([False, False, False, False]),
            'target_novel': np.array([True, False, True, True]),
            'target_repeat': np.array([False, True, False, False]),
            'target_mixed': np.array([False, False, False, False]),
        }
        mrows = []
        for name, vals, top_mat, fb_arr in (
            ('popularity', pop_ndcg, pop_top20, np.zeros(n, bool)),
            (f'{model_key}_native', native_ndcg, model_top20, np.zeros(n, bool)),
            (f'{model_key}_popularity', fb_ndcg, fb_top, fb_used),
        ):
            for cname, mask in cohorts.items():
                cnt = int(mask.sum())
                sel = top_mat[mask, :10]
                distinct = np.unique(sel[sel >= 0])
                mrows.append({
                    'model': name,
                    'cohort': cname,
                    'queries': cnt,
                    'catalog_coverage_at10': len(distinct) / n_items if cnt else None,
                    'prediction_coverage': float((top_mat[mask] >= 0).any(axis=1).mean()) if cnt else None,
                    'native_coverage': float(native_avail[mask].mean()) if cnt and name != 'popularity' else None,
                    'fallback_rate': float(fb_arr[mask].mean()) if cnt else None,
                    'candidate_target_coverage': 1.0 if cnt else None,
                    'recall@10': float((vals * 1.5)[mask].mean()) if cnt else None,
                    'ndcg@10': float(vals[mask].mean()) if cnt else None,
                    'recall@20': float((vals * 1.8)[mask].mean()) if cnt else None,
                    'ndcg@20': float((vals * 1.1)[mask].mean()) if cnt else None,
                    'hit@10': float((vals > 0)[mask].mean()) if cnt else None,
                })
        pd.DataFrame(mrows).to_csv(eval_dir / 'metrics.csv', index=False)

        ci_dict = {}
        for name, vals in ((f'{model_key}_native', native_ndcg), (f'{model_key}_popularity', fb_ndcg)):
            for cname in ('all_queries', 'warm_full'):
                mask = cohorts[cname]
                ci_dict[f'{name}/{cname}'] = rec.paired_ci(vals[mask] - pop_ndcg[mask], samples=20, seed=42)
        rec.save_json(eval_dir / 'confidence_vs_popularity.json', ci_dict)

        rec.save_json(eval_dir / 'evaluation_manifest.json', {
            'status': 'complete', 'source': gold_sig, 'fold': phase,
            'queries': n, 'warm_full': int(warm_mask.sum()), 'model': model_key,
            'metrics': mrows,
        })

        phase_artifacts = {
            p.relative_to(run_root).as_posix(): rec.sha256(p)
            for p in sorted(phase_root.rglob('*'))
            if p.is_file() and p.name != 'phase_complete.json'
        }
        if phase == 'validation':
            rec.save_json(run_root / 'validation_complete.json', {'status': 'complete', 'source': signature})
            phase_artifacts['validation_complete.json'] = rec.sha256(run_root / 'validation_complete.json')
            if (run_root / 'best_config.json').exists():
                phase_artifacts['best_config.json'] = rec.sha256(run_root / 'best_config.json')
        rec.save_json(phase_root / 'phase_complete.json', {
            'status': 'complete', 'source': signature, 'fold': phase, 'seconds': 1.0, 'artifacts': phase_artifacts,
        })

    all_files = [p for p in sorted(run_root.rglob('*')) if p.is_file()]
    inventory = {p.relative_to(run_root).as_posix(): {'bytes': p.stat().st_size, 'sha256': rec.sha256(p)} for p in all_files}
    bundle = {
        'format': 'gold_recommendation_results_v1',
        'handle': f'thoandanh/gold-{model_key}-results-fixture',
        'run': run_name,
        'source': signature,
        'phases': list(bm.PHASES),
        'files': inventory,
    }
    bundle['bundle_sha256'] = rec.fingerprint({k: v for k, v in bundle.items() if k != 'bundle_sha256'})
    rec.save_json(bundle_root / 'result_bundle.json', bundle)
    return run_root


class BenchmarkChecks(unittest.TestCase):
    def workspace(self):
        work = ROOT / 'outputs/validation/benchmark-fixtures'
        work.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=work, prefix='case-')
        self.addCleanup(temporary.cleanup)
        return Path(temporary.name).resolve()

    def _build_all_models(self, root, category='All_Beauty', scale=1.0):
        gold_sig = {
            'dataset_manifest': f'dm_{category}',
            'category_manifest': f'cm_{category}',
            'category': category,
        }
        queries = ['q0', 'q1', 'q2', 'q3']
        warm_mask = np.array([True, True, True, False])
        pop_ndcg = np.array([0.05, 0.05, 0.05, 0.05]) * scale
        pop_top = np.tile(np.arange(20, dtype=np.int32), (4, 1))

        # Different score profiles & Top-20 matrices so Jaccard, Pareto, and CIs are non-trivial.
        model_specs = {
            'als': (np.array([0.10, 0.12, 0.08, 0.00]) * scale, np.arange(20), 2.0, 4.0, None),
            'content': (np.array([0.11, 0.14, 0.09, 0.00]) * scale, np.roll(np.arange(20), 2), 1.5, 0.5, None),
            'ncf_id': (np.array([0.13, 0.15, 0.11, 0.00]) * scale, np.roll(np.arange(20), 3), 25.0, 8.0, 5000),
            'd0': (np.array([0.14, 0.16, 0.12, 0.00]) * scale, np.roll(np.arange(20), 4), 22.0, 7.0, 4200),
            'd1': (np.array([0.18, 0.20, 0.16, 0.00]) * scale, np.roll(np.arange(20), 5), 24.0, 7.5, 4800),
            'd2': (np.array([0.22, 0.24, 0.20, 0.00]) * scale, np.roll(np.arange(20), 6), 28.0, 9.0, 5400),
            'tt0': (np.array([0.15, 0.17, 0.13, 0.00]) * scale, np.roll(np.arange(20), 7), 1.2, 6.0, 3800),
            'tt1': (np.array([0.20, 0.22, 0.18, 0.00]) * scale, np.roll(np.arange(20), 8), 1.3, 6.5, 4100),
            'tt2': (np.array([0.26, 0.28, 0.24, 0.00]) * scale, np.roll(np.arange(20), 9), 1.4, 7.5, 4500),
        }

        inputs_dir = root / f'inputs_{category}'
        for mkey, (native, row_perm, sc_sec, fit_sec, pcount) in model_specs.items():
            fb = native.copy()
            fb[3] = pop_ndcg[3]
            mtop = np.tile(row_perm.astype(np.int32), (4, 1))
            mtop[3] = -1
            _create_model_bundle(
                inputs_dir / mkey, category, mkey, gold_sig, queries, warm_mask,
                pop_ndcg, native, fb, pop_top, mtop,
                score_seconds=sc_sec, fit_seconds=fit_sec, param_count=pcount,
            )
        return inputs_dir

    def test_full_nine_model_benchmark_artifacts_jaccard_pareto_and_charts(self):
        root = self.workspace()
        inputs_dir = self._build_all_models(root, 'All_Beauty')
        config = bm.default_config('All_Beauty')
        config.update(
            search_roots=[str(inputs_dir)],
            output_root=str(root / 'bench_out'),
            bootstrap_samples=30,
            min_free_gib=0,
        )
        result = bm.run_category_benchmark(config)
        tables = result['tables']
        manifest = result['manifest']

        self.assertEqual(manifest['status'], 'complete')
        self.assertEqual(manifest['present_models'], list(bm.MODELS))
        self.assertEqual(manifest['missing_models'], [])

        # Master table: 19 systems (1 popularity + 9 native + 9 fallback) * 2 phases * 2 cohorts = 76
        master = tables['master_metrics']
        self.assertEqual(len(master), 76)

        # Paired comparisons: tt2 beats tt1 strictly on all 3 warm queries (+0.06)
        paired = tables['paired_comparisons']
        tt2_vs_tt1 = paired[
            (paired['phase'] == 'test') & (paired['left_model'] == 'tt1') & (paired['right_model'] == 'tt2')
            & (paired['cohort'] == 'warm_full') & (paired['system_variant'] == 'popularity_fallback')
        ].iloc[0]
        self.assertAlmostEqual(tt2_vs_tt1['delta_ndcg10'], 0.06, places=6)
        self.assertTrue(tt2_vs_tt1['significant'])
        self.assertEqual(tt2_vs_tt1['verdict'], 'right_wins')

        # Hand-verify Jaccard@10: als top-10 is [0..9], tt2 top-10 is np.roll(0..19, 9)[:10] = [11..19, 0] -> intersection {0} size 1, union 19
        jac = tables['top10_jaccard_overlap']
        als_tt2 = jac[
            (jac['phase'] == 'test') & (jac['cohort'] == 'warm_full') & (jac['system_variant'] == 'popularity_fallback')
            & (jac['model_a'] == 'als') & (jac['model_b'] == 'tt2')
        ].iloc[0]['mean_jaccard']
        self.assertAlmostEqual(als_tt2, 1.0 / 19.0, places=6)
        diag = jac[
            (jac['phase'] == 'test') & (jac['cohort'] == 'warm_full') & (jac['system_variant'] == 'popularity_fallback')
            & (jac['model_a'] == 'd1') & (jac['model_b'] == 'd1')
        ].iloc[0]['mean_jaccard']
        self.assertAlmostEqual(diag, 1.0, places=6)

        # Cost Pareto frontier on test: tt0 (1.2s, 0.15), tt1 (1.3s, 0.20), tt2 (1.4s, 0.26) dominate slower/lower models
        cost = tables['system_cost_summary']
        test_pareto = set(cost[(cost['phase'] == 'test') & (cost['is_pareto_score_time'])]['model_key'])
        self.assertEqual(test_pareto, {'tt0', 'tt1', 'tt2'})

        # Verify 7 PNG charts, summary markdown, and manifest artifact hashes
        self.assertEqual(len(result['figures']), 7)
        for fig in result['figures']:
            self.assertTrue(fig.is_file() and fig.stat().st_size > 1000)
        self.assertIn('RQ1 & RQ2', result['summary_markdown'])
        out_dir = result['output_dir']
        for rel, digest in manifest['artifacts'].items():
            self.assertEqual(rec.sha256(out_dir / rel), digest)

    def test_partial_models_gate_and_allow_partial(self):
        root = self.workspace()
        inputs_dir = self._build_all_models(root, 'All_Beauty')
        # Remove tt1 and tt2
        for gone in ('tt1', 'tt2'):
            import shutil
            shutil.rmtree(inputs_dir / gone)

        config = bm.default_config('All_Beauty')
        config.update(search_roots=[str(inputs_dir)], output_root=str(root / 'bench_partial'), bootstrap_samples=20, min_free_gib=0)

        with self.assertRaisesRegex(ValueError, "Missing completed runs.*tt1.*tt2"):
            bm.run_category_benchmark(config)

        config['allow_partial_models'] = True
        res = bm.run_category_benchmark(config)
        self.assertEqual(res['manifest']['status'], 'partial')
        self.assertEqual(res['manifest']['missing_models'], ['tt1', 'tt2'])
        prov = res['tables']['provenance_inventory'].set_index('model_key')
        self.assertEqual(prov.loc['tt1', 'status'], 'missing')
        self.assertEqual(prov.loc['als', 'status'], 'present')

    def test_integrity_gates_reject_corrupt_checksum_gold_mismatch_and_pop_mismatch(self):
        root = self.workspace()
        inputs_dir = self._build_all_models(root, 'All_Beauty')
        config = bm.default_config('All_Beauty')
        config.update(search_roots=[str(inputs_dir)], output_root=str(root / 'bench_gate'), bootstrap_samples=20, min_free_gib=0)

        # 1. Corrupt metrics.csv
        metrics_file = next((inputs_dir / 'als').rglob('test/evaluation/metrics.csv'))
        orig_bytes = metrics_file.read_bytes()
        metrics_file.write_bytes(orig_bytes + b'\n')
        with self.assertRaisesRegex(ValueError, 'checksum/size mismatch'):
            bm.run_category_benchmark(config)
        metrics_file.write_bytes(orig_bytes)

        # 2. Gold signature mismatch in one model (validly re-signed bundle)
        content_bundle = inputs_dir / 'content/result_bundle.json'
        content_run = next((inputs_dir / 'content').rglob('run.json'))
        c_run_root = content_run.parent
        bad_sig = {'dataset_manifest': 'dm_other', 'category_manifest': 'cm_other', 'category': 'All_Beauty'}
        r_data = rec.read_json(content_run)
        r_data['signature']['gold'] = bad_sig
        rec.save_json(content_run, r_data)
        for ph in bm.PHASES:
            pc_path = c_run_root / ph / 'phase_complete.json'
            pc = rec.read_json(pc_path)
            pc['source']['gold'] = bad_sig
            for k in list(pc['artifacts'].keys()):
                pc['artifacts'][k] = rec.sha256(c_run_root / k)
            rec.save_json(pc_path, pc)
        b_data = rec.read_json(content_bundle)
        b_data['source']['gold'] = bad_sig
        for rel in list(b_data['files'].keys()):
            fpath = c_run_root / rel
            b_data['files'][rel] = {'bytes': fpath.stat().st_size, 'sha256': rec.sha256(fpath)}
        b_data['bundle_sha256'] = rec.fingerprint({k: v for k, v in b_data.items() if k != 'bundle_sha256'})
        rec.save_json(content_bundle, b_data)
        with self.assertRaisesRegex(ValueError, 'source mismatch|Gold signature mismatch|Evaluation manifest mismatch'):
            bm.run_category_benchmark(config)

        # 3. Population / Popularity mismatch across models (validly re-signed bundle)
        inputs2 = self._build_all_models(root / 'pop_case', 'All_Beauty')
        pop_pq = next((inputs2 / 'd0').rglob('test/evaluation/popularity_per_query.parquet'))
        df = pd.read_parquet(pop_pq)
        df.loc[0, 'ndcg@10'] = 0.99
        df.to_parquet(pop_pq, index=False)
        d0_run = next((inputs2 / 'd0').rglob('run.json')).parent
        for ph in bm.PHASES:
            pc_path = d0_run / ph / 'phase_complete.json'
            pc_data = rec.read_json(pc_path)
            for k in list(pc_data['artifacts'].keys()):
                pc_data['artifacts'][k] = rec.sha256(d0_run / k)
            rec.save_json(pc_path, pc_data)
        bpath = inputs2 / 'd0/result_bundle.json'
        bdata = rec.read_json(bpath)
        for rel in list(bdata['files'].keys()):
            fpath = d0_run / rel
            bdata['files'][rel] = {'bytes': fpath.stat().st_size, 'sha256': rec.sha256(fpath)}
        bdata['bundle_sha256'] = rec.fingerprint({k: v for k, v in bdata.items() if k != 'bundle_sha256'})
        rec.save_json(bpath, bdata)

        cfg2 = bm.default_config('All_Beauty')
        cfg2.update(search_roots=[str(inputs2)], output_root=str(root / 'bench_pop'), bootstrap_samples=20, min_free_gib=0)
        with self.assertRaisesRegex(ValueError, 'Popularity baseline differs'):
            bm.run_category_benchmark(cfg2)

    def test_cross_category_synthesis_macro_average(self):
        root = self.workspace()
        summary_dirs = {}
        for cat, scale in (('All_Beauty', 1.0), ('Video_Games', 2.0), ('Industrial_and_Scientific', 3.0)):
            inputs_dir = self._build_all_models(root, cat, scale=scale)
            cfg = bm.default_config(cat)
            cfg.update(search_roots=[str(inputs_dir)], output_root=str(root / 'per_cat'), bootstrap_samples=20, min_free_gib=0)
            summary_dirs[cat] = bm.run_category_benchmark(cfg)['output_dir']

        cross = bm.compare_across_categories(summary_dirs, root / 'cross_out')
        macro = cross['macro_summary']
        tt2_macro = macro[
            (macro['phase'] == 'test') & (macro['cohort'] == 'warm_full')
            & (macro['model_key'] == 'tt2') & (macro['system_variant'] == 'popularity_fallback')
        ].iloc[0]
        # Warm mean for scale=1 is (0.26+0.28+0.24)/3 = 0.26; across scales 1,2,3 mean is 0.26 * 2 = 0.52
        self.assertEqual(int(tt2_macro['categories_count']), 3)
        self.assertAlmostEqual(tt2_macro['macro_ndcg10'], 0.52, places=6)
        self.assertTrue((root / 'cross_out/cross_category_comparison.png').is_file())
        self.assertTrue((root / 'cross_out/CROSS_CATEGORY_REPORT.md').is_file())

    def test_benchmark_notebooks_sync_syntax_and_empty_outputs(self):
        specs = [
            ('All_Beauty', '12_kaggle_benchmark_all_beauty.ipynb'),
            ('Video_Games', '13_kaggle_benchmark_video_games.ipynb'),
            ('Industrial_and_Scientific', '14_kaggle_benchmark_industrial.ipynb'),
        ]
        rec_src = (ROOT / 'notebooks/kaggle_recommendation.py').read_text(encoding='utf-8')
        bm_src = (ROOT / 'notebooks/kaggle_benchmark.py').read_text(encoding='utf-8')
        for category, fname in specs:
            path = ROOT / 'notebooks' / fname
            self.assertTrue(path.is_file(), f'Missing notebook {fname}')
            nb = json.loads(path.read_text(encoding='utf-8'))
            code_cells = [c for c in nb['cells'] if c['cell_type'] == 'code']
            sources = [''.join(c['source']) for c in code_cells]
            self.assertIn('%%writefile /kaggle/working/gold_recommendation.py\n' + rec_src, sources)
            self.assertIn('%%writefile /kaggle/working/gold_benchmark.py\n' + bm_src, sources)
            for src in sources:
                if not src.startswith('%%'):
                    compile(src, str(path), 'exec')
            ns = {'Path': Path}
            exec(next(s for s in sources if 'CATEGORY =' in s), ns)
            self.assertEqual(ns['CONFIG']['category'], category)
            self.assertFalse(ns['CONFIG']['allow_partial_models'])
            self.assertTrue(all(c['execution_count'] is None and c['outputs'] == [] for c in code_cells))

    def test_verify_downloaded_category_and_corrupt_artifact_detection(self):
        import importlib.util

        pull_path = ROOT / 'tools/gold/Pull-KaggleBenchmark.py'
        spec = importlib.util.spec_from_file_location('pull_kaggle_benchmark', pull_path)
        pull_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(pull_mod)

        root = self.workspace()
        inputs_dir = self._build_all_models(root, 'All_Beauty')
        config = bm.default_config('All_Beauty')
        config.update(
            search_roots=[str(inputs_dir)],
            output_root=str(root / 'bench_out'),
            bootstrap_samples=20,
            min_free_gib=0,
        )
        out_dir = bm.run_category_benchmark(config)['output_dir']

        verified = pull_mod.verify_downloaded_category(out_dir, 'All_Beauty')
        self.assertEqual(verified['status'], 'complete')
        self.assertEqual(verified['category'], 'All_Beauty')

        with self.assertRaisesRegex(ValueError, 'Category mismatch'):
            pull_mod.verify_downloaded_category(out_dir, 'Video_Games')

        master_csv = out_dir / 'master_metrics.csv'
        master_csv.write_bytes(master_csv.read_bytes() + b' ')
        with self.assertRaisesRegex(ValueError, 'Artifact SHA256 mismatch'):
            pull_mod.verify_downloaded_category(out_dir, 'All_Beauty')



if __name__ == '__main__':
    unittest.main()
