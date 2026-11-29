"""Pull benchmark notebooks, session logs, and versioned outputs from Kaggle API and run cross-category synthesis."""
import argparse
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for import_dir in (ROOT, ROOT / 'notebooks'):
    if str(import_dir) not in sys.path:
        sys.path.insert(0, str(import_dir))

from processing.gold_kaggle import configure_auth  # noqa: E402
import kaggle_recommendation as rec  # noqa: E402
import kaggle_benchmark as bm  # noqa: E402

DEFAULT_KERNELS = {
    'All_Beauty': {
        'owner': 'thoandanh',
        'slug': 'all-beauty-benchmark',
        'version': 1,
        'notebook_name': '12_kaggle_benchmark_all_beauty.ipynb',
    },
    'Video_Games': {
        'owner': 'thoandanh',
        'slug': 'video-games-benchmark',
        'version': 2,
        'notebook_name': '13_kaggle_benchmark_video_games.ipynb',
    },
    'Industrial_and_Scientific': {
        'owner': 'thoandanh',
        'slug': 'benchmark-industry',
        'version': 1,
        'notebook_name': '14_kaggle_benchmark_industrial.ipynb',
    },
}


def verify_downloaded_category(category_dir, expected_category):
    """Verify benchmark_manifest.json metadata and SHA256 checksums for every listed artifact."""
    category_dir = Path(category_dir).resolve()
    manifest_path = category_dir / 'benchmark_manifest.json'
    if not manifest_path.is_file():
        raise FileNotFoundError(f'Missing benchmark_manifest.json in {category_dir}')
    manifest = rec.read_json(manifest_path)
    if manifest.get('format') != 'gold_benchmark_summary_v1':
        raise ValueError(f'Unexpected benchmark manifest format in {category_dir}: {manifest.get("format")}')
    if manifest.get('category') != expected_category:
        raise ValueError(
            f'Category mismatch in {category_dir}: {manifest.get("category")} != {expected_category}'
        )
    if manifest.get('protocol') != bm.PROTOCOL:
        raise ValueError(f'Protocol mismatch in {category_dir}: {manifest.get("protocol")} != {bm.PROTOCOL}')
    artifacts = manifest.get('artifacts', {})
    if not artifacts:
        raise ValueError(f'Empty artifact inventory in {manifest_path}')
    for rel_path, expected_sha in artifacts.items():
        target = rec.child(category_dir, rel_path)
        if not target.is_file():
            raise ValueError(f'Missing benchmark artifact {rel_path} under {category_dir}')
        actual_sha = rec.sha256(target)
        if actual_sha != expected_sha:
            raise ValueError(
                f'Artifact SHA256 mismatch for {rel_path} under {category_dir}: {actual_sha} != {expected_sha}'
            )
    return manifest


def _format_session_log_text(raw_log):
    """Format Kaggle JSON stream session log into human-readable lines."""
    if not raw_log:
        return ''
    try:
        entries = json.loads(raw_log)
    except json.JSONDecodeError:
        return str(raw_log)
    if not isinstance(entries, list):
        return str(raw_log)
    lines = []
    for entry in entries:
        if not isinstance(entry, dict):
            lines.append(str(entry))
            continue
        stream = entry.get('stream_name', 'log')
        ts = entry.get('time', '')
        data = entry.get('data', '')
        text = data if str(data).endswith('\n') else f'{data}\n'
        lines.append(f'[{stream} {ts}] {text}')
    return ''.join(lines)


def pull_kernel_notebook_and_logs(api_client, owner, slug, expected_version, nb_dest_dir, notebook_filename):
    """Pull kernel notebook (.ipynb), metadata, and session log via kagglesdk."""
    from kagglesdk.kernels.types.kernels_api_service import (
        ApiGetKernelRequest,
        ApiListKernelSessionOutputRequest,
    )

    nb_dest_dir = Path(nb_dest_dir).resolve()
    nb_dest_dir.mkdir(parents=True, exist_ok=True)

    # kagglesdk requests must be instantiated empty and populated via attribute assignment;
    # GetKernel also returns HTTP 404 when version_label is populated on this endpoint.
    req = ApiGetKernelRequest()
    req.user_name = owner
    req.kernel_slug = slug
    resp = api_client.kernels.kernels_api_client.get_kernel(req)

    blob_source = resp.blob.source if resp.blob else None
    if not blob_source:
        raise ValueError(f'Empty notebook source returned for {owner}/{slug}')
    nb_path = nb_dest_dir / notebook_filename
    nb_path.write_text(blob_source, encoding='utf-8')

    meta = resp.metadata
    current_version = getattr(meta, 'current_version_number', None)
    metadata_payload = {
        'ref': getattr(meta, 'ref', f'{owner}/{slug}'),
        'title': getattr(meta, 'title', None),
        'current_version_number': current_version,
        'expected_version': expected_version,
        'version_matched': current_version == expected_version,
        'last_run_time': str(getattr(meta, 'last_run_time', None)),
        'is_private': getattr(meta, 'is_private', None),
        'dataset_data_sources': list(getattr(meta, 'dataset_data_sources', None) or []),
        'kernel_data_sources': list(getattr(meta, 'kernel_data_sources', None) or []),
        'notebook_file': notebook_filename,
        'notebook_sha256': rec.sha256(nb_path),
    }

    out_req = ApiListKernelSessionOutputRequest()
    out_req.user_name = owner
    out_req.kernel_slug = slug
    out_resp = api_client.kernels.kernels_api_client.list_kernel_session_output(out_req)

    raw_log = getattr(out_resp, 'log', None) or ''
    session_log_json_path = nb_dest_dir / 'session_log.json'
    session_log_json_path.write_text(raw_log, encoding='utf-8')

    session_log_txt_path = nb_dest_dir / 'session.log'
    session_log_txt_path.write_text(_format_session_log_text(raw_log), encoding='utf-8')

    metadata_payload['output_files'] = [
        {'file_name': getattr(f, 'file_name', None)}
        for f in (getattr(out_resp, 'files', None) or [])
    ]
    metadata_payload['session_log_bytes'] = session_log_txt_path.stat().st_size
    rec.save_json(nb_dest_dir / 'kernel_metadata.json', metadata_payload)
    return metadata_payload


def _locate_category_result_dir(raw_dir, category):
    """Locate benchmark_results/<Category> (or matching benchmark_manifest.json) inside downloaded output."""
    raw_dir = Path(raw_dir).resolve()
    direct = raw_dir / 'benchmark_results' / category
    if (direct / 'benchmark_manifest.json').is_file():
        return direct
    for mpath in sorted(raw_dir.rglob('benchmark_manifest.json')):
        data = rec.read_json(mpath)
        if data.get('format') == 'gold_benchmark_summary_v1' and data.get('category') == category:
            return mpath.parent
    raise FileNotFoundError(f'Could not locate benchmark_manifest.json for {category} under {raw_dir}')


def pull_kernel_output_files(
    owner,
    slug,
    version,
    raw_dir,
    category_dest_dir,
    category,
    nb_dest_dir=None,
    force_download=False,
):
    """Download versioned kernel output via kagglehub, copy clean category results, and verify SHA256."""
    import kagglehub

    raw_dir = Path(raw_dir).resolve()
    raw_dir.mkdir(parents=True, exist_ok=True)
    handle = f'{owner}/{slug}/versions/{int(version)}'
    downloaded_path = Path(
        kagglehub.notebook_output_download(
            handle,
            force_download=force_download,
            output_dir=str(raw_dir),
        )
    ).resolve()

    src_category_dir = _locate_category_result_dir(downloaded_path, category)
    category_dest_dir = Path(category_dest_dir).resolve()
    if category_dest_dir.exists():
        shutil.rmtree(category_dest_dir)
    shutil.copytree(src_category_dir, category_dest_dir)

    if nb_dest_dir is not None:
        nb_dest_dir = Path(nb_dest_dir).resolve()
        nb_dest_dir.mkdir(parents=True, exist_ok=True)
        for cfg_path in sorted(downloaded_path.glob('benchmark_config_*.json')):
            shutil.copyfile(cfg_path, nb_dest_dir / cfg_path.name)

    manifest = verify_downloaded_category(category_dest_dir, category)
    return manifest


def pull_all_benchmarks(output_root, force_download=False, kernels=None):
    """Pull notebooks, logs, and versioned outputs for all benchmark categories and synthesize cross-category."""
    from kagglehub.clients import build_kaggle_client

    kernels = kernels or DEFAULT_KERNELS
    output_root = Path(output_root).resolve()
    output_root.mkdir(parents=True, exist_ok=True)

    auth_mode = configure_auth()
    notebooks_root = output_root / 'notebooks'
    raw_outputs_root = output_root / 'raw_outputs'
    categories_root = output_root / 'categories'
    cross_root = output_root / 'cross_category'

    category_dirs = {}
    category_manifests = {}
    kernel_records = {}

    with build_kaggle_client() as api_client:
        for category, spec in kernels.items():
            owner = spec['owner']
            slug = spec['slug']
            version = int(spec['version'])
            nb_name = spec['notebook_name']

            nb_dir = notebooks_root / category
            raw_dir = raw_outputs_root / category
            cat_dir = categories_root / category

            print(f'[PULL] {category}: {owner}/{slug} (version {version}) ...', flush=True)
            kmeta = pull_kernel_notebook_and_logs(
                api_client=api_client,
                owner=owner,
                slug=slug,
                expected_version=version,
                nb_dest_dir=nb_dir,
                notebook_filename=nb_name,
            )
            manifest = pull_kernel_output_files(
                owner=owner,
                slug=slug,
                version=version,
                raw_dir=raw_dir,
                category_dest_dir=cat_dir,
                category=category,
                nb_dest_dir=nb_dir,
                force_download=force_download,
            )
            category_dirs[category] = cat_dir
            category_manifests[category] = manifest
            kernel_records[category] = {
                'handle': f'{owner}/{slug}',
                'expected_version': version,
                'current_version_number': kmeta['current_version_number'],
                'version_matched': kmeta['version_matched'],
                'last_run_time': kmeta['last_run_time'],
                'notebook_path': str(nb_dir / nb_name),
                'session_log_path': str(nb_dir / 'session.log'),
                'category_dir': str(cat_dir),
                'benchmark_status': manifest['status'],
                'present_models': manifest['present_models'],
                'missing_models': manifest['missing_models'],
                'artifact_count': len(manifest['artifacts']),
                'gold_signature': manifest['gold_signature'],
                'benchmark_manifest_sha256': rec.sha256(cat_dir / 'benchmark_manifest.json'),
            }

    gold_dataset_manifests = {
        cat: m.get('gold_signature', {}).get('dataset_manifest')
        for cat, m in category_manifests.items()
    }
    if len(set(gold_dataset_manifests.values())) != 1 or None in gold_dataset_manifests.values():
        raise ValueError(f'Gold dataset_manifest mismatch across categories: {gold_dataset_manifests}')

    cross_out = bm.compare_across_categories(category_dirs, cross_root)
    pull_manifest = {
        'pulled_at_utc': datetime.now(timezone.utc).isoformat(),
        'auth_mode': auth_mode,
        'protocol': bm.PROTOCOL,
        'gold_dataset_manifest_sha256': next(iter(gold_dataset_manifests.values())),
        'categories': kernel_records,
        'cross_category_dir': str(cross_out['output_dir']),
        'cross_category_chart': str(cross_out['chart_path']) if cross_out['chart_path'] else None,
    }
    rec.save_json(output_root / 'pull_manifest.json', pull_manifest)
    print('[DONE] Cross-category synthesis written to:', cross_out['output_dir'], flush=True)
    return pull_manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--output-root',
        default=str(ROOT / 'outputs/benchmark/kaggle_pull'),
        help='Destination root directory for notebooks, outputs, and cross-category synthesis.',
    )
    parser.add_argument(
        '--force-download',
        action='store_true',
        help='Force re-download even if raw_outputs already contain a completed bundle marker.',
    )
    args = parser.parse_args()
    pull_all_benchmarks(args.output_root, force_download=args.force_download)


if __name__ == '__main__':
    main()
