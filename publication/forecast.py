"""未来窗口预测推理阶段（P01）：加载已选优模型并对 FORECAST 分片打分归档。"""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import time
import torch

from orchestration.common import ROOT, atomic_json, sha, fingerprint, ManifestError, stamp
from orchestration.pipeline import stage_run
from ml.models import make_model
from ml.training import score, trusted_load
from ml.shards import ShardDataset
from ml import gbdt as gbdt_lib


def _forecast_window(lease, sample, data):
    """解析预测截点 as_of 与预测窗口结束时间 window_end（优先配置，其次样本分片元数据）。"""
    cfg = lease.config.get('forecast', {})
    split_meta = sample.get('samples', {}).get('splits', {}).get('FORECAST', {})
    as_of = cfg.get('as_of') or sample.get('as_of') or split_meta.get('as_of')
    window_end = cfg.get('window_end') or sample.get('window_end') or split_meta.get('window_end')
    if not as_of and data.manifest.get('shards'):
        import numpy as np
        shard_dir = (
            Path(sample['samples']['cache_path'])
            / 'FORECAST'
            / data.manifest['shards'][0]['directory']
        )
        ts = int(np.load(shard_dir / 'as_of.npy', mmap_mode='r', allow_pickle=False)[0])
        dt = datetime.fromtimestamp(ts, timezone.utc)
        as_of = dt.strftime('%Y-%m-%dT%H:%M:%SZ')
        window_end = window_end or (dt + timedelta(days=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
    if not as_of:
        raise ManifestError('Cannot determine forecast as_of from the sample shards or configuration')
    if not window_end:
        dt = datetime.fromisoformat(as_of.replace('Z', '+00:00'))
        window_end = (dt + timedelta(days=1)).strftime('%Y-%m-%dT%H:%M:%SZ')
    return as_of, window_end


def forecast(lease, index=None):
    """基于已完成实验的选优模型生成 FORECAST 预测产物并通过 P01 阶段原子发布。

    Args:
        lease: 当前租约对象。
        index: 可选的 models.json 索引路径，默认读取 var/production/models.json。

    Returns:
        P01 阶段的 manifest 字典（同时写入 var/production/forecast.json）。
    """
    index = Path(index or ROOT / 'var/production/models.json')
    models = json.loads(index.read_text())
    sample = json.loads((ROOT / 'var/production/samples.json').read_text())
    if models['status'] != 'SUCCEEDED' or sample['experiment_id'] != models['experiment_id']:
        raise ManifestError('Prediction requires a completed matching experiment')
    selected = next(
        x for x in models['selection']['finalists'] if x['model_run_id'] == models['selected_model_id']
    )
    with lease.db.cursor() as q:
        q.execute(
            'SELECT status,selected_model_id,sample_hash FROM experiment WHERE experiment_id=%s',
            (models['experiment_id'],),
        )
        row = q.fetchone()
        if (
            not row
            or row['status'] != 'SUCCEEDED'
            or row['selected_model_id'] != selected['model_run_id']
            or row['sample_hash'] != models['sample_hash']
        ):
            raise ManifestError('Experiment selection differs')
    local = ROOT / 'var/production/predictions' / models['experiment_id']
    local.mkdir(parents=True, exist_ok=True)
    algorithm = selected['algorithm']
    device = torch.device('cuda' if algorithm == 'GRU' else 'cpu')

    def produce(storage, temp, work, run):
        started = time.monotonic()
        data = ShardDataset(Path(sample['samples']['cache_path']) / 'FORECAST', verify=True)
        model = None
        gbdt_model = None
        if algorithm in ('LOGISTIC', 'GRU'):
            model = make_model(algorithm).to(device)
            model.load_state_dict(
                trusted_load(
                    selected['checkpoint_path'],
                    selected['checkpoint_hash'],
                    ROOT / 'var/production/models',
                )
            )
        if algorithm == 'GBDT':
            gbdt_model = gbdt_lib.load_model(
                selected['checkpoint_path'],
                selected['checkpoint_hash'],
                ROOT / 'var/production/models',
            )
        rule = selected['config'].get('rule') if algorithm == 'RULE' else None
        if algorithm == 'RULE' and not rule:
            raise ManifestError('RULE forecast requires the frozen rule table')
        scores = score(
            data,
            model,
            device,
            algorithm,
            local / 'forecast.npy',
            rate=selected['config'].get('rate'),
            rule=rule,
            gbdt=gbdt_model,
            lease=lease,
        )
        import numpy as np
        arr = np.load(local / 'forecast.npy', mmap_mode='r', allow_pickle=False)
        # FORECAST 样本标签必须全部为 -1（未观测），且行数与分片声明严格一致。
        if not (arr['label'] == -1).all() or len(arr) != sample['samples']['splits']['FORECAST']['rows']:
            raise ManifestError('Forecast population or unobserved labels differ')
        as_of, window_end = _forecast_window(lease, sample, data)
        result = dict(
            status='SUCCEEDED',
            experiment_id=models['experiment_id'],
            batch_id=models['batch_id'],
            model_run_id=selected['model_run_id'],
            algorithm=algorithm,
            checkpoint_hash=selected['checkpoint_hash'],
            threshold=selected['threshold'],
            as_of=as_of,
            window_end=window_end,
            scores=scores,
            rows=scores['rows'],
            labels='UNOBSERVED',
            seconds=time.monotonic() - started,
            created_at=stamp(),
        )
        atomic_json(local / 'forecast.json', result)
        storage.put(local / 'forecast.npy', temp + '/forecast.npy')
        storage.put(local / 'forecast.json', temp + '/forecast.json')
        del model, gbdt_model
        if device.type == 'cuda':
            torch.cuda.empty_cache()
        return {'forecast': result}

    params = dict(
        experiment_id=models['experiment_id'],
        model_run_id=selected['model_run_id'],
        checkpoint_hash=selected['checkpoint_hash'],
        threshold=selected['threshold'],
        implementation=fingerprint({p.name: sha(p) for p in sorted((ROOT / 'publication').glob('*.py'))}),
    )
    result = stage_run(
        lease,
        models['batch_id'],
        'P01',
        [
            dict(path=str(index), sha256=sha(index)),
            dict(
                path=str(ROOT / 'var/production/samples.json'),
                sha256=sha(ROOT / 'var/production/samples.json'),
            ),
        ],
        params,
        produce,
    )
    atomic_json(ROOT / 'var/production/forecast.json', result)
    return result
