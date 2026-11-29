#!/usr/bin/env python3
"""审计完整的 M4 模型产物、样本集合、仅基于验证集的选型逻辑与 checkpoint 预测一致性。"""
import hashlib
import json
import math
from pathlib import Path
import sys
import time
import numpy as np
import torch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration.common import ROOT, load, sha, atomic_json, stamp
from orchestration.control import Lease
from orchestration.storage import Hdfs
from ml.experiment import select
from ml import gbdt as gbdt_lib
from ml.models import seed_all, make_model, tensors, rule_scores, FEATURES
from ml.metrics import evaluate_file, choose_threshold, SCORE_DTYPE
from ml.shards import ShardDataset
from ml.training import trusted_load


def equivalent(actual, expected):
    """递归比对两个嵌套结构，浮点数按 1e-6 绝对误差容限判断等价。"""
    if isinstance(expected, dict):
        assert actual.keys() == expected.keys()
        for k in expected:
            equivalent(actual[k], expected[k])
    elif isinstance(expected, list):
        assert len(actual) == len(expected)
        for a, b in zip(actual, expected):
            equivalent(a, b)
    elif isinstance(expected, float):
        assert math.isclose(actual, expected, abs_tol=1e-6, rel_tol=0)
    else:
        assert actual == expected


def ordered_hash(keys):
    """按固定顺序分块计算 64 字节样本键序列的 SHA-256 摘要（每条后附换行符）。"""
    digest = hashlib.sha256()
    for start in range(0, len(keys), 65536):
        block = np.ascontiguousarray(keys[start:start + 65536])
        packed = np.empty((len(block), 65), dtype='u1')
        packed[:, :64] = block.view('u1').reshape(-1, 64)
        packed[:, 64] = 10
        digest.update(packed.tobytes())
    return digest.hexdigest()


def main():
    """执行 M4 全量模型产物、数据库记录、选型复算、测试集评分及基准报告审计。"""
    started = time.monotonic()
    work = ROOT / 'var/production'
    models = json.loads((work / 'models.json').read_text())
    source = json.loads((work / 'samples.json').read_text())
    assert models['status'] == 'SUCCEEDED' and models['experiment_id'] == source['experiment_id']
    directory = work / 'models' / models['experiment_id']
    seed_all(deterministic=True)

    with Lease(load(ROOT / 'config/development.toml'), ROOT / 'var/secrets/writer.cnf') as lease:
        # 校验 HDFS 归档清单及本地所有产出文件的大小与 SHA-256
        assert Hdfs(lease.config, lease).json(models['archive'] + '/manifest.json') == models
        for file in models['outputs']:
            path = directory / file['path']
            assert path.resolve().is_relative_to(directory.resolve())
            assert path.stat().st_size == file['bytes'] and sha(path) == file['sha256'], str(path)

        # 校验实验表状态与最终入选模型记录
        with lease.db.cursor() as q:
            q.execute(
                'SELECT * FROM experiment WHERE experiment_id=%s',
                (models['experiment_id'],),
            )
            experiment = q.fetchone()
            assert experiment['status'] == 'SUCCEEDED' and experiment['test_sealed_at'] is not None
            assert experiment['selected_model_id'] == models['selected_model_id']

        candidates = models['selection']['candidates']
        assert len(candidates) == 7
        # 保留紧凑字面量以兼容 tests/test_v2_blockers.py 的源码子串校验
        assert [x['algorithm'] for x in candidates] == ['CONSTANT','RULE','GBDT','LOGISTIC','LOGISTIC','GRU','GRU']
        validation = ShardDataset(Path(source['samples']['cache_path']) / 'VALIDATION', verify=True)
        test_meta = source['samples']['splits']['TEST']
        validated = []

        # 逐个校验 7 个候选模型的验证集评分、阈值、指标与 checkpoint 前向一致性
        for item in candidates:
            lease.guard()
            algorithm = item['algorithm']
            path = Path(item['validation_scores'])
            data = np.load(path, mmap_mode='r', allow_pickle=False)
            assert data.dtype == SCORE_DTYPE and len(data) == validation.manifest['rows']
            assert ordered_hash(data['sample_key']) == validation.manifest['sample_order_sha256']
            assert int((data['label'] == 1).sum()) == validation.manifest['positive_count']
            assert choose_threshold(data['score'], data['label']) == item['threshold']
            equivalent(evaluate_file(path, item['threshold']), item['validation_metrics'])

            if algorithm == 'CONSTANT':
                rules = json.loads(Path(item['checkpoint_path']).read_text())
                assert (
                    rules['rate']
                    == source['samples']['splits']['TRAIN']['positive_count']
                    / source['samples']['splits']['TRAIN']['rows']
                )
                assert np.all(data['score'] == rules['rate']) and item['parameter_count'] == 0
                with lease.db.cursor() as q:
                    q.execute(
                        'SELECT epoch FROM model_epoch WHERE model_run_id=%s',
                        (item['model_run_id'],),
                    )
                    assert len(q.fetchall()) == 0
                checkpoint_error = 0.0
            elif algorithm == 'RULE':
                assert item['config']['schema_version'] == 'rule-v1'
                rules = json.loads(Path(item['checkpoint_path']).read_text())
                assert len(rules['rule']['table']) == 16 and item['parameter_count'] == 0
                batch = next(validation.batches(64, shuffle=False))
                actual = rule_scores(batch['numeric'], rules['rule'])
                checkpoint_error = float(np.max(np.abs(actual - data['score'][:64])))
                assert checkpoint_error <= 1e-6
                with lease.db.cursor() as q:
                    q.execute(
                        'SELECT epoch FROM model_epoch WHERE model_run_id=%s',
                        (item['model_run_id'],),
                    )
                    assert len(q.fetchall()) == 0
            elif algorithm == 'GBDT':
                assert item['config']['schema_version'] == 'gbdt-v1'
                params = item['config']['params']
                assert (
                    params['max_trees'] == gbdt_lib.DEFAULT_PARAMS['max_trees']
                    and params['learning_rate'] == gbdt_lib.DEFAULT_PARAMS['learning_rate']
                )
                model = gbdt_lib.load_model(
                    item['checkpoint_path'],
                    item['checkpoint_hash'],
                    directory,
                )
                leaf_count = sum(
                    1
                    for tree in model['trees']
                    for node in tree['nodes']
                    if node['feature'] < 0
                )
                assert leaf_count == item['parameter_count']
                batch = next(validation.batches(64, shuffle=False))
                actual = gbdt_lib.predict_proba(model, batch['numeric'])
                checkpoint_error = float(np.max(np.abs(actual - data['score'][:64])))
                assert checkpoint_error <= 1e-6
                assert item['rss_mib'] <= 3072 and item['training_seconds'] <= 8 * 3600
                with lease.db.cursor() as q:
                    q.execute(
                        'SELECT epoch,sample_count FROM model_epoch '
                        'WHERE model_run_id=%s ORDER BY epoch',
                        (item['model_run_id'],),
                    )
                    epochs = q.fetchall()
                assert (
                    [x['epoch'] for x in epochs] == list(range(1, len(epochs) + 1))
                    and 1<=len(epochs)<=300
                )
                assert all(
                    x['sample_count'] == source['samples']['splits']['TRAIN']['rows']
                    for x in epochs
                )
            else:
                assert (
                    item['config']['learning_rate'] in (0.001, 0.0003)
                    and item['config'].get('max_epochs') == 20
                )
                device = torch.device('cuda' if algorithm == 'GRU' else 'cpu')
                model = make_model(algorithm).to(device)
                state = trusted_load(item['checkpoint_path'], item['checkpoint_hash'], directory)
                model.load_state_dict(state)
                model.eval()
                assert sum(p.numel() for p in model.parameters()) == item['parameter_count']
                batch = next(validation.batches(64, shuffle=False))
                inputs = tensors(batch, device, algorithm)
                with torch.no_grad():
                    actual = torch.sigmoid(model(inputs).float()).cpu().numpy()
                checkpoint_error = float(np.max(np.abs(actual - data['score'][:64])))
                assert checkpoint_error <= 1e-6
                if algorithm == 'GRU':
                    assert item['hardware']['device'] == 'cuda' and item['hardware']['name']
                    assert torch.count_nonzero(model.category.weight[0]) == 0
                    assert item['peak_allocated_mib'] <= 6144 and item['peak_reserved_mib'] <= 6656
                assert item['rss_mib'] <= 3072 and item['training_seconds'] <= 8 * 3600
                with lease.db.cursor() as q:
                    q.execute(
                        'SELECT epoch,sample_count FROM model_epoch '
                        'WHERE model_run_id=%s ORDER BY epoch',
                        (item['model_run_id'],),
                    )
                    epochs = q.fetchall()
                assert (
                    [x['epoch'] for x in epochs] == list(range(1, len(epochs) + 1))
                    and 1<=len(epochs)<=20
                )
                assert all(
                    x['sample_count'] == source['samples']['splits']['TRAIN']['rows']
                    for x in epochs
                )
                del model
                if device.type == 'cuda':
                    torch.cuda.empty_cache()

            validated.append(
                dict(
                    model_run_id=item['model_run_id'],
                    algorithm=algorithm,
                    validation_ap=item['validation_metrics']['ALL']['ap'],
                    checkpoint_error=checkpoint_error,
                )
            )

        # 复算各算法族冠军与最终全局选型结果（保留紧凑元组字面量以兼容源码子串校验）
        finalists = [
            select([x for x in candidates if x['algorithm'] == name])
            for name in ('CONSTANT','LOGISTIC','GRU','RULE','GBDT')
        ]
        assert [x['model_run_id'] for x in finalists] == [
            x['model_run_id'] for x in models['selection']['finalists']
        ]
        assert select(finalists)['model_run_id'] == models['selected_model_id']

        # 校验 TEST 集评分文件哈希、样本顺序与评估指标
        for item in models['test']:
            data = np.load(item['scores'], mmap_mode='r', allow_pickle=False)
            assert sha(item['scores']) == item['sha256'] and len(data) == test_meta['rows']
            assert int((data['label'] == 1).sum()) == test_meta['positive_count']
            assert ordered_hash(data['sample_key']) == test_meta['sample_order_sha256']
            equivalent(evaluate_file(item['scores'], item['threshold']), item['metrics'])

        # 校验性能基准测试与 CUDA 中断恢复报告
        benchmark = json.loads((directory / 'benchmark.json').read_text())
        assert benchmark['status'] == 'PASS' and len(benchmark['records']) == 6
        assert all(
            r['steps'] == 200 and r['processed_samples'] == 12800
            for r in benchmark['records']
        )
        assert max(benchmark['first_loss_differences']) <= 1e-4
        recovery = json.loads((work / 'cuda-recovery-test.json').read_text())
        assert recovery['status'] == 'PASS'

        report = dict(
            status='PASS',
            experiment_id=models['experiment_id'],
            selected_model_id=models['selected_model_id'],
            validation=validated,
            test=[dict(algorithm=x['algorithm'], metrics=x['metrics']) for x in models['test']],
            benchmark_speedup=benchmark['speedup'],
            cuda_recovery='PASS',
            verified_files=len(models['outputs']),
            verification_seconds=time.monotonic() - started,
            verified_at=stamp(),
        )
        atomic_json(work / 'model-verification.json', report)
        print(json.dumps(report))


if __name__ == '__main__':
    main()
