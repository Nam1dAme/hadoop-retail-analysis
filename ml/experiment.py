"""仅基于验证集选型、测试集封存评估与不可变模型归档编排模块。"""

import json
from pathlib import Path
import time
import uuid

import numpy as np
import torch

from orchestration.common import (
    ROOT,
    atomic_json,
    fingerprint,
    sha,
    now,
    stamp,
    encode,
    commit,
    ManifestError,
)
from orchestration.storage import Hdfs
from .models import seed_all, make_model, rule_group_codes, NUMERIC_DIM
from .training import fit, score, record_metrics, trusted_load, hardware, resource_usage
from .metrics import choose_threshold, evaluate_file
from . import gbdt as gbdt_lib
from .shards import ShardDataset
from .benchmark import run_benchmark

ALGORITHM_ORDER = {'CONSTANT': 0, 'LOGISTIC': 1, 'GRU': 2, 'RULE': 3, 'GBDT': 4}


def _selection_key(item):
    """构造 AP 近似打平时的次级排序键：(LogLoss, 参数量, 预定义算法顺序)。"""
    values = item['validation_metrics']['ALL']
    logloss = values.get('logloss')
    return (
        float('inf') if logloss is None else float(logloss),
        int(item['parameter_count']),
        ALGORITHM_ORDER.get(item.get('algorithm'), len(ALGORITHM_ORDER)),
    )


def select(candidates):
    """按验证集 ALL AP 选出最优模型；容差内平手时按 LogLoss、参数量与算法顺序破平。"""
    best = candidates[0]
    for item in candidates[1:]:
        x = item['validation_metrics']['ALL'].get('ap')
        y = best['validation_metrics']['ALL'].get('ap')
        if x is None:
            continue
        if (
            y is None
            or x > y + 1e-6
            or (abs(x - y) <= 1e-6 and _selection_key(item) < _selection_key(best))
        ):
            best = item
    return best


def constant(lease, experiment, train, validation, directory, sample_hash, seed=42):
    """构建训练集全局正例率常数基线并在验证集上评估与入库。"""
    positive = train.manifest['positive_count']
    total = train.manifest['rows']
    rate = positive / total
    identity = dict(
        algorithm='CONSTANT',
        seed=seed,
        sample_hash=sample_hash,
        positive_count=positive,
        sample_count=total,
        rate=rate,
    )
    with lease.db.cursor() as q:
        q.execute(
            'SELECT * FROM model_run WHERE experiment_id=%s AND algorithm=%s AND config_hash=%s',
            (experiment, 'CONSTANT', fingerprint(identity)),
        )
        row = q.fetchone()
        if row and row['status'] == 'SUCCEEDED':
            p = Path(row['checkpoint_path'])
            if sha(p) != row['checkpoint_hash']:
                raise ManifestError('Constant rules changed')
            return json.loads((p.parent / 'manifest.json').read_text())
        model_id = row['model_run_id'] if row else str(uuid.uuid4())
        local = Path(directory) / model_id
        local.mkdir(parents=True, exist_ok=True)
        if not row:
            q.execute(
                'INSERT INTO model_run(model_run_id,experiment_id,algorithm,status,seed,'
                'config_hash,config_json,device,parameter_count,hardware_json,created_at,'
                'updated_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,0,%s,%s,%s)',
                (
                    model_id,
                    experiment,
                    'CONSTANT',
                    'RUNNING',
                    seed,
                    fingerprint(identity),
                    encode(identity),
                    'cpu',
                    '{}',
                    now(),
                    now(),
                ),
            )
    atomic_json(local / 'rules.json', identity)
    score(
        validation,
        None,
        torch.device('cpu'),
        'CONSTANT',
        local / 'validation.npy',
        rate=rate,
        lease=lease,
    )
    data = np.load(local / 'validation.npy', mmap_mode='r', allow_pickle=False)
    threshold = choose_threshold(data['score'], data['label'])
    values = evaluate_file(local / 'validation.npy', threshold)
    atomic_json(local / 'validation_metrics.json', values)
    record_metrics(lease.db, model_id, 'VALIDATION', values, sha(local / 'validation.npy'))
    result = dict(
        status='SUCCEEDED',
        model_run_id=model_id,
        experiment_id=experiment,
        algorithm='CONSTANT',
        config=identity,
        code_commit=commit(),
        sample_hash=sample_hash,
        checkpoint_path=str(local / 'rules.json'),
        checkpoint_hash=sha(local / 'rules.json'),
        validation_scores=str(local / 'validation.npy'),
        parameter_count=0,
        threshold=threshold,
        validation_metrics=values,
        training_seconds=0.0,
    )
    result['outputs'] = [
        dict(path=p.name, sha256=sha(p), bytes=p.stat().st_size)
        for p in sorted(local.iterdir())
        if p.name != 'manifest.json'
    ]
    atomic_json(local / 'manifest.json', result)
    with lease.db.cursor() as q:
        q.execute(
            'UPDATE model_run SET status=%s,checkpoint_path=%s,checkpoint_hash=%s,'
            'threshold=%s,training_seconds=0,updated_at=%s WHERE model_run_id=%s',
            (
                'SUCCEEDED',
                result['checkpoint_path'],
                result['checkpoint_hash'],
                threshold,
                now(),
                model_id,
            ),
        )
    return result


def rule_counts(train, mean, std):
    """仅基于训练集统计 16 个二值信号组的样本数与正例数，绝不使用验证/测试集标签。"""
    counts = np.zeros(16, dtype=np.int64)
    positives = np.zeros(16, dtype=np.int64)
    for batch in train.batches(512, shuffle=False, columns=('numeric', 'label')):
        codes = rule_group_codes(batch['numeric'], mean, std)
        labels = batch['label'].astype(np.int64)
        counts += np.bincount(codes, minlength=16)
        positives += np.bincount(codes, weights=labels, minlength=16).astype(np.int64)
    return counts, positives


def rule(lease, experiment, train, validation, directory, sample_hash, seed=42):
    """基于反标准化训练集数值特征构建 16 组拉普拉斯平滑经验率基线并评估。"""
    normalization_path = train.path.parent / 'normalization.json'
    if not normalization_path.is_file():
        raise ManifestError('RULE baseline requires TRAIN normalization')
    normalization = json.loads(normalization_path.read_text())
    mean, std = normalization['mean'], normalization['std']
    if len(mean) != NUMERIC_DIM or len(std) != NUMERIC_DIM or any(float(v) <= 0 for v in std):
        raise ManifestError('Invalid normalization for RULE baseline')
    counts, positives = rule_counts(train, mean, std)
    table = {
        f'{code:04b}': (int(positives[code]) + 1) / (int(counts[code]) + 2)
        for code in range(16)
    }
    identity = dict(
        schema_version='rule-v1',
        algorithm='RULE',
        seed=seed,
        sample_hash=sample_hash,
        rule=dict(table=table, mean=mean, std=std),
        counts=counts.tolist(),
        positives=positives.tolist(),
    )
    config_hash = fingerprint(identity)
    with lease.db.cursor() as q:
        q.execute(
            'SELECT * FROM model_run WHERE experiment_id=%s AND algorithm=%s AND config_hash=%s',
            (experiment, 'RULE', config_hash),
        )
        row = q.fetchone()
        if row and row['status'] == 'SUCCEEDED':
            p = Path(row['checkpoint_path'])
            if sha(p) != row['checkpoint_hash']:
                raise ManifestError('Rule table changed')
            return json.loads((p.parent / 'manifest.json').read_text())
        model_id = row['model_run_id'] if row else str(uuid.uuid4())
        local = Path(directory) / model_id
        local.mkdir(parents=True, exist_ok=True)
        if not row:
            q.execute(
                'INSERT INTO model_run(model_run_id,experiment_id,algorithm,status,seed,'
                'config_hash,config_json,device,parameter_count,hardware_json,created_at,'
                'updated_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,0,%s,%s,%s)',
                (
                    model_id,
                    experiment,
                    'RULE',
                    'RUNNING',
                    seed,
                    config_hash,
                    encode(identity),
                    'cpu',
                    '{}',
                    now(),
                    now(),
                ),
            )
    atomic_json(local / 'rules.json', identity)
    score(
        validation,
        None,
        torch.device('cpu'),
        'RULE',
        local / 'validation.npy',
        rule=identity['rule'],
        lease=lease,
    )
    data = np.load(local / 'validation.npy', mmap_mode='r', allow_pickle=False)
    threshold = choose_threshold(data['score'], data['label'])
    values = evaluate_file(local / 'validation.npy', threshold)
    atomic_json(local / 'validation_metrics.json', values)
    record_metrics(lease.db, model_id, 'VALIDATION', values, sha(local / 'validation.npy'))
    result = dict(
        status='SUCCEEDED',
        model_run_id=model_id,
        experiment_id=experiment,
        algorithm='RULE',
        config=identity,
        code_commit=commit(),
        sample_hash=sample_hash,
        checkpoint_path=str(local / 'rules.json'),
        checkpoint_hash=sha(local / 'rules.json'),
        validation_scores=str(local / 'validation.npy'),
        parameter_count=0,
        threshold=threshold,
        validation_metrics=values,
        training_seconds=0.0,
    )
    result['outputs'] = [
        dict(path=p.name, sha256=sha(p), bytes=p.stat().st_size)
        for p in sorted(local.iterdir())
        if p.name != 'manifest.json'
    ]
    atomic_json(local / 'manifest.json', result)
    with lease.db.cursor() as q:
        q.execute(
            'UPDATE model_run SET status=%s,checkpoint_path=%s,checkpoint_hash=%s,'
            'threshold=%s,training_seconds=0,updated_at=%s WHERE model_run_id=%s',
            (
                'SUCCEEDED',
                result['checkpoint_path'],
                result['checkpoint_hash'],
                threshold,
                now(),
                model_id,
            ),
        )
    return result


def gbdt(lease, experiment, train, validation, directory, sample_hash, seed=42):
    """训练直方图 GBDT 基线；仅用训练集分箱、仅用验证集早停，并将树级日志写入 model_epoch。"""
    identity = dict(
        schema_version='gbdt-v1',
        algorithm='GBDT',
        seed=seed,
        sample_hash=sample_hash,
        params=dict(gbdt_lib.DEFAULT_PARAMS),
        implementation=fingerprint(
            {
                str(p.relative_to(ROOT)): sha(p)
                for p in sorted((ROOT / 'ml').glob('*.py'))
                if p.name != 'benchmark.py'
            }
        ),
    )
    config_hash = fingerprint(identity)
    with lease.db.cursor() as q:
        q.execute(
            'SELECT * FROM model_run WHERE experiment_id=%s AND algorithm=%s AND config_hash=%s',
            (experiment, 'GBDT', config_hash),
        )
        row = q.fetchone()
        if row and row['status'] == 'SUCCEEDED':
            path = Path(row['checkpoint_path'])
            if sha(path) != row['checkpoint_hash']:
                raise ManifestError('GBDT checkpoint changed')
            result = json.loads((path.parent / 'manifest.json').read_text())
            for file in result['outputs']:
                if sha(path.parent / file['path']) != file['sha256']:
                    raise ManifestError('Successful GBDT artifact changed')
            return result
        model_id = row['model_run_id'] if row else str(uuid.uuid4())
        local = Path(directory) / model_id
        local.mkdir(parents=True, exist_ok=True)
        if not row:
            q.execute(
                'INSERT INTO model_run(model_run_id,experiment_id,algorithm,status,seed,'
                'config_hash,config_json,device,parameter_count,hardware_json,created_at,'
                'updated_at) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,0,%s,%s,%s)',
                (
                    model_id,
                    experiment,
                    'GBDT',
                    'RUNNING',
                    seed,
                    config_hash,
                    encode(identity),
                    'cpu',
                    '{}',
                    now(),
                    now(),
                ),
            )
        else:
            q.execute(
                'UPDATE model_run SET status=%s,updated_at=%s WHERE model_run_id=%s',
                ('RUNNING', now(), model_id),
            )
    started = time.monotonic()
    try:
        atomic_json(local / 'config.json', identity)
        model = gbdt_lib.fit(train, validation, seed=seed, **identity['params'])
        atomic_json(local / 'history.json', model['history'])
        checkpoint = local / 'model.json'
        checkpoint_hash = gbdt_lib.save(model, checkpoint)
        device = torch.device('cpu')
        score(validation, None, device, 'GBDT', local / 'validation.npy', gbdt=model, lease=lease)
        data = np.load(local / 'validation.npy', mmap_mode='r', allow_pickle=False)
        threshold = choose_threshold(data['score'], data['label'])
        values = evaluate_file(local / 'validation.npy', threshold)
        atomic_json(local / 'validation_metrics.json', values)
        record_metrics(lease.db, model_id, 'VALIDATION', values, sha(local / 'validation.npy'))
        # 树级迭代日志复用 model_epoch 表，以便前端以统一视图展示训练曲线。
        with lease.db.cursor() as q:
            for entry in model['history']:
                q.execute(
                    'INSERT INTO model_epoch VALUES(%s,%s,%s,NULL,%s,0,%s,0,0) '
                    'ON DUPLICATE KEY UPDATE train_loss=VALUES(train_loss),'
                    'validation_logloss=VALUES(validation_logloss),'
                    'sample_count=VALUES(sample_count)',
                    (
                        model_id,
                        entry['tree'],
                        entry['train_logloss'],
                        entry['validation_logloss'],
                        train.manifest['rows'],
                    ),
                )
        usage = resource_usage(device)
        leaf_count = sum(
            1 for tree in model['trees'] for node in tree['nodes'] if node['feature'] < 0
        )
        result = dict(
            status='SUCCEEDED',
            model_run_id=model_id,
            experiment_id=experiment,
            algorithm='GBDT',
            config=identity,
            code_commit=commit(),
            sample_hash=sample_hash,
            checkpoint_path=str(checkpoint),
            checkpoint_hash=checkpoint_hash,
            validation_scores=str(local / 'validation.npy'),
            parameter_count=leaf_count,
            best_epoch=model['best_iteration'],
            validation_logloss=model['validation_logloss'],
            threshold=threshold,
            validation_metrics=values,
            training_seconds=time.monotonic() - started,
            hardware=hardware(device),
            **usage,
        )
        result['outputs'] = [
            dict(path=str(p.relative_to(local)), sha256=sha(p), bytes=p.stat().st_size)
            for p in sorted(local.iterdir())
            if p.is_file() and p.name != 'manifest.json'
        ]
        atomic_json(local / 'manifest.json', result)
        with lease.db.cursor() as q:
            q.execute(
                'UPDATE model_run SET status=%s,checkpoint_path=%s,checkpoint_hash=%s,'
                'threshold=%s,best_epoch=%s,training_seconds=%s,rss_mib=%s,updated_at=%s '
                'WHERE model_run_id=%s',
                (
                    'SUCCEEDED',
                    str(checkpoint),
                    checkpoint_hash,
                    threshold,
                    model['best_iteration'],
                    result['training_seconds'],
                    usage['rss_mib'],
                    now(),
                    model_id,
                ),
            )
        return result
    except BaseException:
        with lease.db.cursor() as q:
            q.execute(
                'UPDATE model_run SET status=%s,updated_at=%s WHERE model_run_id=%s',
                ('FAILED', now(), model_id),
            )
        raise


def run_experiment(lease, sample_index, benchmark=True):
    """执行完整模型实验：校验样本、可选基准测试、验证选型封存、测试集评估与 HDFS 不可变归档。

    Args:
        lease: 持有数据库会话、配置与租约检查的运行时对象。
        sample_index: 样本导出索引文件路径。
        benchmark: 是否在训练前执行 FP32 CPU/CUDA 基准对照。

    Returns:
        实验根清单字典。
    """
    sample_index = Path(sample_index)
    source = json.loads(sample_index.read_text())
    experiment = source['experiment_id']
    directory = ROOT / 'var/production/models' / experiment
    directory.mkdir(parents=True, exist_ok=True)
    cache = Path(source['samples']['cache_path'])
    with lease.db.cursor() as q:
        q.execute('SELECT * FROM experiment WHERE experiment_id=%s', (experiment,))
        row = q.fetchone()
        if not row or row['batch_id'] != source['batch_id']:
            raise ManifestError('Experiment/sample identity mismatch')
    if row['status'] == 'SUCCEEDED':
        result = json.loads((directory / 'manifest.json').read_text())
        if result['sample_hash'] != row['sample_hash']:
            raise ManifestError('Experiment input changed')
        return result
    seed_all()
    started = time.monotonic()
    # 将本地分片与 HDFS 权威导出清单绑定核验，避免直接信任可编辑的本地清单。
    storage = Hdfs(lease.config, lease)
    export = storage.json(row['sample_manifest'])
    if (
        export['stage'] != 'E01'
        or export['batch_id'] != source['batch_id']
        or fingerprint(export['outputs']) != row['sample_hash']
    ):
        raise ManifestError('Authoritative sample export identity changed')
    prefix = source['samples']['archive_path'] + '/'
    for file in export['outputs']:
        if file['path'].startswith(prefix):
            local_file = cache / file['path'][len(prefix):]
            if not local_file.is_file() or sha(local_file) != file['sha256']:
                raise ManifestError('Local sample differs from authoritative export')
    if row['test_sealed_at'] is None:
        train = ShardDataset(cache / 'TRAIN', verify=True)
        validation = ShardDataset(cache / 'VALIDATION', verify=True)
        with lease.db.cursor() as q:
            q.execute(
                'UPDATE experiment SET status=%s,updated_at=%s WHERE experiment_id=%s',
                ('RUNNING', now(), experiment),
            )
        if benchmark:
            run_benchmark(lease, train, experiment, directory)
        candidates = [
            constant(lease, experiment, train, validation, directory, row['sample_hash']),
            rule(lease, experiment, train, validation, directory, row['sample_hash']),
            gbdt(lease, experiment, train, validation, directory, row['sample_hash']),
        ]
        for algorithm in ('LOGISTIC', 'GRU'):
            for rate in (0.001, 0.0003):
                candidates.append(
                    fit(
                        lease,
                        experiment,
                        train,
                        validation,
                        algorithm,
                        rate,
                        directory,
                        row['sample_hash'],
                    )
                )
        finalists = [
            select([x for x in candidates if x['algorithm'] == algorithm])
            for algorithm in ('CONSTANT', 'LOGISTIC', 'GRU', 'RULE', 'GBDT')
        ]
        winner = select(finalists)
        # 额外随机种子复用各入围算法的冻结超参，仅用于报告测试方差，绝不参与选型。
        extra_runs = [
            fit(
                lease,
                experiment,
                train,
                validation,
                item['algorithm'],
                item['config']['learning_rate'],
                directory,
                row['sample_hash'],
                seed=seed,
            )
            for item in finalists
            if item['algorithm'] in ('LOGISTIC', 'GRU')
            for seed in (43, 44)
        ]
        selection = dict(
            selected_model_id=winner['model_run_id'],
            finalists=finalists,
            candidates=candidates,
            seed_variance_runs=extra_runs,
            reason='VALIDATION ALL AP; ties: LogLoss, parameter count, predefined order',
            sealed_at=stamp(),
            sample_hash=row['sample_hash'],
            code_commit=commit(),
        )
        atomic_json(directory / 'selection.json', selection)
        with lease.db.cursor() as q:
            q.execute(
                'UPDATE experiment SET status=%s,selected_model_id=%s,test_sealed_at=%s,'
                'selection_json=%s,updated_at=%s WHERE experiment_id=%s AND test_sealed_at IS NULL',
                ('SEALED', winner['model_run_id'], now(), encode(selection), now(), experiment),
            )
            if q.rowcount != 1:
                raise ManifestError('Test seal changed concurrently')
    else:
        selection = json.loads(row['selection_json'])
        if selection['sample_hash'] != row['sample_hash']:
            raise ManifestError('Sealed experiment input changed')
    # 封存点之后不再进行任何训练、超参调整或阈值选择。
    test = ShardDataset(cache / 'TEST', verify=True)
    finalist_ids = {item['model_run_id'] for item in selection['finalists']}
    evaluation = []
    seed_observations = []
    for item in list(selection['finalists']) + list(selection.get('seed_variance_runs', [])):
        local = Path(item['checkpoint_path']).parent
        test_path = local / 'test.npy'
        metrics_path = local / 'test_metrics.json'
        test_manifest = local / 'test-manifest.json'
        if test_manifest.exists():
            saved = json.loads(test_manifest.read_text())
            if (
                saved['sha256'] != sha(test_path)
                or saved['checkpoint_hash'] != item['checkpoint_hash']
                or saved['threshold'] != item['threshold']
            ):
                raise ManifestError('Sealed test artifact changed')
            values = json.loads(metrics_path.read_text())
        else:
            algorithm = item['algorithm']
            model = None
            gbdt_model = None
            device = torch.device(
                'cuda'
                if (algorithm == 'GRU' or (algorithm == 'LOGISTIC' and torch.cuda.is_available()))
                else 'cpu'
            )
            if algorithm in ('LOGISTIC', 'GRU'):
                model = make_model(algorithm).to(device)
                model.load_state_dict(
                    trusted_load(item['checkpoint_path'], item['checkpoint_hash'], directory)
                )
            if algorithm == 'GBDT':
                gbdt_model = gbdt_lib.load_model(
                    item['checkpoint_path'],
                    item['checkpoint_hash'],
                    directory,
                )
            rule_config = item['config'].get('rule') if algorithm == 'RULE' else None
            if algorithm == 'RULE' and not rule_config:
                raise ManifestError('RULE test scoring requires the frozen rule table')
            result = score(
                test,
                model,
                device,
                algorithm,
                test_path,
                rate=item['config'].get('rate'),
                rule=rule_config,
                gbdt=gbdt_model,
                lease=lease,
            )
            values = evaluate_file(test_path, item['threshold'])
            atomic_json(metrics_path, values)
            atomic_json(
                test_manifest,
                dict(**result, checkpoint_hash=item['checkpoint_hash'], threshold=item['threshold']),
            )
            del model, gbdt_model
            if device.type == 'cuda':
                torch.cuda.empty_cache()
        record_metrics(lease.db, item['model_run_id'], 'TEST', values, sha(test_path))
        seed_observations.append((item, values))
        if item['model_run_id'] in finalist_ids:
            evaluation.append(
                dict(
                    model_run_id=item['model_run_id'],
                    algorithm=item['algorithm'],
                    metrics=values,
                    scores=str(test_path),
                    sha256=sha(test_path),
                    threshold=item['threshold'],
                )
            )
    seed_variance = {}
    for algorithm in ('LOGISTIC', 'GRU'):
        observed = [
            (item['config']['seed'], values['ALL']['ap'], values['ALL']['roc_auc'])
            for item, values in seed_observations
            if item['algorithm'] == algorithm
        ]
        observed.sort(key=lambda row: row[0])
        if not observed:
            continue
        aps = [row[1] for row in observed if row[1] is not None]
        seed_variance[algorithm] = dict(
            seeds=[row[0] for row in observed],
            test_ap=[row[1] for row in observed],
            test_auc=[row[2] for row in observed],
            mean=float(np.mean(aps)) if aps else None,
            std=float(np.std(aps)) if aps else None,
        )
    # 仅在所有必需训练与封存测试评估全部成功后，发布不可变模型归档。
    storage = Hdfs(lease.config, lease)
    remote = f'{lease.config["hdfs"]["root"]}/models/experiment_id={experiment}'
    outputs = [
        dict(path=str(p.relative_to(directory)), sha256=sha(p), bytes=p.stat().st_size)
        for p in sorted(directory.rglob('*'))
        if p.is_file() and p.name != 'manifest.json' and p.name != 'progress.json'
    ]
    # 收录各子模型自身清单，仅排除实验根目录清单自身以避免循环哈希。
    for p in directory.glob('*/manifest.json'):
        outputs.append(
            dict(path=str(p.relative_to(directory)), sha256=sha(p), bytes=p.stat().st_size)
        )
    result = dict(
        status='SUCCEEDED',
        experiment_id=experiment,
        batch_id=source['batch_id'],
        sample_hash=row['sample_hash'],
        normalization_hash=row['normalization_hash'],
        code_commit=commit(),
        environment_hash=sha(ROOT / 'config/environment.lock.json'),
        selected_model_id=selection['selected_model_id'],
        selection=selection,
        test=evaluation,
        seed_variance=seed_variance,
        seconds=time.monotonic() - started,
        archive=remote,
        outputs=outputs,
    )
    atomic_json(directory / 'manifest.json', result)
    if not storage.exists(remote):
        staged = remote + '.staging-' + str(uuid.uuid4())
        storage.mkdir(str(Path(remote).parent))
        storage.put(directory, staged)
        for f in outputs:
            if storage.digest(staged + '/' + f['path']) != (f['sha256'], f['bytes']):
                raise ManifestError('Archived model artifact differs')
        storage.rename(staged, remote)
    else:
        archived = storage.json(remote + '/manifest.json')
        if archived != result:
            raise ManifestError('Existing immutable model archive differs')
    with lease.db.cursor() as q:
        q.execute(
            'UPDATE experiment SET status=%s,updated_at=%s WHERE experiment_id=%s',
            ('SUCCEEDED', now(), experiment),
        )
    atomic_json(ROOT / 'var/production/models.json', result)
    return result
