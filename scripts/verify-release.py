#!/usr/bin/env python3
"""基于磁盘外排归并，逐行核对数据库已发布预测记录与原始分片 ID/锚点/标签/分数。"""
import hashlib
import heapq
import json
from pathlib import Path
import sys
import tempfile
import time
import numpy as np
import pymysql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration.common import ROOT, load, atomic_json, stamp, fingerprint
from orchestration.control import Lease
from orchestration.database import connect
from ml.shards import shard_sample_keys

ROW = np.dtype(
    [
        ('user', 'S20'),
        ('score', '<f8'),
        ('label', 'i1'),
        ('history', '<i8'),
        ('key', 'S64'),
        ('asof', '<i8'),
    ]
)


def expected_rows(cache, scores, directory):
    """将各分片样本与预测分数排序落盘后执行多路归并，按 (user, as_of) 有序产出期望行。

    Args:
        cache: 分片缓存目录路径（含 manifest.json）。
        scores: 预测分数 .npy 文件路径。
        directory: 临时外排文件存放目录。

    Yields:
        按 (user, as_of) 严格递增排序的结构化 NumPy 记录。
    """
    manifest = json.loads((cache / 'manifest.json').read_text())
    prediction = np.load(scores, mmap_mode='r', allow_pickle=False)
    offset = 0
    runs = []

    for shard in manifest['shards']:
        root = cache / shard['directory']
        n = shard['rows']
        data = np.empty(n, dtype=ROW)
        ids = (root / 'user_ids.utf8').read_bytes()
        positions = np.load(root / 'user_offsets.npy', mmap_mode='r', allow_pickle=False)
        asof = np.load(root / 'as_of.npy', mmap_mode='r', allow_pickle=False)
        keys = shard_sample_keys(root)
        label = np.load(root / 'label.npy', mmap_mode='r', allow_pickle=False)
        history = np.load(root / 'history_event_count.npy', mmap_mode='r', allow_pickle=False)
        part = prediction[offset:offset + n]
        assert np.array_equal(part['sample_key'], keys) and np.array_equal(part['label'], label)
        for i in range(n):
            user = ids[positions[i]:positions[i + 1]]
            data['user'][i] = user
            assert (
                hashlib.sha256(user + b'|' + str(int(asof[i])).encode()).hexdigest().encode()
                == keys[i]
            )
        data['score'] = part['score']
        data['label'] = label
        data['history'] = history
        data['key'] = keys
        data['asof'] = asof
        data.sort(order=('user', 'asof'))
        path = directory / f'{len(runs):04}.npy'
        np.save(path, data, allow_pickle=False)
        runs.append(np.load(path, mmap_mode='r', allow_pickle=False))
        offset += n

    assert offset == len(prediction)
    # 使用最小堆对已排序分片执行多路归并，并保证同一窗口内无重复 (user, as_of)
    heap = [
        (bytes(run[0]['user']), int(run[0]['asof']), i, 0)
        for i, run in enumerate(runs)
        if len(run)
    ]
    heapq.heapify(heap)
    previous = None
    while heap:
        user, asof_val, run, index = heapq.heappop(heap)
        key = (user, asof_val)
        assert previous is None or key > previous, (
            'Duplicate sample (user, as_of) in one prediction window'
        )
        previous = key
        yield runs[run][index]
        index += 1
        if index < len(runs[run]):
            heapq.heappush(
                heap,
                (bytes(runs[run][index]['user']), int(runs[run][index]['asof']), run, index),
            )


def main():
    """流式校验当前发布版本在数据库中的全部 TEST 与 FORECAST 预测记录。"""
    started = time.monotonic()
    work = ROOT / 'var/production'
    release = json.loads((work / 'release.json').read_text())
    models = json.loads((work / 'models.json').read_text())
    forecast = json.loads((work / 'forecast.json').read_text())['forecast']
    samples = json.loads((work / 'samples.json').read_text())
    config = load(ROOT / 'config/development.toml')
    sources = [
        ('TEST', m['model_run_id'], m['scores'], m['threshold'])
        for m in models['test']
    ] + [
        ('FORECAST', forecast['model_run_id'], forecast['scores']['path'], forecast['threshold'])
    ]
    verified = []

    with Lease(config, ROOT / 'var/secrets/writer.cnf') as lease:
        with lease.db.cursor() as q:
            q.execute(
                'SELECT * FROM data_release WHERE release_id=%s',
                (release['release_id'],),
            )
            published = q.fetchone()
            assert (
                published['status'] == 'READY'
                and published['manifest_hash'] == release['manifest_hash']
            )
            assert fingerprint(json.loads(published['manifest_json'])) == published['manifest_hash']

        for mode, model, path, threshold in sources:
            with (
                tempfile.TemporaryDirectory(dir=work, prefix='prediction-audit-') as directory,
                connect(config, ROOT / 'var/secrets/reader.cnf') as db,
            ):
                db._read_timeout = 300
                expected = expected_rows(
                    Path(samples['samples']['cache_path']) / mode,
                    path,
                    Path(directory),
                )
                count = 0
                with db.cursor(pymysql.cursors.SSCursor) as q:
                    q.execute(
                        'SELECT user_id,score,label,history_event_count,sample_key,'
                        'UNIX_TIMESTAMP(as_of),UNIX_TIMESTAMP(window_end),predicted_positive '
                        'FROM prediction '
                        'WHERE release_id=%s AND mode=%s AND model_run_id=%s '
                        'ORDER BY user_id,as_of',
                        (release['release_id'], mode, model),
                    )
                    for row in q:
                        item = next(expected)
                        assert row[0].encode() == item['user'] and row[1] == float(item['score'])
                        assert row[2] == (None if mode == 'FORECAST' else int(item['label']))
                        assert row[3] == int(item['history']) and row[4].encode() == item['key']
                        assert (
                            int(row[5]) == int(item['asof'])
                            and int(row[6]) == int(item['asof']) + 86400
                        )
                        assert bool(row[7]) == (row[1] >= threshold)
                        count += 1
                        if count % 100000 == 0:
                            lease.guard()
                            print(
                                json.dumps(dict(mode=mode, model=model, verified_rows=count)),
                                flush=True,
                            )
                assert next(expected, None) is None
                assert count == samples['samples']['splits'][mode]['rows']
                verified.append(dict(mode=mode, model_run_id=model, rows=count))

        report = dict(
            status='PASS',
            release_id=release['release_id'],
            predictions=verified,
            total_verified_rows=sum(x['rows'] for x in verified),
            independent_backup_verified=False,
            seconds=time.monotonic() - started,
            verified_at=stamp(),
        )
        atomic_json(work / 'release-verification.json', report)
        print(json.dumps(report))


if __name__ == '__main__':
    main()
