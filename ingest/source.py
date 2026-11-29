"""不可变原始 CSV 数据源校验与 HDFS 归档模块。"""

import hashlib
import os
from pathlib import Path
import uuid
from datetime import datetime, timezone

from orchestration.common import *
from orchestration.pipeline import stage_run


def examine(path):
    """校验本地 CSV 源文件并计算其 SHA-256、字节数、行数与修改时间。

    在哈希计算前后比对文件元数据，防止读取过程中源文件被并发修改。

    Args:
        path: 本地 CSV 文件路径。

    Returns:
        包含路径、摘要、字节大小、行数、修改时间与观测时间的元数据字典。
    """
    p = Path(path).resolve(strict=True)
    if not p.is_file() or p.suffix.lower() != '.csv':
        raise ConfigError('Source must be a CSV regular file')
    before = p.stat()
    h = hashlib.sha256()
    rows = 0
    last = None
    with p.open('rb') as f:
        for b in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(b)
            rows += b.count(b'\n')
            last = b[-1]
    after = p.stat()
    if (
        (before.st_size, before.st_mtime_ns, before.st_ino)
        != (after.st_size, after.st_mtime_ns, after.st_ino)
    ):
        raise ManifestError('Source changed while hashing')
    # 非空文件末尾若不含换行符（LF=10），需补计最后一行
    if last is not None and last != 10:
        rows += 1
    return {
        'path': str(p),
        'sha256': h.hexdigest(),
        'bytes': after.st_size,
        'rows': rows,
        'mtime': datetime.fromtimestamp(after.st_mtime, timezone.utc)
        .isoformat()
        .replace('+00:00', 'Z'),
        'observed_at': stamp(),
        'downloaded_at': None,
        'provenance_pending': True,
    }


def ingest(lease, source, source_url=None):
    """登记数据批次并将原始 CSV 不可变归档至 HDFS（阶段 I00）。

    若相同 `source_sha256` 与 `policy_version` 的批次已存在则复用批次 ID，
    同时校验已有 HDFS 归档的完整性，避免重复上传或覆盖不可变目录。

    Args:
        lease: 当前任务持有的资源租约对象。
        source: 本地源 CSV 文件路径。
        source_url: 可选的数据来源 URL。

    Returns:
        包含执行状态、批次 ID、运行 ID 及归档源文件信息的字典。
    """
    info = examine(source)
    db = lease.db
    lease.guard()
    with db.cursor() as q:
        q.execute(
            'SELECT * FROM data_batch WHERE source_sha256=%s AND policy_version=%s',
            (info['sha256'], POLICY),
        )
        batch = q.fetchone()
        if not batch:
            bid = str(uuid.uuid4())
            q.execute(
                'INSERT INTO data_batch('
                'batch_id,source_path,source_url,source_sha256,source_bytes,'
                'source_mtime,observed_at,policy_version,baseline_version,'
                'status,raw_rows,source_metadata,created_at,updated_at'
                ') VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                (
                    bid,
                    info['path'],
                    source_url,
                    info['sha256'],
                    info['bytes'],
                    datetime.fromisoformat(info['mtime'].replace('Z', '+00:00')).replace(
                        tzinfo=None
                    ),
                    now(),
                    POLICY,
                    BASELINE,
                    'RUNNING',
                    info['rows'],
                    encode(info),
                    now(),
                    now(),
                ),
            )
        else:
            bid = batch['batch_id']
    raw = f'{lease.config["hdfs"]["root"]}/raw/source_sha256={info["sha256"]}'
    raw_file = {
        'path': raw + '/source.csv',
        'sha256': info['sha256'],
        'bytes': info['bytes'],
        'rows': info['rows'],
    }

    def archive(storage, temp, local, run_id):
        """执行 HDFS 不可变归档写入或已有归档的完整性复核。"""
        if not storage.exists(raw):
            parent = str(Path(raw).parent)
            storage.mkdir(parent)
            staged = parent + '/.source-' + run_id + '.tmp'
            storage.mkdir(staged)
            try:
                storage.put(info['path'], staged + '/source.csv')
                if storage.digest(staged + '/source.csv') != (info['sha256'], info['bytes']):
                    raise ManifestError('Archived raw source differs')
                meta = dict(info, source_url=source_url)
                storage.write_json(staged + '/source.json', meta, local / 'source.json')
                storage.write_json(
                    staged + '/manifest.json',
                    {
                        'baseline_version': BASELINE,
                        'policy_version': POLICY,
                        'schema_version': '1.0',
                        'source': raw_file,
                        'source_metadata': meta,
                        'status': 'SUCCEEDED',
                    },
                    local / 'raw-manifest.json',
                )
                (local / 'raw_SUCCESS').touch()
                storage.put(local / 'raw_SUCCESS', staged + '/_SUCCESS')
                storage.rename(staged, raw)
            except BaseException:
                storage.command('-rm', '-r', '-f', staged, check=False)
                raise
        else:
            # 已存在目标归档时优先依据 _SUCCESS 与 manifest 快速校验，未通过则回退全量摘要核验
            verified = False
            if storage.exists(raw + '/_SUCCESS') and storage.exists(raw + '/manifest.json'):
                raw_manifest = storage.json(raw + '/manifest.json')
                src = raw_manifest.get('source', {})
                verified = (
                    raw_manifest.get('status') == 'SUCCEEDED'
                    and src.get('sha256') == info['sha256']
                    and src.get('bytes') == info['bytes']
                )
            if not verified and storage.digest(raw + '/source.csv') != (
                info['sha256'],
                info['bytes'],
            ):
                raise ManifestError('Immutable archive changed')
        storage.write_json(
            temp + '/source.json',
            dict(info, source_url=source_url, raw_path=raw_file['path']),
            local / 'stage-source.json',
        )
        return {'source': raw_file, 'counters': {'SOURCE': {'raw_rows': info['rows']}}}

    result = stage_run(
        lease,
        bid,
        'I00',
        [{k: info[k] for k in ('path', 'sha256', 'bytes', 'rows')}],
        {'source_url': source_url},
        archive,
    )
    with db.cursor() as q:
        q.execute(
            'UPDATE data_batch SET manifest_path=COALESCE(manifest_path,%s),updated_at=%s '
            'WHERE batch_id=%s',
            (str(Path(result['outputs'][0]['path']).parent / 'manifest.json'), now(), bid),
        )
    return {'status': 'SUCCEEDED', 'batch_id': bid, 'run_id': result['run_id'], 'source': raw_file}
