"""样本分片读写、完整性校验与按分片 memmap 批次迭代器。"""

from pathlib import Path
import hashlib
import json

import numpy as np

from orchestration.common import atomic_json, ManifestError, sha, fingerprint
from .models import NUMERIC_DIM

SPECS = {
    'as_of': ('<i8', ()),
    'length': ('u1', ()),
    'category': ('<u2', (128,)),
    'behavior': ('u1', (128,)),
    'hour': ('u1', (128,)),
    'gap': ('<f4', (128,)),
    'numeric': ('<f4', (NUMERIC_DIM,)),
    'label': ('i1', ()),
    'history_event_count': ('<i8', ()),
    'cohort': ('u1', ()),
}
SEQUENCE_COLUMNS = ('category', 'behavior', 'hour', 'gap')


def _compute_sample_keys(offsets, raw, indices, as_of_arr):
    """按给定索引实时计算 `sha256(user_id|as_of)` 样本键数组。"""
    offsets = np.asarray(offsets)
    as_of_arr = np.asarray(as_of_arr)
    out = np.empty(len(indices), dtype='S64')
    for j, idx in enumerate(indices):
        i = int(idx)
        user = raw[int(offsets[i]):int(offsets[i + 1])]
        out[j] = hashlib.sha256(user + b'|' + str(int(as_of_arr[i])).encode()).hexdigest().encode()
    return out


def shard_sample_keys(shard_dir):
    """读取分片样本键；若无历史 `sample_key.npy` 文件则由用户 ID 与锚点实时派生。"""
    p = Path(shard_dir)
    key_path = p / 'sample_key.npy'
    if key_path.exists():
        return np.load(key_path, mmap_mode='r', allow_pickle=False)
    as_of = np.load(p / 'as_of.npy', mmap_mode='r', allow_pickle=False)
    offsets = np.load(p / 'user_offsets.npy', mmap_mode='r', allow_pickle=False)
    raw = (p / 'user_ids.utf8').read_bytes()
    return _compute_sample_keys(offsets, raw, np.arange(len(as_of)), as_of)


class ShardWriter:
    """将样本流按固定容量切分为列式 `.npy` 分片，并在关闭时写出校验清单。"""

    def __init__(self, path, mean, std, capacity=32768):
        """初始化分片写入目录、标准化参数及统计计数器。"""
        if not 1 <= capacity <= 32768:
            raise ValueError('shard capacity out of range')
        self.path = Path(path)
        self.path.mkdir(parents=True, exist_ok=False)
        self.mean = np.asarray(mean, dtype=np.float64)
        self.std = np.asarray(std, dtype=np.float64)
        self.capacity = capacity
        self.buffers = {}
        self.shards = []
        self.count = 0
        self.positives = 0
        self.zeros = 0
        self.seen = 0
        self.index = 0
        self.identities = hashlib.sha256()
        self.current = None
        if self.mean.shape != (NUMERIC_DIM,) or self.std.shape != (NUMERIC_DIM,):
            raise ValueError('Normalization width must match NUMERIC_DIM')

    def _open(self):
        """创建并映射下一个新分片目录的列缓冲区与用户 ID 偏移文件。"""
        self.current = self.path / f'shard-{len(self.shards):05}'
        self.current.mkdir()
        self.buffers = {
            k: np.lib.format.open_memmap(
                self.current / (k + '.npy'),
                mode='w+',
                dtype=dtype,
                shape=(self.capacity, *shape),
            )
            for k, (dtype, shape) in SPECS.items()
        }
        self.ids = (self.current / 'user_ids.utf8').open('wb')
        self.offsets = np.lib.format.open_memmap(
            self.current / 'user_offsets.npy',
            mode='w+',
            dtype='<i8',
            shape=(self.capacity + 1,),
        )
        self.offsets[0] = 0
        self.index = 0

    def add(self, row):
        """写入单条样本记录，执行数值标准化并在分片满额时自动封片。"""
        if self.current is None:
            self._open()
        n = self.index
        length = int(row['length'])
        assert 1 <= length <= 128
        if row['cohort'] not in ('SEEN_TRAIN', 'UNSEEN_TRAIN'):
            raise ManifestError('Unknown cohort')
        if len(row['numeric']) != NUMERIC_DIM:
            raise ManifestError('Numeric width mismatch')
        for k in SPECS:
            if k == 'numeric':
                v = (np.asarray(row[k], dtype=np.float64) - self.mean) / self.std
            elif k == 'cohort':
                v = 1 if row[k] == 'SEEN_TRAIN' else 0
            else:
                v = row[k]
            self.buffers[k][n] = v
        raw = row['user_id'].encode()
        self.ids.write(raw)
        self.offsets[n + 1] = self.offsets[n] + len(raw)
        key = (
            row.get('sample_key')
            or hashlib.sha256(raw + b'|' + str(int(row['as_of'])).encode()).hexdigest()
        )
        self.identities.update((key + '\n').encode())
        self.count += 1
        self.positives += row['label'] == 1
        self.zeros += row['label'] == 0
        self.seen += row['cohort'] == 'SEEN_TRAIN'
        self.index += 1
        if self.index == self.capacity:
            self._close()

    def _close(self):
        """刷新并裁剪尾分片到真实行数，计算文件摘要并登记到分片列表。"""
        n = self.index
        self.ids.close()
        # 尾分片也以实际 shape 发布；一次只重写一列，内存有界。
        for k, arr in list(self.buffers.items()):
            arr.flush()
            if n < self.capacity:
                target = self.current / (k + '.trim.npy')
                np.save(target, np.asarray(arr[:n]))
                del self.buffers[k]
                del arr
                target.replace(self.current / (k + '.npy'))
        self.offsets.flush()
        if n < self.capacity:
            target = self.current / 'offsets.trim.npy'
            np.save(target, np.asarray(self.offsets[:n + 1]))
            del self.offsets
            target.replace(self.current / 'user_offsets.npy')
        else:
            del self.offsets
        self.buffers.clear()
        files = [
            {'path': str(p.relative_to(self.path)), 'sha256': sha(p), 'bytes': p.stat().st_size}
            for p in sorted(self.current.iterdir())
        ]
        self.shards.append({'directory': self.current.name, 'rows': n, 'files': files})
        self.current = None

    def finish(self):
        """关闭未封片的缓冲区并原子写入 `manifest.json`，返回清单字典。"""
        if self.current:
            self._close()
        m = {
            'schema_version': '2.0',
            'rows': self.count,
            'positive_count': self.positives,
            'negative_count': self.zeros,
            'seen_count': self.seen,
            'unseen_count': self.count - self.seen,
            'sample_order_sha256': self.identities.hexdigest(),
            'shards': self.shards,
        }
        atomic_json(self.path / 'manifest.json', m)
        return m


class ShardDataset:
    """逐分片 mmap 数据集；顺序和片内排列确定，不对全量样本构建 Python 列表。"""

    def __init__(self, path, verify=True):
        """加载分片清单，并在 `verify=True` 时执行全列哈希、形状、取值与人群计数校验。"""
        self.path = Path(path)
        self.manifest = json.loads((self.path / 'manifest.json').read_text())
        version = self.manifest.get('schema_version')
        if version == '1.0':
            raise ManifestError('Legacy 14-dim sample cache is incompatible; regenerate v2 shards')
        if version != '2.0':
            raise ManifestError('Unknown sample schema: ' + str(version))
        if verify:
            count = positive = negative = seen = 0
            for shard in self.manifest['shards']:
                for f in shard['files']:
                    p = self.path / f['path']
                    if not p.resolve().is_relative_to(self.path.resolve()):
                        raise ManifestError('Unsafe shard file reference')
                    if sha(p) != f['sha256'] or p.stat().st_size != f['bytes']:
                        raise ManifestError('Sample shard changed')
                p = self.path / shard['directory']
                n = shard['rows']
                count += n
                if not 1 <= n <= 32768:
                    raise ManifestError('Invalid shard rows')
                arrays = {
                    k: np.load(p / (k + '.npy'), mmap_mode='r', allow_pickle=False) for k in SPECS
                }
                for k, (dtype, shape) in SPECS.items():
                    valid_dtypes = (
                        (np.dtype('<u2'), np.dtype('<i4'))
                        if k == 'category'
                        else (np.dtype(dtype),)
                    )
                    if arrays[k].shape != (n, *shape) or arrays[k].dtype not in valid_dtypes:
                        raise ManifestError('Shard shape/dtype mismatch: ' + k)
                legacy_key_path = p / 'sample_key.npy'
                legacy_keys = (
                    np.load(legacy_key_path, mmap_mode='r', allow_pickle=False)
                    if legacy_key_path.exists()
                    else None
                )
                if legacy_keys is not None and (
                    legacy_keys.shape != (n,) or legacy_keys.dtype != np.dtype('S64')
                ):
                    raise ManifestError('Shard shape/dtype mismatch: sample_key')
                lengths = arrays['length']
                if np.any((lengths < 1) | (lengths > 128)):
                    raise ManifestError('Invalid sequence lengths')
                padding = np.arange(128)[None, :] >= lengths[:, None]
                for k, maximum in [('category', 16384), ('behavior', 4), ('hour', 24)]:
                    x = arrays[k]
                    if np.any(x[padding] != 0) or np.any(x[~padding] < 1) or np.any(x > maximum):
                        raise ManifestError('Invalid sequence/padding: ' + k)
                if (
                    not np.isin(arrays['cohort'], [0, 1]).all()
                    or np.any(arrays['history_event_count'] < lengths)
                ):
                    raise ManifestError('Invalid sample population metadata')
                if not np.isfinite(arrays['numeric']).all() or not np.isfinite(arrays['gap']).all():
                    raise ManifestError('Non-finite feature')
                if (
                    np.any(arrays['gap'][padding] != 0)
                    or np.any((arrays['gap'] < 0) | (arrays['gap'] > 1))
                    or np.any(arrays['gap'][:, 0] != 0)
                ):
                    raise ManifestError('Invalid time gaps')
                labels = arrays['label']
                if not np.isin(labels, [-1] if self.path.name == 'FORECAST' else [0, 1]).all():
                    raise ManifestError('Invalid labels')
                positive += int(np.count_nonzero(labels == 1))
                negative += int(np.count_nonzero(labels == 0))
                seen += int(np.count_nonzero(arrays['cohort'] == 1))
                offsets = np.load(p / 'user_offsets.npy', mmap_mode='r', allow_pickle=False)
                if (
                    offsets.dtype != np.dtype('<i8')
                    or offsets.shape != (n + 1,)
                    or offsets[0] != 0
                    or np.any(np.diff(offsets) < 1)
                    or offsets[-1] != (p / 'user_ids.utf8').stat().st_size
                ):
                    raise ManifestError('Invalid ID offsets')
                raw = (p / 'user_ids.utf8').read_bytes()
                for i in range(n):
                    user = raw[offsets[i]:offsets[i + 1]]
                    if not 1 <= len(user) <= 20 or not user.isdigit():
                        raise ManifestError('Invalid source user ID')
                    if legacy_keys is not None:
                        expected = (
                            hashlib.sha256(
                                user + b'|' + str(int(arrays['as_of'][i])).encode()
                            )
                            .hexdigest()
                            .encode()
                        )
                        if bytes(legacy_keys[i]) != expected:
                            raise ManifestError('Sample key does not match source user and anchor')
            if 'seen_count' in self.manifest and (seen, count - seen) != (
                self.manifest['seen_count'],
                self.manifest['unseen_count'],
            ):
                raise ManifestError('Cohort counts differ')
            if (count, positive, negative) != (
                self.manifest['rows'],
                self.manifest['positive_count'],
                self.manifest['negative_count'],
            ):
                raise ManifestError('Shard population differs')

    def batches(
        self,
        batch_size=256,
        seed=42,
        epoch=0,
        shuffle=True,
        columns=None,
        *,
        bucket_by_length=False,
        trim_sequences=False,
    ):
        """按分片产出批字典，支持确定性打乱、按序列长度分桶与批内序列裁剪。"""
        if batch_size < 1:
            raise ValueError('batch_size must be positive')
        if bucket_by_length and not shuffle:
            raise ValueError('Length bucketing requires shuffled batches')
        rng = np.random.default_rng(seed + epoch)
        shards = list(self.manifest['shards'])
        if shuffle:
            rng.shuffle(shards)
        cols = (*SPECS, 'sample_key') if columns is None else tuple(columns)
        need_key = 'sample_key' in cols
        npy_cols = [k for k in cols if k != 'sample_key']
        for shard in shards:
            p = self.path / shard['directory']
            rows = shard['rows']
            arrays = {
                k: np.load(p / (k + '.npy'), mmap_mode='r', allow_pickle=False) for k in npy_cols
            }
            key_path = p / 'sample_key.npy'
            has_legacy_key = need_key and key_path.exists()
            if has_legacy_key:
                arrays['sample_key'] = np.load(key_path, mmap_mode='r', allow_pickle=False)
            if need_key and not has_legacy_key:
                as_of = arrays.get('as_of')
                if as_of is None:
                    as_of = np.load(p / 'as_of.npy', mmap_mode='r', allow_pickle=False)
                offsets = np.load(p / 'user_offsets.npy', mmap_mode='r', allow_pickle=False)
                raw_ids = (p / 'user_ids.utf8').read_bytes()
            lengths = arrays.get('length')
            if (trim_sequences or bucket_by_length) and lengths is None:
                lengths = np.load(p / 'length.npy', mmap_mode='r', allow_pickle=False)
            order = rng.permutation(rows) if shuffle else None
            starts = range(0, rows, batch_size)
            if bucket_by_length:
                # 稳定排序在长度相同的样本间保留已设种子的随机顺序。
                order = order[np.argsort(lengths[order], kind='stable')]
                starts = rng.permutation(list(starts)).tolist()
            for start in starts:
                end = min(start + batch_size, rows)
                indices = order[start:end] if shuffle else slice(start, end)
                width = int(lengths[indices].max()) if trim_sequences else None
                batch = {}
                for key, array in arrays.items():
                    if trim_sequences and key in SEQUENCE_COLUMNS:
                        array = array[:, :width]
                    # 花式索引已触发拷贝；顺序切片需显式复制为可写数组。
                    selected = array[indices]
                    batch[key] = selected if shuffle else np.array(selected, copy=True)
                if need_key and not has_legacy_key:
                    batch['sample_key'] = _compute_sample_keys(
                        offsets,
                        raw_ids,
                        indices if shuffle else range(start, end),
                        as_of,
                    )
                yield batch


def training_groups(
    dataset,
    micro_batch=256,
    effective_batch=512,
    seed=42,
    epoch=0,
    columns=None,
    **batch_options,
):
    """跨分片累计到有效 batch；返回按真实样本数归一化的每个 micro-batch 权重。"""
    if dataset.path.name != 'TRAIN':
        raise ValueError('Training groups require TRAIN samples')
    if micro_batch < 1 or effective_batch < 1 or micro_batch > effective_batch:
        raise ValueError('Invalid batch sizes')
    group = []
    total = 0
    for batch in dataset.batches(
        micro_batch,
        seed,
        epoch,
        shuffle=True,
        columns=columns,
        **batch_options,
    ):
        if not group and len(batch['label']) == effective_batch:
            yield [batch], [1.0], effective_batch
            continue
        offset = 0
        n = len(batch['label'])
        while offset < n:
            take = min(n - offset, effective_batch - total)
            group.append({k: v[offset:offset + take] for k, v in batch.items()})
            total += take
            offset += take
            if total == effective_batch:
                yield group, [len(x['label']) / total for x in group], total
                group = []
                total = 0
    if group:
        yield group, [len(x['label']) / total for x in group], total
