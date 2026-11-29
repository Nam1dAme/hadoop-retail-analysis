"""时序样本分片写入器、严格校验数据集读取器与跨分片微批次累积迭代器。"""
from pathlib import Path
import hashlib
import json
import numpy as np
from orchestration.common import atomic_json, ManifestError, sha, fingerprint

SPECS = {
    'as_of': ('<i8', ()),
    'length': ('u1', ()),
    'category': ('<u2', (128,)),
    'behavior': ('u1', (128,)),
    'hour': ('u1', (128,)),
    'gap': ('<f4', (128,)),
    'numeric': ('<f4', (14,)),
    'label': ('i1', ()),
    'history_event_count': ('<i8', ()),
    'cohort': ('u1', ()),
}


def _compute_sample_keys(shard_dir, indices, as_of_arr):
    """按给定行索引从用户偏移量与 as_of 时间戳即时派生 SHA-256 sample_key。

    Args:
        shard_dir: 分片目录 Path。
        indices: 需要派生键的局部行索引数组。
        as_of_arr: 当前分片的 as_of 时间戳数组。

    Returns:
        长度为 len(indices)、dtype 为 S64 的字节串数组。
    """
    offsets = np.load(shard_dir / 'user_offsets.npy', mmap_mode='r', allow_pickle=False)
    raw = (shard_dir / 'user_ids.utf8').read_bytes()
    out = np.empty(len(indices), dtype='S64')
    for j, idx in enumerate(indices):
        i = int(idx)
        user = raw[int(offsets[i]):int(offsets[i + 1])]
        out[j] = hashlib.sha256(
            user + b'|' + str(int(as_of_arr[i])).encode()
        ).hexdigest().encode()
    return out


def shard_sample_keys(shard_dir):
    """获取分片全量样本的 sample_key 数组，兼容旧版落盘 sample_key.npy 与按需派生格式。

    Args:
        shard_dir: 分片目录路径。

    Returns:
        dtype 为 S64 的样本键数组。
    """
    p = Path(shard_dir)
    key_path = p / 'sample_key.npy'
    if key_path.exists():
        return np.load(key_path, mmap_mode='r', allow_pickle=False)
    as_of = np.load(p / 'as_of.npy', mmap_mode='r', allow_pickle=False)
    return _compute_sample_keys(p, np.arange(len(as_of)), as_of)


class ShardWriter:
    """将样本流按固定容量切分为 memmap NumPy 分片并生成校验清单。"""

    def __init__(self, path, mean, std, capacity=32768):
        """初始化分片写入器与标准化参数。

        Args:
            path: 输出分片根目录（必须尚不存在）。
            mean: 14 维数值特征均值数组。
            std: 14 维数值特征标准差数组。
            capacity: 单分片最大行数，范围 [1, 32768]。
        """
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

    def _open(self):
        """创建新分片目录并预分配各特征列及用户 ID 偏移量的 memmap 缓冲区。"""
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
        """写入单条样本记录，并在分片满额时自动刷盘关闭。

        Args:
            row: 包含 SPECS 全部特征字段以及 user_id、可选 sample_key 的字典。
        """
        if self.current is None:
            self._open()
        n = self.index
        length = int(row['length'])
        assert 1 <= length <= 128
        if row['cohort'] not in ('SEEN_TRAIN', 'UNSEEN_TRAIN'):
            raise ManifestError('Unknown cohort')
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
        key = row.get('sample_key') or hashlib.sha256(
            raw + b'|' + str(int(row['as_of'])).encode()
        ).hexdigest()
        self.identities.update((key + '\n').encode())
        self.count += 1
        self.positives += row['label'] == 1
        self.zeros += row['label'] == 0
        self.seen += row['cohort'] == 'SEEN_TRAIN'
        self.index += 1
        if self.index == self.capacity:
            self._close()

    def _close(self):
        """刷盘关闭当前分片，将未满额的尾分片裁剪为真实行数并计算文件摘要。"""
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
            {
                'path': str(p.relative_to(self.path)),
                'sha256': sha(p),
                'bytes': p.stat().st_size,
            }
            for p in sorted(self.current.iterdir())
        ]
        self.shards.append({'directory': self.current.name, 'rows': n, 'files': files})
        self.current = None

    def finish(self):
        """关闭最后一个打开的分片并原子写入 manifest.json。

        Returns:
            包含样本计数、顺序哈希与各分片元数据的清单字典。
        """
        if self.current:
            self._close()
        m = {
            'schema_version': '1.0',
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
        """加载分片清单，并在 verify=True 时对每个分片的哈希、形状、值域与用户 ID 做全量校验。

        Args:
            path: 分片集根目录路径。
            verify: 是否执行严格完整性与不变量校验，默认 True。
        """
        self.path = Path(path)
        self.manifest = json.loads((self.path / 'manifest.json').read_text())
        if self.manifest.get('schema_version') != '1.0':
            raise ManifestError('Unknown sample schema')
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
                    k: np.load(p / (k + '.npy'), mmap_mode='r', allow_pickle=False)
                    for k in SPECS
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
                if not np.isin(
                    labels,
                    [-1] if self.path.name == 'FORECAST' else [0, 1],
                ).all():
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
                        expected = hashlib.sha256(
                            user + b'|' + str(int(arrays['as_of'][i])).encode()
                        ).hexdigest().encode()
                        if bytes(legacy_keys[i]) != expected:
                            raise ManifestError(
                                'Sample key does not match source user and anchor'
                            )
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

    def batches(self, batch_size=256, seed=42, epoch=0, shuffle=True, columns=None):
        """按分片流式产出批次字典，支持确定性洗牌与按列裁剪加载。

        Args:
            batch_size: 单批次行数。
            seed: 随机种子基数。
            epoch: 当前轮次编号，与 seed 共同决定洗牌排列。
            shuffle: 是否打乱分片顺序及片内行顺序。
            columns: 仅加载的列名集合；为 None 时加载全部特征与 sample_key。

        Yields:
            包含请求列的独立 NumPy 副本字典。
        """
        if batch_size < 1:
            raise ValueError('batch_size must be positive')
        rng = np.random.default_rng(seed + epoch)
        shards = list(self.manifest['shards'])
        if shuffle:
            rng.shuffle(shards)
        cols = (*SPECS, 'sample_key') if columns is None else tuple(columns)
        need_key = 'sample_key' in cols
        npy_cols = [k for k in cols if k != 'sample_key']
        for shard in shards:
            p = self.path / shard['directory']
            arrays = {
                k: np.load(p / (k + '.npy'), mmap_mode='r', allow_pickle=False)
                for k in npy_cols
            }
            key_path = p / 'sample_key.npy'
            has_legacy_key = need_key and key_path.exists()
            if has_legacy_key:
                arrays['sample_key'] = np.load(
                    key_path,
                    mmap_mode='r',
                    allow_pickle=False,
                )
            as_of_arr = (
                arrays['as_of']
                if 'as_of' in arrays
                else (
                    np.load(p / 'as_of.npy', mmap_mode='r', allow_pickle=False)
                    if need_key and not has_legacy_key
                    else None
                )
            )
            order = rng.permutation(shard['rows']) if shuffle else np.arange(shard['rows'])
            for start in range(0, len(order), batch_size):
                indices = order[start:start + batch_size]
                batch = {k: np.array(a[indices], copy=True) for k, a in arrays.items()}
                if need_key and not has_legacy_key:
                    batch['sample_key'] = _compute_sample_keys(p, indices, as_of_arr)
                yield batch


def training_groups(
    dataset,
    micro_batch=256,
    effective_batch=512,
    seed=42,
    epoch=0,
    columns=None,
):
    """跨分片累计到有效 batch；返回按真实样本数归一的每个 microbatch 权重。

    Args:
        dataset: TRAIN 分片数据集实例。
        micro_batch: 每次前向/反向传播的微批次大小。
        effective_batch: 梯度累积的目标有效批次大小。
        seed: 洗牌随机种子基数。
        epoch: 当前训练轮次。
        columns: 需要加载的列集合。

    Yields:
        (group, weights, total) 三元组，分别表示微批次列表、各微批次权重与累计样本数。
    """
    if dataset.path.name != 'TRAIN':
        raise ValueError('Training groups require TRAIN samples')
    if micro_batch < 1 or effective_batch < 1 or micro_batch > effective_batch:
        raise ValueError('Invalid batch sizes')
    group = []
    total = 0
    for batch in dataset.batches(micro_batch, seed, epoch, shuffle=True, columns=columns):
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
