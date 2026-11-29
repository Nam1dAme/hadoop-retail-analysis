"""版本化购买行为预测模型定义；原始用户/商品 ID 绝不进入神经网络。"""

import os

# 必须在导入 torch 前设置 cuBLAS 确定性工作空间环境变量。
os.environ.setdefault('CUBLAS_WORKSPACE_CONFIG', ':4096:8')

import random

import numpy as np
import torch
from torch import nn

FEATURES = ('category', 'behavior', 'hour', 'gap', 'numeric', 'length')
NUMERIC_DIM = 20
GRU_LAYERS = 2
GRU_HIDDEN = 128
INPUT_DTYPES = {
    'category': torch.int32,
    'behavior': torch.int32,
    'hour': torch.int32,
    'length': torch.int64,
}
# RULE 基线使用的原始（反标准化后）数值特征维：48 小时加购/购买/收藏及 log1p(未加购即购买商品数)。
RULE_DIMS = (10, 9, 11, 18)


def rule_group_codes(numeric, mean, std):
    """将标准化数值特征映射为 16 组规则编码（cart/buy/fav/other 对应 8/4/2/1 位）。

    Args:
        numeric: 标准化后的二维数值特征数组。
        mean: 训练集均值向量。
        std: 训练集标准差向量。

    Returns:
        形状为 `(N,)` 的 `int64` 组编码数组，取值范围 `[0, 15]`。
    """
    raw = (
        np.asarray(numeric, dtype=np.float64) * np.asarray(std, dtype=np.float64)
        + np.asarray(mean, dtype=np.float64)
    )
    # log1p(count) 在 count=0 时为 0，其余情况 >= log(2)；取中点阈值以吸收 float32 往返误差。
    signals = raw[:, RULE_DIMS] > 0.5 * np.log(2.0)
    return (
        signals[:, 0].astype(np.int64) * 8
        + signals[:, 1].astype(np.int64) * 4
        + signals[:, 2].astype(np.int64) * 2
        + signals[:, 3].astype(np.int64)
    )


def rule_scores(numeric, rule, mean=None, std=None):
    """按规则编码查表返回各样本对应的训练集经验正例率。

    Args:
        numeric: 标准化后的二维数值特征数组。
        rule: 规则配置字典（含 `'table'` 键）或直接为 16 组编码映射表。
        mean: 可选均值向量；缺省时从 `rule['mean']` 读取。
        std: 可选标准差向量；缺省时从 `rule['std']` 读取。

    Returns:
        形状为 `(N,)` 的 `float64` 预测分数数组。
    """
    table = rule['table'] if isinstance(rule, dict) and 'table' in rule else rule
    if mean is None or std is None:
        mean, std = rule['mean'], rule['std']
    values = np.asarray([table[f'{code:04b}'] for code in range(16)], dtype=np.float64)
    return values[rule_group_codes(numeric, mean, std)]


def seed_all(seed=42, deterministic=False):
    """统一固定 Python、NumPy 与 PyTorch 随机种子及后端确定性配置。"""
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)
    torch.set_num_threads(4)
    torch.use_deterministic_algorithms(deterministic)
    torch.backends.cudnn.benchmark = not deterministic
    torch.backends.cudnn.deterministic = deterministic
    torch.backends.cuda.matmul.allow_tf32 = not deterministic
    torch.backends.cudnn.allow_tf32 = not deterministic


class Logistic(nn.Module):
    """基于 20 维数值特征的逻辑回归基线模型。"""

    def __init__(self):
        """初始化单层线性分类头。"""
        super().__init__()
        self.linear = nn.Linear(NUMERIC_DIM, 1)

    def forward(self, batch):
        """输出每个样本的未归一化 logit。"""
        return self.linear(batch['numeric']).squeeze(-1)


class BehaviorGRU(nn.Module):
    """融合行为序列嵌入与数值统计特征的多层 GRU 购买预测模型。"""

    def __init__(self, hidden_size=GRU_HIDDEN, num_layers=GRU_LAYERS, dropout=0.1):
        """初始化序列嵌入层、投影层、多层 GRU 与融合分类头。"""
        super().__init__()
        self.hidden_size = hidden_size
        self.num_layers = num_layers
        self.category = nn.Embedding(16385, 16, padding_idx=0)
        self.behavior = nn.Embedding(5, 8, padding_idx=0)
        self.hour = nn.Embedding(25, 4, padding_idx=0)
        self.project = nn.Sequential(
            nn.Linear(29, hidden_size),
            nn.LayerNorm(hidden_size),
            nn.ReLU(),
        )
        self.gru = nn.GRU(
            hidden_size,
            hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=dropout if num_layers > 1 else 0.0,
        )
        self.head = nn.Sequential(
            nn.Linear(hidden_size + NUMERIC_DIM, 64),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(64, 1),
        )

    def forward(self, batch):
        """按真实序列长度打包计算 GRU 末层隐状态并与数值特征拼接输出 logit。"""
        lengths = batch['length'].cpu()
        max_len = int(lengths.max())
        sequence = torch.cat(
            (
                self.category(batch['category'][:, :max_len]),
                self.behavior(batch['behavior'][:, :max_len]),
                self.hour(batch['hour'][:, :max_len]),
                batch['gap'][:, :max_len].unsqueeze(-1),
            ),
            dim=-1,
        )
        projected = self.project(sequence)
        packed = nn.utils.rnn.pack_padded_sequence(
            projected,
            lengths,
            batch_first=True,
            enforce_sorted=False,
        )
        # 打包后的 GRU 在每个样本真实长度处停止，末态隐向量完全不受 PAD 影响。
        _, hidden = self.gru(packed)
        last = hidden[-1]
        return self.head(torch.cat((last, batch['numeric']), dim=-1)).squeeze(-1)


def make_model(algorithm):
    """根据算法名称构造对应的可训练 PyTorch 模型实例。"""
    if algorithm == 'LOGISTIC':
        return Logistic()
    if algorithm == 'GRU':
        return BehaviorGRU()
    raise ValueError('Unsupported trainable algorithm')


def tensor_columns(batch, algorithm):
    """按算法所需输入列依次产出 `(列名, NumPy 数组, 目标张量 dtype)`。"""
    keys = FEATURES if algorithm == 'GRU' else ('numeric',)
    for key in (*keys, 'label'):
        if key in batch:
            yield key, batch[key], INPUT_DTYPES.get(key, torch.float32)


def tensors(batch, device, algorithm='GRU'):
    """将批次 NumPy 字典转换为目标设备上的 PyTorch 张量字典。"""
    result = {}
    for key, array, dtype in tensor_columns(batch, algorithm):
        value = torch.from_numpy(array).to(dtype=dtype)
        # pack_padded_sequence 需要 CPU 上的长度张量，避免 GPU 到 CPU 同步等待。
        if device.type == 'cuda' and key != 'length':
            value = value.pin_memory().to(device, non_blocking=True)
        result[key] = value
    return result
