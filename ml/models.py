"""版本化的购买行为预测模型定义。

原始用户/商品 ID 绝不进入网络输入，仅使用离散类别特征、行为序列特征与标准化数值特征。
"""
import os

# 必须在导入 torch 前配置 CUBLAS 工作区以启用确定性计算。
os.environ.setdefault('CUBLAS_WORKSPACE_CONFIG', ':4096:8')

import random
import numpy as np
import torch
from torch import nn

FEATURES = ('category', 'behavior', 'hour', 'gap', 'numeric', 'length')


def seed_all(seed=42):
    """固定 Python、NumPy 与 PyTorch 的随机种子并开启确定性算法。

    Args:
        seed: 全局随机种子，默认 42。
    """
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(seed)
    torch.set_num_threads(4)
    torch.use_deterministic_algorithms(True)
    torch.backends.cudnn.benchmark = False
    torch.backends.cudnn.deterministic = True
    torch.backends.cuda.matmul.allow_tf32 = False
    torch.backends.cudnn.allow_tf32 = False


class Logistic(nn.Module):
    """仅基于 14 维标准化数值特征的逻辑回归基线模型。"""

    def __init__(self):
        super().__init__()
        self.linear = nn.Linear(14, 1)

    def forward(self, batch):
        """执行前向推理并返回未经过 Sigmoid 的 logits。"""
        return self.linear(batch['numeric']).squeeze(-1)


class BehaviorGRU(nn.Module):
    """融合行为序列 Embedding、时间间隔与静态数值特征的 GRU 序列模型。"""

    def __init__(self):
        super().__init__()
        self.category = nn.Embedding(16385, 16, padding_idx=0)
        self.behavior = nn.Embedding(5, 8, padding_idx=0)
        self.hour = nn.Embedding(25, 4, padding_idx=0)
        self.project = nn.Sequential(nn.Linear(29, 64), nn.ReLU())
        self.gru = nn.GRU(64, 64, batch_first=True)
        self.head = nn.Sequential(
            nn.Linear(78, 32),
            nn.ReLU(),
            nn.Dropout(.1),
            nn.Linear(32, 1),
        )

    def forward(self, batch):
        """对变长行为序列打包编码并与数值特征拼接，输出预测 logits。"""
        max_len = int(batch['length'].max().item())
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
            batch['length'].cpu(),
            batch_first=True,
            enforce_sorted=False,
        )
        # 打包后的 GRU 仅推进至每个样本的真实长度，最终隐状态自动忽略所有 PAD 位置。
        _, hidden = self.gru(packed)
        last = hidden.squeeze(0)
        return self.head(torch.cat((last, batch['numeric']), dim=-1)).squeeze(-1)


def make_model(algorithm):
    """根据算法标识实例化对应的可训练 PyTorch 模型。

    Args:
        algorithm: 算法名称，支持 'LOGISTIC' 或 'GRU'。

    Returns:
        初始化后的 nn.Module 实例。
    """
    if algorithm == 'LOGISTIC':
        return Logistic()
    if algorithm == 'GRU':
        return BehaviorGRU()
    raise ValueError('Unsupported trainable algorithm')


def tensors(batch, device, algorithm='GRU'):
    """将 NumPy 批次字典转换为目标设备上的 PyTorch Tensor 字典。

    Args:
        batch: 包含特征数组及可选 label 的字典。
        device: 目标 torch.device（CPU 或 CUDA）。
        algorithm: 算法类型，决定需要搬运的特征列集合。

    Returns:
        已转换类型并迁移至目标设备的 Tensor 字典。
    """
    keys = FEATURES if algorithm == 'GRU' else ('numeric',)
    result = {}
    for key in (*keys, 'label'):
        if key not in batch:
            continue
        dtype = torch.long if key in ('category', 'behavior', 'hour', 'length') else torch.float32
        value = torch.from_numpy(batch[key]).to(dtype=dtype)
        if device.type == 'cuda':
            value = value.pin_memory().to(device, non_blocking=True)
        result[key] = value
    return result
