#!/usr/bin/env python3
"""在全局重任务租约保护下运行完整的 M4 模型训练实验。"""
import argparse
from pathlib import Path
import subprocess
import sys

# 确保从项目根目录导入本地编排与机器学习模块
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orchestration.common import ROOT, load, encode
from orchestration.database import require_current
from orchestration.control import Lease
from ml.experiment import run_experiment


def main():
    """解析命令行参数，校验工作区干净后执行 M4 正式训练实验。"""
    parser = argparse.ArgumentParser()
    parser.add_argument(
        '--samples',
        type=Path,
        default=ROOT / 'var/production/samples.json',
    )
    args = parser.parse_args()

    # 正式训练前要求 Git 工作区无未提交变更，确保实验可追溯
    if subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT).strip():
        raise SystemExit('Commit implementation changes before formal training')

    config = load(ROOT / 'config/development.toml')
    with Lease(config, ROOT / 'var/secrets/writer.cnf') as lease:
        require_current(lease.db)
        result = run_experiment(lease, args.samples)
        print(
            encode(
                {
                    'status': result['status'],
                    'experiment_id': result['experiment_id'],
                    'selected_model_id': result['selected_model_id'],
                }
            )
        )


if __name__ == '__main__':
    main()
