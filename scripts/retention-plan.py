#!/usr/bin/env python3
"""数据留存规划脚本（只读）：计算引用闭包与过期临时候选清单，不提供任何删除操作。"""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration.common import ROOT, atomic_json, encode, load
from orchestration.database import connect
from publication.retention import plan

config = load(ROOT / 'config/development.toml')
with connect(config, ROOT / 'var/secrets/reader.cnf') as db:
    result = plan(db, config)
atomic_json(ROOT / 'var/production/retention-plan.json', result)
print(encode(result))
