#!/usr/bin/env python3
"""备份恢复脚本：持有资源租约并从备份中执行发布数据与数据库恢复。"""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration.common import ROOT, encode, load
from orchestration.control import Lease
from publication.recovery import restore

with Lease(load(ROOT / 'config/development.toml'), ROOT / 'var/secrets/writer.cnf') as lease:
    result = restore(lease)
    print(encode(result))
