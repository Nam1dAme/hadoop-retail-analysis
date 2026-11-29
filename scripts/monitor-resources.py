#!/usr/bin/env python3
"""只读资源采样脚本：按固定间隔采集内存、磁盘、GPU 及核心进程 RSS 并以 JSONL 追加落盘。"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from orchestration.resources import host_free_bytes

stop = False


def finish(*args):
    """信号处理函数：收到 SIGTERM/SIGINT 时置位停止标志以优雅退出。"""
    global stop
    stop = True


signal.signal(signal.SIGTERM, finish)
signal.signal(signal.SIGINT, finish)

p = argparse.ArgumentParser()
p.add_argument('--interval', type=float, default=5)
p.add_argument(
    '--output',
    type=Path,
    default=ROOT / 'var/production/resource-telemetry.jsonl',
)
args = p.parse_args()
args.output.parent.mkdir(parents=True, exist_ok=True)

with args.output.open('a', buffering=1) as out:
    while not stop:
        started = time.monotonic()
        mem = {
            k.rstrip(':'): int(v.split()[0]) * 1024
            for k, v in (
                line.split(None, 1)
                for line in Path('/proc/meminfo').read_text().splitlines()
            )
        }
        record = dict(
            observed_at=datetime.now(timezone.utc).isoformat(),
            mem_available=mem['MemAvailable'],
            swap_used=mem['SwapTotal'] - mem['SwapFree'],
            linux_free=shutil.disk_usage(ROOT).free,
        )
        swap = {
            key: int(value)
            for key, value in (
                line.split() for line in Path('/proc/vmstat').read_text().splitlines()
            )
            if key in ('pswpin', 'pswpout')
        }
        record.update(swap)
        record['host_free'] = host_free_bytes()

        # 采样 GPU 显存、利用率、温度与功耗；不可用时显式记录为 None
        try:
            result = subprocess.run(
                [
                    '/usr/lib/wsl/lib/nvidia-smi',
                    '--query-gpu=memory.total,memory.used,utilization.gpu,temperature.gpu,power.draw',
                    '--format=csv,noheader,nounits',
                ],
                capture_output=True,
                text=True,
                timeout=3,
            )
            if result.returncode:
                raise OSError('nvidia-smi returned nonzero')
            values = [
                float(x.strip())
                if x.strip() not in ('[N/A]', 'N/A', '[Not Supported]')
                else None
                for x in result.stdout.split(',')
            ]
            record['gpu'] = dict(
                zip(
                    ('total_mib', 'used_mib', 'utilization_percent', 'temperature_c', 'power_watts'),
                    values,
                )
            )
        except (OSError, ValueError, subprocess.TimeoutExpired):
            record['gpu'] = None

        # 采样数据库、API 与 UI 三个常驻进程的常驻内存（VmRSS）
        pid_targets = [
            ('database', ROOT / 'var/mariadb/server.pid'),
            ('api', ROOT / 'var/run/web/api.json'),
            ('ui', ROOT / 'var/run/web/ui.json'),
        ]
        for label, pid_file in pid_targets:
            try:
                raw = pid_file.read_text()
                pid = int(json.loads(raw)['pid']) if pid_file.suffix == '.json' else int(raw)
                status = Path(f'/proc/{pid}/status').read_text()
                rss_kib = int(
                    next(x.split()[1] for x in status.splitlines() if x.startswith('VmRSS:'))
                )
                record[label + '_rss_bytes'] = rss_kib * 1024
            except (OSError, ValueError, KeyError, StopIteration):
                record[label + '_rss_bytes'] = None

        out.write(json.dumps(record, separators=(',', ':')) + '\n')
        deadline = started + args.interval
        while not stop and time.monotonic() < deadline:
            time.sleep(min(0.2, max(0, deadline - time.monotonic())))
