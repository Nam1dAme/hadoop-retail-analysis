"""WSL 宿主机物理卷可用空间探测（区别于虚拟 ext4 磁盘剩余空间）。"""

import json
from pathlib import Path
import re
import subprocess
import threading
import time

from .common import ROOT

_lock = threading.Lock()
_cached = None


def host_free_bytes():
    """查询并缓存（30 秒）宿主机物理卷可用字节数；非 WSL 环境或查询失败时返回 None。"""
    global _cached
    with _lock:
        now_m = time.monotonic()
        if _cached is not None and now_m - _cached[0] < 30:
            return _cached[1]
        executable = Path('/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe')
        result = None
        try:
            if executable.is_file():
                source = json.loads((ROOT / 'config/environment.lock.json').read_text())[
                    'host_storage'
                ][0]['host_volume']
                letter = source[0].upper()
                if re.fullmatch('[A-Z]', letter):
                    command = "[System.IO.DriveInfo]::new('" + letter + ":\\').AvailableFreeSpace"
                    p = subprocess.run(
                        [str(executable), '-NoProfile', '-NonInteractive', '-Command', command],
                        capture_output=True,
                        text=True,
                        timeout=5,
                    )
                    if p.returncode == 0:
                        result = int(p.stdout.strip())
        except (OSError, ValueError, KeyError, IndexError, subprocess.TimeoutExpired):
            pass
        _cached = (now_m, result)
        return result
