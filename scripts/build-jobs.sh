#!/usr/bin/env bash
# 编译项目 MapReduce Java 作业并打包为确定性 JAR（固定文件时间戳与权限）。
set -euo pipefail

source "$(dirname "$0")/dev-env.sh"
cd "$BEHAVIOR_ROOT"

rm -rf "$BEHAVIOR_ROOT/jobs/target/classes"

# 优先使用项目虚拟环境中的 Python，缺失时回退至系统 python3
PYTHON="$BEHAVIOR_ROOT/.venv/bin/python"
if [[ ! -x "$PYTHON" ]]; then
  PYTHON="$(command -v python3)"
fi

"$PYTHON" - <<'PY'
"""编译 Java 源码并以确定性元数据打包 behavior-jobs.jar。"""
from pathlib import Path
import os
import subprocess
import tempfile
import zipfile

root = Path.cwd()
target = root / 'jobs/target'
target.mkdir(exist_ok=True)
classpath = subprocess.check_output(['hadoop', 'classpath', '--glob'], text=True).strip()

with tempfile.TemporaryDirectory(dir=target) as work:
    sources = sorted((root / 'jobs/src/main/java/cn/behavior').glob('*.java'))
    subprocess.run(
        ['javac', '--release', '11', '-cp', classpath, '-d', work, *map(str, sources)],
        check=True,
    )
    tmp = target / 'behavior-jobs.tmp.jar'
    with zipfile.ZipFile(tmp, 'w', compression=zipfile.ZIP_STORED) as z:
        entries = {'META-INF/MANIFEST.MF': b'Manifest-Version: 1.0\n\n'}
        entries.update(
            {
                str(p.relative_to(work)): p.read_bytes()
                for p in sorted(Path(work).rglob('*.class'))
            }
        )
        # 固定归档条目的时间戳与权限位，保证相同源码产出一致的 JAR 哈希
        for name, data in sorted(entries.items()):
            entry = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            entry.external_attr = 0o644 << 16
            z.writestr(entry, data)
    os.replace(tmp, target / 'behavior-jobs.jar')

print(target / 'behavior-jobs.jar')
PY
