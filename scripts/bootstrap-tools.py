#!/usr/bin/env python3
"""工具链初始化脚本：仅在 var/tools 内安装锁定版本的 Java 与 Hadoop，不覆盖系统安装。"""
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import urllib.parse

ROOT = Path(__file__).resolve().parents[1]
lock = json.loads((ROOT / 'config/toolchain.lock.json').read_text())

for name in ['java', 'hadoop']:
    spec = lock[name]
    target = ROOT / 'var/tools' / spec['directory']
    if target.exists():
        print(f'{name}: 已存在，使用check-environment及版本锁核验')
        continue

    downloads = ROOT / 'var/downloads'
    downloads.mkdir(parents=True, exist_ok=True)
    url_name = Path(urllib.parse.unquote(urllib.parse.urlparse(spec['url']).path)).name
    archive = downloads / url_name
    legacy_archive = downloads / f'{name}-locked.tar.gz'
    if not archive.exists() and legacy_archive.exists():
        archive = legacy_archive

    if not archive.exists():
        partial = downloads / f'{url_name}.partial'
        subprocess.run(
            ['curl', '--fail', '--location', '--retry', '2', '--output', str(partial), spec['url']],
            check=True,
        )
        partial.rename(archive)

    # Java 使用 SHA-256，Hadoop 使用 SHA-512 校验压缩包完整性
    algo = 'sha256' if name == 'java' else 'sha512'
    digest = hashlib.new(algo)
    with archive.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            digest.update(chunk)
    if digest.hexdigest() != spec[algo]:
        raise SystemExit(f'{name}: checksum mismatch')

    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as work:
        with tarfile.open(archive) as tar:
            tar.extractall(work, filter='data')
        children = list(Path(work).iterdir())
        if len(children) != 1 or not children[0].is_dir():
            raise SystemExit('Unexpected archive structure')
        children[0].rename(target)

    archive.unlink(missing_ok=True)
    print(f'{name}: installed and checksum verified')
