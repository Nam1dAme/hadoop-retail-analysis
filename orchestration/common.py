"""编排层公共常量、异常体系、配置加载与摘要工具。"""

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tomllib

ROOT = Path(__file__).resolve().parents[1]
BASELINE = 'UBA-DOC-1.0.0'
POLICY = 'behavior-v1'


class PipelineError(Exception):
    """编排流水线基础异常，携带标准化错误码与进程退出码。"""

    code = 'PIPELINE_FAILED'
    exit_code = 5


class ConfigError(PipelineError):
    """配置或参数不合法异常。"""

    code = 'INVALID_CONFIG'
    exit_code = 2


class DependencyError(PipelineError):
    """外部依赖（如 JAR、HDFS、数据库）不可用异常。"""

    code = 'DEPENDENCY_UNAVAILABLE'
    exit_code = 3


class QualityError(PipelineError):
    """数据质量门禁未通过异常。"""

    code = 'QUALITY_GATE_FAILED'
    exit_code = 4


class LockBusy(PipelineError):
    """全局重任务锁被占用或租约失效异常。"""

    code = 'LOCK_BUSY'
    exit_code = 6


class ManifestError(PipelineError):
    """清单、归档或产物一致性校验失败异常。"""

    code = 'MANIFEST_INVALID'
    exit_code = 5


def now():
    """返回当前 UTC 无时区信息（naive）时间戳，用于数据库存储。"""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def stamp():
    """返回 ISO-8601 格式的 UTC 时间字符串（以 Z 结尾）。"""
    return datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')


def encode(value):
    """将对象规范化序列化为紧凑、键有序且禁止 NaN 的 JSON 字符串。"""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(',', ':'),
        allow_nan=False,
    )


def fingerprint(value):
    """对任意可 JSON 序列化对象计算规范化 SHA-256 指纹。"""
    return hashlib.sha256(encode(value).encode()).hexdigest()


def sha(path):
    """流式计算本地文件的 SHA-256 十六进制摘要。"""
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda: f.read(4 * 1024 * 1024), b''):
            h.update(b)
    return h.hexdigest()


def atomic_json(path, value):
    """以写入临时文件再原子替换的方式落盘 JSON 文件。"""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + '.tmp')
    tmp.write_text(encode(value) + '\n')
    os.replace(tmp, p)


def commit():
    """获取当前 Git 仓库 HEAD 提交哈希。"""
    return subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()


def load(path):
    """加载并校验 TOML 运行时配置，规范化工作目录并强制隔离测试环境。

    Args:
        path: TOML 配置文件路径。

    Returns:
        校验通过的配置字典。
    """
    c = tomllib.loads(Path(path).read_text())
    if c.get('baseline_version') != BASELINE:
        raise ConfigError('Baseline mismatch')
    import re

    if not re.fullmatch('[A-Za-z_][A-Za-z0-9_]{0,63}', c['database']['name']):
        raise ConfigError('Invalid database name')
    root = c['hdfs']['root']
    if not root.startswith('/') or any(x in root for x in ('..', ',', '\n')):
        raise ConfigError('Unsafe HDFS namespace')
    raw_work = c.get('paths', {}).get('work_dir')
    work = Path(raw_work) if raw_work else (ROOT / 'var/production')
    if not work.is_absolute():
        work = ROOT / work
    work = work.resolve()
    if not work.is_relative_to(ROOT / 'var'):
        raise ConfigError('work_dir must be inside project var')
    c['paths'] = {'work_dir': str(work)}
    # 合成或基准测试必须与生产数据库、HDFS 命名空间和工作目录完全隔离
    if (c.get('synthetic', False) or c.get('benchmark', False)) and (
        c['database']['name'] == 'behavior_analytics'
        or root == '/behavior/v1'
        or work == ROOT / 'var/production'
    ):
        raise ConfigError('Synthetic/benchmark work requires isolated DB, HDFS and work_dir')
    return c


def runtime_env():
    """构造包含项目本地 Java 11 与 Hadoop 3.4.2 路径的子进程环境变量字典。"""
    env = dict(os.environ)
    tools = ROOT / 'var/tools'
    env.update(
        BEHAVIOR_ROOT=str(ROOT),
        JAVA_HOME=str(tools / 'java11'),
        HADOOP_HOME=str(tools / 'hadoop-3.4.2'),
        HADOOP_CONF_DIR=str(ROOT / 'config/hadoop'),
    )
    for name in (
        'HADOOP_COMMON_HOME',
        'HADOOP_HDFS_HOME',
        'HADOOP_MAPRED_HOME',
        'HADOOP_YARN_HOME',
    ):
        env[name] = env['HADOOP_HOME']
    env['PATH'] = (
        str(tools / 'java11/bin') + ':' + str(tools / 'hadoop-3.4.2/bin') + ':' + env['PATH']
    )
    return env


def process_start(pid):
    """读取 `/proc/<pid>/stat` 中的进程启动时钟滴答值，用于区分 PID 复用。"""
    try:
        return Path(f'/proc/{pid}/stat').read_text().split(') ', 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def implementation_fingerprint():
    """计算 orchestration、ingest、ml 目录下全部 Python 源码的聚合指纹。"""
    paths = [p for folder in ('orchestration', 'ingest', 'ml') for p in (ROOT / folder).glob('*.py')]
    return fingerprint({str(p.relative_to(ROOT)): sha(p) for p in sorted(paths)})
