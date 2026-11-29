"""编排层公共基础工具、异常层级、配置校验与指纹计算。"""

from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tomllib

ROOT = Path(__file__).resolve().parents[1]
BASELINE = 'UBA-DOC-1.0.0'
POLICY = 'behavior-v1'
# 数据集窗口的单一来源默认值；八锚点切分方案固定依赖 9 天位图，天数不可改变。
DATASET_START_DEFAULT = '2017-11-25'
DATASET_END_DEFAULT = '2017-12-03'  # 包含的最后一天
DATASET_DAYS = 9


class PipelineError(Exception):
    """管线执行异常基类，携带错误码与进程退出码。"""

    code = 'PIPELINE_FAILED'
    exit_code = 5


class ConfigError(PipelineError):
    """配置非法或基线不匹配异常。"""

    code = 'INVALID_CONFIG'
    exit_code = 2


class DependencyError(PipelineError):
    """外部依赖服务不可用异常。"""

    code = 'DEPENDENCY_UNAVAILABLE'
    exit_code = 3


class QualityError(PipelineError):
    """数据质量门禁未通过异常。"""

    code = 'QUALITY_GATE_FAILED'
    exit_code = 4


class LockBusy(PipelineError):
    """租约或并发任务锁被占用异常。"""

    code = 'LOCK_BUSY'
    exit_code = 6


class ManifestError(PipelineError):
    """产物 manifest 校验或守恒性校验失败异常。"""

    code = 'MANIFEST_INVALID'
    exit_code = 5


def now():
    """返回当前 UTC 时间（去除时区信息的 naive datetime）。"""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def stamp():
    """返回当前 UTC 时间的 ISO-8601 字符串（以 Z 结尾）。"""
    return datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')


def encode(value):
    """将对象编码为规范化、无 NaN、键有序的紧凑 JSON 字符串。"""
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(',', ':'),
        allow_nan=False,
    )


def fingerprint(value):
    """计算任意可序列化对象的规范化 JSON SHA-256 指纹。"""
    return hashlib.sha256(encode(value).encode()).hexdigest()


def sha(path):
    """分块流式计算本地文件的 SHA-256 十六进制摘要。"""
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda: f.read(4 * 1024 * 1024), b''):
            h.update(b)
    return h.hexdigest()


def atomic_json(path, value):
    """通过临时文件与 os.replace 原子写入 JSON 文件。"""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + '.tmp')
    tmp.write_text(encode(value) + '\n')
    os.replace(tmp, p)


def commit():
    """获取当前项目 Git 仓库的 HEAD 提交哈希。"""
    return subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()


def load(path):
    """加载并校验 TOML 运行配置，确保命名空间与工作目录安全隔离。

    Args:
        path: TOML 配置文件路径。

    Returns:
        校验并规范化 work_dir 后的配置字典。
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
    # 合成测试或基准测试必须与生产数据库、HDFS 根目录和工作目录严格隔离。
    if (c.get('synthetic', False) or c.get('benchmark', False)) and (
        c['database']['name'] == 'behavior_analytics'
        or root == '/behavior/v1'
        or work == ROOT / 'var/production'
    ):
        raise ConfigError('Synthetic/benchmark work requires isolated DB, HDFS and work_dir')
    return c


def dataset_window(config=None):
    """单一来源的数据集日期窗口。

    配置 [dataset] 的 end_date 是包含的最后一天；API/查询边界使用 exclusive_end（右开）。
    固定切分方案依赖 9 天位图与 2..9 相对日锚点，因此天数不属于可调参数。
    """
    if config is None:
        config = load(ROOT / 'config/development.toml')
    section = config.get('dataset', {}) or {}
    start = date.fromisoformat(str(section.get('start_date', DATASET_START_DEFAULT)))
    end = date.fromisoformat(str(section.get('end_date', DATASET_END_DEFAULT)))
    days = (end - start).days + 1
    if days != DATASET_DAYS:
        raise ConfigError(
            f'dataset window must span {DATASET_DAYS} days for the fixed split scheme, got {days}'
        )
    return dict(
        start=start,
        days=days,
        end=end,
        exclusive_end=end + timedelta(days=1),
        dates=[start + timedelta(days=d) for d in range(days)],
    )


def runtime_env():
    """构造注入本地 Java 11 与 Hadoop 3.4.2 工具链路径的环境变量字典。"""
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
        str(tools / 'java11/bin')
        + ':'
        + str(tools / 'hadoop-3.4.2/bin')
        + ':'
        + env['PATH']
    )
    return env


def process_start(pid):
    """读取 /proc/<pid>/stat 中进程启动时间戳（字段 22），用于识别 PID 复用。"""
    try:
        return Path(f'/proc/{pid}/stat').read_text().split(') ', 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def implementation_fingerprint():
    """计算 orchestration、ingest、ml 目录下所有 Python 源码的聚合指纹。"""
    paths = [
        p
        for folder in ('orchestration', 'ingest', 'ml')
        for p in (ROOT / folder).glob('*.py')
    ]
    return fingerprint({str(p.relative_to(ROOT)): sha(p) for p in sorted(paths)})
