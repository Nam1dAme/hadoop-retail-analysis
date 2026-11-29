"""HDFS 文件操作封装、SequenceFile 检查/导出与 YARN 作业提交控制模块。"""

import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time
import urllib.error
import urllib.request

from .common import LockBusy, ManifestError, PipelineError, ROOT, encode, runtime_env
from .webhdfs import WebHdfs

JAR = ROOT / 'jobs/target/behavior-jobs.jar'


class Hdfs:
    """结合 WebHDFS 与 Hadoop CLI 的安全 HDFS 客户端封装。"""

    def __init__(self, config, lease=None):
        self.config = config
        self.lease = lease
        self.env = runtime_env()
        self.webhdfs = WebHdfs.from_config(config)

    def command(self, *args, check=True):
        """执行 `hdfs dfs` 子命令并在调用前执行租约守卫检查。"""
        if self.lease:
            self.lease.guard()
        p = subprocess.run(
            ['hdfs', 'dfs', '-fs', self.config['hdfs']['uri'], *map(str, args)],
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if check and p.returncode:
            raise PipelineError(
                'HDFS command failed: ' + p.stderr.decode(errors='replace')[-1200:]
            )
        return p

    def exists(self, p):
        """检查 HDFS 路径是否存在；优先走轻量 WebHDFS，失败时回退至 CLI。"""
        if self.lease:
            self.lease.guard()
        try:
            return self.webhdfs.exists(p)
        except (urllib.error.URLError, OSError):
            return self.command('-test', '-e', p, check=False).returncode == 0

    def json(self, p):
        """读取并解析 HDFS 上的 JSON 文件；优先走 WebHDFS，失败时回退至 CLI。"""
        if self.lease:
            self.lease.guard()
        try:
            return json.loads(self.webhdfs.read_bytes(p))
        except (urllib.error.URLError, OSError):
            return json.loads(self.command('-cat', p).stdout)

    def mkdir(self, p):
        """递归创建 HDFS 目录。"""
        self.command('-mkdir', '-p', p)

    def put(self, local, remote):
        """上传本地文件或目录至目标 HDFS 路径。"""
        self.command('-put', local, remote)

    def rename(self, src, dst):
        """原子重命名 HDFS 路径，若目标已存在则拒绝覆盖以保障不可变性。"""
        if self.exists(dst):
            raise ManifestError('Refuse overwrite of immutable HDFS output')
        self.command('-mv', src, dst)

    def write_json(self, p, value, local):
        """先将规范化 JSON 写入本地文件，再上传至目标 HDFS 路径。"""
        local = Path(local)
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_text(encode(value) + '\n')
        self.put(local, p)

    def digest(self, p):
        """流式读取 HDFS 文件并返回 `(sha256_hex, byte_count)`。"""
        h = hashlib.sha256()
        n = 0
        with subprocess.Popen(
            ['hdfs', 'dfs', '-cat', p],
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        ) as process:
            while b := process.stdout.read(4 * 1024 * 1024):
                if self.lease:
                    self.lease.guard()
                h.update(b)
                n += len(b)
            if process.wait() != 0:
                raise PipelineError('Cannot verify archived source')
        return h.hexdigest(), n

    def inspect(self, path):
        """调用 Java 工具类 `cn.behavior.Files inspect` 递归检查目录文件元信息。"""
        p = subprocess.run(
            [
                'hadoop',
                'jar',
                str(JAR),
                'cn.behavior.Files',
                '-Dfs.defaultFS=' + self.config['hdfs']['uri'],
                'inspect',
                path,
            ],
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if p.returncode:
            raise ManifestError(
                'Cannot inspect HDFS output: ' + p.stderr.decode(errors='replace')[-1000:]
            )
        rows = [json.loads(line) for line in p.stdout.decode().splitlines()]
        if len(rows) > 10000:
            raise ManifestError('Output exceeds 10000 files')
        return sorted(rows, key=lambda x: x['path'])

    def dump(self, files):
        """调用 `cn.behavior.Files dump` 逐行流式导出一个或多个 SequenceFile 记录。"""
        paths = [f['path'] if isinstance(f, dict) else f for f in files]
        if not paths:
            return
        log = Path(self.config['paths']['work_dir']) / 'dump-errors.log'
        log.parent.mkdir(parents=True, exist_ok=True)
        with log.open('ab') as err:
            p = subprocess.Popen(
                [
                    'hadoop',
                    'jar',
                    str(JAR),
                    'cn.behavior.Files',
                    '-Dfs.defaultFS=' + self.config['hdfs']['uri'],
                    'dump',
                    paths[0],
                ],
                env=self.env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=err,
                text=True,
            )
            try:
                p.stdin.write('\n'.join(paths) + '\n')
                p.stdin.close()
                for i, line in enumerate(p.stdout):
                    if self.lease and i % 1024 == 0:
                        self.lease.guard()
                    yield line.rstrip('\n')
                if p.wait() != 0:
                    raise PipelineError('SequenceFile dump failed, see dump-errors.log')
            finally:
                p.stdout.close()
                if p.poll() is None:
                    p.terminate()
                    try:
                        p.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        p.kill()
                        p.wait()


def application(config, app_id):
    """通过 YARN ResourceManager REST API 查询单个应用的实时状态；404 时返回 None。"""
    base = config.get('yarn', {}).get('api', 'http://127.0.0.1:18088')
    try:
        with urllib.request.urlopen(base + '/ws/v1/cluster/apps/' + app_id, timeout=5) as r:
            return json.load(r)['app']
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def discover(config, name):
    """在带有 `behavior` 标签的 YARN 应用列表中按精确名称查找匹配应用。"""
    base = config.get('yarn', {}).get('api', 'http://127.0.0.1:18088')
    with urllib.request.urlopen(
        base + '/ws/v1/cluster/apps?applicationTags=behavior', timeout=5
    ) as r:
        apps = json.load(r).get('apps') or {}
    return [x for x in apps.get('app', []) if x['name'] == name]


def run_job(stage, inputs, output, params, lease, log, update_app):
    """提交 MapReduce 作业、实时追踪 Application ID，并在异常时安全终止进程与 YARN 应用。

    Args:
        stage: 作业阶段标识（如 J01..J06）。
        inputs: 输入文件描述字典列表（读取其中的 `path` 字段）。
        output: HDFS 暂存输出目录路径。
        params: 作业运行参数（包含 run_id、reducers、可选 jar_path 等）。
        lease: 当前任务持有的资源租约对象。
        log: 本地驱动日志文件路径。
        update_app: 首次观测到新 YARN Application ID 时的登记回调。

    Returns:
        观测到的 YARN Application ID（未观测到时为 None）。
    """
    args = [
        'hadoop',
        'jar',
        params.get('jar_path', str(JAR)),
        'cn.behavior.Jobs',
        f'-Dbehavior.run.id={params["run_id"]}',
        f'-Dbehavior.reducers={params["reducers"]}',
    ]
    if params.get('source_sha256'):
        args.append('-Dbehavior.source.sha256=' + params['source_sha256'])
    if stage == 'J01' and params.get('split_bytes'):
        args.append('-Dbehavior.split.bytes=' + str(params['split_bytes']))
    inject = lease.config.get('synthetic', False) and os.environ.get('BEHAVIOR_TEST_FAIL_STAGE') == stage
    if inject:
        args.append('-Dbehavior.test.fail.mapper=true')
    args += [
        '-Dfs.defaultFS=' + lease.config['hdfs']['uri'],
        '-Dmapreduce.job.tags=behavior',
        stage,
        ','.join(x['path'] for x in inputs),
        output,
    ]
    log = Path(log)
    log.parent.mkdir(parents=True, exist_ok=True)
    app_id = None
    with log.open('w') as out, log.open() as watch:
        if inject:
            out.write('TEST_INJECTION: isolated mapper failure\n')
            out.flush()
        p = subprocess.Popen(
            args,
            env=runtime_env(),
            stdout=out,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        buffer = ''
        try:
            while True:
                lease.guard()
                buffer = (buffer + watch.read())[-65536:]
                ids = re.findall(r'application_\d+_\d+', buffer)
                if ids and ids[-1] != app_id:
                    app_id = ids[-1]
                    update_app(app_id)
                if p.poll() is not None:
                    break
                time.sleep(0.5)
            if p.returncode:
                raise PipelineError(f'{stage} failed; inspect {log}')
        except BaseException as error:
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    os.killpg(p.pid, signal.SIGKILL)
                    p.wait()
            if app_id:
                terminal = False
                killed = False
                for retry in range(30):
                    try:
                        info = application(lease.config, app_id)
                    except Exception as state_error:
                        raise LockBusy('Application terminal state unconfirmed') from state_error
                    if info and info['state'] in ('FINISHED', 'FAILED', 'KILLED'):
                        terminal = True
                        break
                    # 非零退出可比 RM 终态早到达，先允许 AM 完成注销；取消则及时终止。
                    if not killed and (retry >= 10 or isinstance(error, LockBusy)):
                        try:
                            subprocess.run(
                                ['yarn', 'application', '-kill', app_id],
                                env=runtime_env(),
                                stdout=out,
                                stderr=out,
                                timeout=30,
                            )
                        except subprocess.TimeoutExpired:
                            raise LockBusy('Application cancellation unconfirmed') from None
                        killed = True
                    time.sleep(0.5)
                if not terminal:
                    raise LockBusy('Application terminal state unconfirmed')
            raise
    return app_id
