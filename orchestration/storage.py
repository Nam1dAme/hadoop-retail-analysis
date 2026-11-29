"""HDFS 存储客户端封装、SequenceFile 巡检与流式导出、以及 YARN 作业提交管理。"""

import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time
import urllib.request
import urllib.error

from .common import ROOT, dataset_window, runtime_env, PipelineError, ManifestError, LockBusy, encode
from .webhdfs import WebHdfs

JAR = ROOT / 'jobs/target/behavior-jobs.jar'


def dataset_properties(config):
    """将配置中的数据集窗口传给所有 Hadoop 作业与 Files 工具。"""
    window = dataset_window(config)
    return [
        f'-Dbehavior.dataset.start={window["start"].isoformat()}',
        f'-Dbehavior.dataset.days={window["days"]}',
    ]


class Hdfs:
    """面向编排层的 HDFS 客户端，优先走 WebHDFS 并在必要时回退至 hdfs CLI。"""

    def __init__(self, config, lease=None):
        """初始化 HDFS 客户端与租约守卫。"""
        self.config = config
        self.lease = lease
        self.env = runtime_env()
        self.webhdfs = WebHdfs.from_config(config)

    def command(self, *args, check=True):
        """执行 hdfs dfs 子命令。"""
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
        """检查 HDFS 路径是否存在，WebHDFS 失败时回退至 hdfs dfs -test -e。"""
        if self.lease:
            self.lease.guard()
        try:
            return self.webhdfs.exists(p)
        except (urllib.error.URLError, OSError):
            return self.command('-test', '-e', p, check=False).returncode == 0

    def json(self, p):
        """读取并解析 HDFS 上的 JSON 文件。"""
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
        """将本地文件或目录上传至 HDFS。"""
        self.command('-put', local, remote)

    def rename(self, src, dst):
        """原子重命名 HDFS 路径，拒绝覆盖已存在的不可变目标。"""
        if self.exists(dst):
            raise ManifestError('Refuse overwrite of immutable HDFS output')
        self.command('-mv', src, dst)

    def write_json(self, p, value, local):
        """先写入本地规范化 JSON 文件再上传至 HDFS 目标路径。"""
        local = Path(local)
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_text(encode(value) + '\n')
        self.put(local, p)

    def digest(self, p):
        """流式读取 HDFS 文件并计算 (sha256, bytes)。"""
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
        """调用 Java Files 工具巡检 HDFS 输出目录的哈希、行数与 schema 元数据。"""
        p = subprocess.run(
            [
                'hadoop',
                'jar',
                str(JAR),
                'cn.behavior.Files',
                '-Dfs.defaultFS=' + self.config['hdfs']['uri'],
                *dataset_properties(self.config),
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
        """通过 Java Files 工具流式按行导出一个或多个 SequenceFile 文件。"""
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
                    *dataset_properties(self.config),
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
    """通过 YARN ResourceManager REST API 查询单个应用状态，404 时返回 None。"""
    base = config.get('yarn', {}).get('api', 'http://127.0.0.1:18088')
    try:
        with urllib.request.urlopen(base + '/ws/v1/cluster/apps/' + app_id, timeout=5) as r:
            return json.load(r)['app']
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def discover(config, name):
    """按应用名称和 behavior 标签在 YARN 中检索匹配的作业列表。"""
    base = config.get('yarn', {}).get('api', 'http://127.0.0.1:18088')
    with urllib.request.urlopen(
        base + '/ws/v1/cluster/apps?applicationTags=behavior', timeout=5
    ) as r:
        apps = json.load(r).get('apps') or {}
    return [x for x in apps.get('app', []) if x['name'] == name]


def run_job(stage, inputs, output, params, lease, log, update_app):
    """提交并监控 Hadoop MapReduce 作业，异常时确保本地进程组与 YARN 应用收敛至终态。

    Args:
        stage: 作业阶段名称。
        inputs: 输入文件条目列表。
        output: HDFS 临时输出目录。
        params: 作业运行参数（包含 run_id、reducers 等）。
        lease: 当前租约对象。
        log: 驱动日志本地路径。
        update_app: 捕获到 YARN application_id 时的回调函数。

    Returns:
        捕获到的 YARN application_id。
    """
    args = [
        'hadoop',
        'jar',
        params.get('jar_path', str(JAR)),
        'cn.behavior.Jobs',
        f'-Dbehavior.run.id={params["run_id"]}',
        f'-Dbehavior.reducers={params["reducers"]}',
        *dataset_properties(lease.config),
    ]
    if params.get('source_sha256'):
        args.append('-Dbehavior.source.sha256=' + params['source_sha256'])
    if stage == 'J01' and params.get('split_bytes'):
        args.append('-Dbehavior.split.bytes=' + str(params['split_bytes']))
    inject = (
        lease.config.get('synthetic', False)
        and os.environ.get('BEHAVIOR_TEST_FAIL_STAGE') == stage
    )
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
                time.sleep(.5)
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
                    time.sleep(.5)
                if not terminal:
                    raise LockBusy('Application terminal state unconfirmed')
            raise
    return app_id
