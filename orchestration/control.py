"""重任务互斥租约、后台心跳续约与进程存活探测。"""

import os
import re
import threading
import time
import uuid
from pathlib import Path

from .common import LockBusy, PipelineError, now, process_start
from .database import connect

LOCK = 'behavior-heavy-task'


class Lease:
    """基于数据库命名锁与代次（generation）栅栏的重任务互斥租约上下文管理器。

    进入上下文时检查磁盘余量、抢占全局锁并递增租约代次，随后启动守护线程
    周期性续约并监控内存、本地磁盘及宿主机卷剩余空间。
    """

    def __init__(self, config, credentials):
        self.config = config
        self.credentials = credentials
        self.db = None
        self.stop = threading.Event()
        self.error = None
        self.task = None

    def __enter__(self):
        import shutil
        from .resources import host_free_bytes
        from .common import ROOT

        Path(self.config['paths']['work_dir']).mkdir(parents=True, exist_ok=True)
        host_free = host_free_bytes()
        if shutil.disk_usage(ROOT).free < 20 * 1024**3 or (
            host_free is not None and host_free < 20 * 1024**3
        ):
            raise PipelineError('Disk reserve below 20 GiB; refuse starting a heavy task')
        self.db = connect(self.config, self.credentials)
        with self.db.cursor() as q:
            q.execute('SELECT GET_LOCK(%s,0) AS acquired', (LOCK,))
            if q.fetchone()['acquired'] != 1:
                self.db.close()
                raise LockBusy('Another heavy task owns resource lock')
            q.execute('SELECT CONNECTION_ID() AS id')
            self.connection_id = q.fetchone()['id']
            q.execute(
                'UPDATE resource_lease '
                'SET generation=generation+1,owner_run_id=%s,heartbeat_at=%s,updated_at=%s '
                'WHERE singleton_id=1',
                (str(uuid.uuid4()), now(), now()),
            )
            q.execute('SELECT generation FROM resource_lease WHERE singleton_id=1')
            self.generation = q.fetchone()['generation']
        self.worker = threading.Thread(target=self._heartbeat, daemon=True)
        self.worker.start()
        return self

    def _heartbeat(self):
        """后台心跳线程：每 5 秒校验锁归属、刷新心跳并检查内存与磁盘红线。"""
        db = None
        low_since = None
        try:
            db = connect(self.config, self.credentials)
            while not self.stop.wait(5):
                with db.cursor() as q:
                    q.execute('SELECT IS_USED_LOCK(%s) AS owner', (LOCK,))
                    if q.fetchone()['owner'] != self.connection_id:
                        raise LockBusy('Lock ownership lost')
                    q.execute(
                        'UPDATE resource_lease SET heartbeat_at=%s,updated_at=%s '
                        'WHERE singleton_id=1 AND generation=%s',
                        (now(), now(), self.generation),
                    )
                    if q.rowcount != 1:
                        raise LockBusy('Lease generation changed')
                    if self.task:
                        q.execute(
                            'UPDATE task_run SET heartbeat_at=%s,updated_at=%s '
                            'WHERE run_id=%s AND lease_generation=%s AND status=%s',
                            (now(), now(), self.task, self.generation, 'RUNNING'),
                        )
                mem = next(
                    int(line.split()[1]) * 1024
                    for line in Path('/proc/meminfo').read_text().splitlines()
                    if line.startswith('MemAvailable:')
                )
                if mem < 1024**3:
                    low_since = low_since or time.monotonic()
                    if time.monotonic() - low_since >= 30:
                        raise PipelineError('Memory reserve below 1 GiB for 30s')
                else:
                    low_since = None
                import shutil

                if shutil.disk_usage(self.config['paths']['work_dir']).free < 10 * 1024**3:
                    raise PipelineError('Local disk reserve below 10 GiB')
                from .resources import host_free_bytes

                host_free = host_free_bytes()
                if host_free is not None and host_free < 10 * 1024**3:
                    raise PipelineError('Host volume reserve below 10 GiB')
        except Exception as e:
            self.error = e
        finally:
            if db:
                db.close()

    def guard(self):
        """同步校验租约心跳、连接锁归属与代次栅栏，失效时立即抛出 LockBusy。"""
        if self.error:
            raise LockBusy('Lease heartbeat or resource guard failed') from self.error
        with self.db.cursor() as q:
            q.execute('SELECT IS_USED_LOCK(%s) AS owner', (LOCK,))
            if q.fetchone()['owner'] != self.connection_id:
                raise LockBusy('Lock owner changed')
            q.execute('SELECT generation FROM resource_lease WHERE singleton_id=1')
            if q.fetchone()['generation'] != self.generation:
                raise LockBusy('Lease fenced')

    def __exit__(self, *exc):
        self.stop.set()
        if getattr(self, 'worker', None) is not None:
            self.worker.join(timeout=35)
        db = getattr(self, 'db', None)
        if db is None:
            return
        try:
            if getattr(db, 'open', True):
                with db.cursor() as q:
                    q.execute(
                        'UPDATE resource_lease SET owner_run_id=NULL,updated_at=%s '
                        'WHERE singleton_id=1 AND generation=%s',
                        (now(), self.generation),
                    )
                    q.execute('SELECT RELEASE_LOCK(%s)', (LOCK,))
        except Exception:
            if not exc[0]:
                raise
        finally:
            if getattr(db, 'open', True):
                try:
                    db.close()
                except Exception:
                    pass


def alive(row):
    """依据 PID 与进程启动时间戳判断历史任务记录对应的本地进程是否仍存活。"""
    return row['pid'] is not None and process_start(row['pid']) == row['process_started_at']


def live_java(run_id):
    """扫描 `/proc` 命令行判断是否存在与指定 run_id 关联的存活 Java 进程。"""
    # HDFS 客户端没有 behavior.run.id 属性，但暂存路径或冻结 JAR 路径包含 run_id。
    token = run_id.encode()
    for p in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            a = p.read_bytes().split(b'\0')
        except OSError:
            continue
        if a and Path(a[0].decode(errors='ignore')).name == 'java' and any(token in x for x in a):
            return True
    return False
