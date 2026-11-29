"""有界只读数据库连接池，始终使用专用只读角色凭据。"""

from contextlib import contextmanager
import queue
import threading
import time

from orchestration.database import connect


class Pool:
    """基于 LIFO 空闲队列与信号量限制的有界只读连接池。"""

    def __init__(self, config, credentials, maximum=10):
        """初始化只读连接池。

        Args:
            config: 数据库与服务配置字典。
            credentials: 只读角色凭据文件路径。
            maximum: 允许的最大并发连接数。
        """
        self.config, self.credentials = config, credentials
        self.idle = queue.LifoQueue(maximum)
        self.slots = threading.BoundedSemaphore(maximum)

    @contextmanager
    def connection(self, acquire_timeout=5, statement_timeout=5):
        """借用一条只读连接，并按需配置会话级查询超时。

        Args:
            acquire_timeout: 等待空闲连接槽位的超时时间（秒）。
            statement_timeout: 单条 SQL 语句执行超时预算（秒）。

        Yields:
            可用的 PyMySQL 连接对象。
        """
        if not self.slots.acquire(timeout=acquire_timeout):
            raise TimeoutError('Read-only connection pool is busy')
        db = None
        try:
            try:
                db = self.idle.get_nowait()
                if not db.open or time.monotonic() - getattr(db, '_last_used', 0.0) > 1.0:
                    db.ping(reconnect=True)
            except queue.Empty:
                db = connect(self.config, self.credentials)
            target_timeout = max(0.001, float(statement_timeout))
            db._read_timeout = target_timeout + 0.25 if statement_timeout != 5 else 5
            # 仅在底层 socket 发生变化（新建/重连）或超时阈值变更时刷新会话变量。
            if (
                db._sock is not getattr(db, '_last_sock', None)
                or getattr(db, '_max_statement_time', None) != target_timeout
            ):
                with db.cursor() as q:
                    q.execute('SET SESSION max_statement_time=%s', (target_timeout,))
                db._last_sock = db._sock
                db._max_statement_time = target_timeout
            yield db
        except BaseException:
            if db:
                db.close()
                db = None
            raise
        finally:
            if db:
                db._last_used = time.monotonic()
                self.idle.put_nowait(db)
            self.slots.release()

    def all(self, sql, args=(), *, timeout=None):
        """执行只读查询并返回全部结果行。

        Args:
            sql: 参数化 SQL 查询语句。
            args: SQL 绑定参数元组或列表。
            timeout: 可选的端到端时间预算（秒），同时约束取连接与 SQL 执行。

        Returns:
            查询结果行列表。
        """
        deadline = time.monotonic() + timeout if timeout is not None else None
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('Read budget expired before acquiring connection')
            acquire_timeout = max(0.0, remaining)
            statement_timeout = remaining
        else:
            acquire_timeout = 5
            statement_timeout = 5
        with (
            self.connection(
                acquire_timeout=acquire_timeout,
                statement_timeout=statement_timeout,
            ) as db,
            db.cursor() as q,
        ):
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError('Read budget expired while acquiring connection')
            q.execute(sql, args)
            result = list(q.fetchall())
            if deadline is not None and time.monotonic() > deadline:
                raise TimeoutError('Read budget expired')
            return result

    def one(self, sql, args=()):
        """执行只读查询并返回首行结果，无结果时返回 None。"""
        rows = self.all(sql, args)
        return rows[0] if rows else None
