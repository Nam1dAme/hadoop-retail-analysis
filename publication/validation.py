"""离线全表扫描超时配置；在线只读接口保持独立的 5 秒查询预算。"""


def prepare_offline_checks(db):
    """放宽离线校验会话的读取超时与语句执行上限。

    Args:
        db: 当前离线任务使用的数据库连接。
    """
    # 让 MariaDB 服务端在客户端 Socket 超时前主动取消过长扫描。
    db._read_timeout = 300
    with db.cursor() as q:
        q.execute('SET SESSION max_statement_time=240')
