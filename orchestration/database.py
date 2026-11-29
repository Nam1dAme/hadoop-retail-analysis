"""数据库连接、Schema 迁移校验与安全逻辑备份模块。"""

import configparser
from pathlib import Path
import pymysql

from .common import ConfigError, ROOT, now, sha


def connect(config, credentials):
    """使用配置文件与本地凭据文件建立 MariaDB/MySQL 连接。

    Args:
        config: 已加载的运行时配置字典。
        credentials: 包含 `[client]` 节的 INI 凭据文件路径。

    Returns:
        配置为 UTC 时区、自动提交与 DictCursor 的 pymysql 连接对象。
    """
    cfg = configparser.ConfigParser()
    cfg.read(credentials)
    if 'client' not in cfg:
        raise ConfigError('Missing database credential file')
    p = cfg['client']
    d = config['database']
    return pymysql.connect(
        host=d['host'],
        port=d['port'],
        user=p['user'],
        password=p['password'],
        database=d['name'],
        charset='utf8mb4',
        autocommit=True,
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5,
        read_timeout=30,
        write_timeout=30,
        init_command="SET time_zone='+00:00'",
    )


def migrate(connection):
    """按文件名顺序应用 `migrations/*.sql` 并校验已应用脚本的 SHA-256。

    Args:
        connection: 数据库连接对象。

    Returns:
        包含状态与迁移脚本总数的字典。
    """
    with connection.cursor() as q:
        q.execute(
            'CREATE TABLE IF NOT EXISTS schema_migration '
            '(version VARCHAR(64) PRIMARY KEY,sha256 CHAR(64) NOT NULL,'
            'applied_at DATETIME(6) NOT NULL)'
        )
        for p in sorted((ROOT / 'migrations').glob('*.sql')):
            digest = sha(p)
            q.execute('SELECT sha256 FROM schema_migration WHERE version=%s', (p.name,))
            row = q.fetchone()
            if row:
                if row['sha256'] != digest:
                    raise ConfigError('Applied migration checksum changed')
                continue
            # DDL 隐式提交；中断的部分迁移不可默默重跑，交由人工审计恢复。
            for sql in p.read_text().split(';'):
                if sql.strip():
                    q.execute(sql)
            q.execute('INSERT INTO schema_migration VALUES(%s,%s,%s)', (p.name, digest, now()))
    return {'status': 'SUCCEEDED', 'migrations': len(list((ROOT / 'migrations').glob('*.sql')))}


def pending_migrations(connection):
    """返回尚未应用的迁移 SQL 路径列表，同时校验已应用脚本未被篡改。"""
    with connection.cursor() as q:
        q.execute("SHOW TABLES LIKE 'schema_migration'")
        if not q.fetchone():
            return sorted((ROOT / 'migrations').glob('*.sql'))
        q.execute('SELECT version,sha256 FROM schema_migration')
        actual = {r['version']: r['sha256'] for r in q.fetchall()}
    pending = []
    for p in sorted((ROOT / 'migrations').glob('*.sql')):
        if p.name in actual:
            if actual[p.name] != sha(p):
                raise ConfigError('Applied migration checksum changed')
            continue
        pending.append(p)
    return pending


def require_current(connection):
    """断言数据库已应用全部最新迁移且校验和一致，否则抛出 ConfigError。"""
    with connection.cursor() as q:
        q.execute('SELECT version,sha256 FROM schema_migration')
        actual = {r['version']: r['sha256'] for r in q.fetchall()}
    for p in (ROOT / 'migrations').glob('*.sql'):
        if actual.get(p.name) != sha(p):
            raise ConfigError('Database migrations required')


def backup(config, credentials, path):
    """使用 mariadb-dump 原子导出数据库逻辑备份（支持 `.gz` 压缩）。

    mysqldump 不接受 client.database；临时凭据文件权限为 0600 且密码不出现在进程命令行参数中。

    Args:
        config: 已加载的运行时配置字典。
        credentials: 源数据库凭据文件路径。
        path: 目标备份文件路径（以 `.gz` 结尾时自动 gzip 压缩）。
    """
    import gzip
    import os
    import shutil
    import subprocess
    import tempfile

    cfg = configparser.ConfigParser()
    cfg.read(credentials)
    selected = configparser.ConfigParser()
    selected['client'] = {k: v for k, v in cfg['client'].items() if k in ('user', 'password')}
    selected['client']['host'] = config['database']['host']
    selected['client']['port'] = str(config['database']['port'])
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix='.' + path.name + '.', suffix='.tmp')
    tmp_path = Path(tmp_name)
    try:
        os.chmod(tmp_path, 0o600)
        with tempfile.NamedTemporaryFile(mode='w+', dir=path.parent, suffix='.cnf') as f:
            selected.write(f)
            f.flush()
            if path.suffix == '.gz':
                with os.fdopen(tmp_fd, 'wb') as raw_out, gzip.GzipFile(
                    fileobj=raw_out, mode='wb'
                ) as gz_out:
                    proc = subprocess.Popen(
                        [
                            'mariadb-dump',
                            '--defaults-extra-file=' + f.name,
                            '--single-transaction',
                            '--skip-lock-tables',
                            config['database']['name'],
                        ],
                        stdout=subprocess.PIPE,
                    )
                    try:
                        shutil.copyfileobj(proc.stdout, gz_out, 1024 * 1024)
                    finally:
                        proc.stdout.close()
                    if proc.wait() != 0:
                        raise subprocess.CalledProcessError(proc.returncode, proc.args)
            else:
                with os.fdopen(tmp_fd, 'wb') as output:
                    subprocess.run(
                        [
                            'mariadb-dump',
                            '--defaults-extra-file=' + f.name,
                            '--single-transaction',
                            '--skip-lock-tables',
                            config['database']['name'],
                        ],
                        stdout=output,
                        check=True,
                    )
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
