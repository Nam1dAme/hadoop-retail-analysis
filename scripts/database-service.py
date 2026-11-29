#!/usr/bin/env python3
"""独立 MariaDB 服务管理脚本：复用系统 MariaDB 二进制管理项目独立实例，不接触系统默认实例。"""
import argparse
import getpass
from pathlib import Path
import subprocess
import sys
import time

import pymysql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts._common import ROOT, db_endpoint, ensure_db_secret, load_dev_config

BASE = ROOT / 'var/mariadb'
SOCKET = BASE / 'server.sock'
SECRET = ROOT / 'var/secrets'


def connect():
    """通过 Unix Socket 以当前系统用户免密连接本项目独立 MariaDB 实例。"""
    return pymysql.connect(
        unix_socket=str(SOCKET),
        user=getpass.getuser(),
        autocommit=True,
    )


def running():
    """检测项目独立 MariaDB 实例是否正在运行且响应 ping。"""
    try:
        with connect() as c:
            c.ping()
        return True
    except pymysql.MySQLError:
        return False


def start():
    """启动项目独立 MariaDB 实例并等待就绪，超时则退出报错。"""
    if running():
        return
    BASE.mkdir(parents=True, exist_ok=True)
    if not (BASE / 'data/mysql').is_dir():
        raise SystemExit('请先执行 init')
    host, port, _ = db_endpoint(load_dev_config())
    with (BASE / 'launcher.log').open('ab') as log:
        subprocess.Popen(
            [
                '/usr/sbin/mariadbd',
                '--no-defaults',
                f'--datadir={BASE}/data',
                f'--socket={SOCKET}',
                f'--pid-file={BASE}/server.pid',
                f'--log-error={BASE}/server.log',
                f'--bind-address={host}',
                f'--port={port}',
                '--innodb-buffer-pool-size=256M',
                '--max-connections=30',
                '--character-set-server=utf8mb4',
                '--collation-server=utf8mb4_bin',
                '--skip-name-resolve',
            ],
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
    for _ in range(100):
        if running():
            return
        time.sleep(0.2)
    raise SystemExit('启动失败，请检查var/mariadb/server.log')


def init():
    """初始化独立数据目录、启动实例并创建业务库及 reader/writer/migrator 三个角色账号。"""
    BASE.mkdir(parents=True, exist_ok=True)
    data = BASE / 'data'
    if not (data / 'mysql').is_dir():
        if data.exists() and any(data.iterdir()):
            raise SystemExit('拒绝初始化非空数据目录')
        subprocess.run(
            [
                '/usr/bin/mariadb-install-db',
                '--no-defaults',
                f'--datadir={data}',
                '--auth-root-authentication-method=socket',
                f'--auth-root-socket-user={getpass.getuser()}',
                '--skip-test-db',
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    start()
    host, port, db_name = db_endpoint(load_dev_config())
    with connect() as c, c.cursor() as q:
        q.execute(
            f'CREATE DATABASE IF NOT EXISTS {db_name} '
            'CHARACTER SET utf8mb4 COLLATE utf8mb4_bin'
        )
        roles = [
            ('reader', 'SELECT'),
            ('writer', 'SELECT, INSERT, UPDATE, DELETE'),
            ('migrator', 'ALL PRIVILEGES'),
        ]
        for role, grants in roles:
            user = f'behavior_{role}'
            password = ensure_db_secret(SECRET / f'{role}.cnf', user, db_name, host=host, port=port)
            q.execute('CREATE USER IF NOT EXISTS %s@%s IDENTIFIED BY %s', (user, host, password))
            # 若已启用 loader 权限收敛，writer 仅保留库级 SELECT，写权限由 setup-loader 按表授权
            effective = 'SELECT' if role == 'writer' and (SECRET / 'loader.cnf').exists() else grants
            q.execute(f'GRANT {effective} ON {db_name}.* TO %s@%s', (user, host))
    print('独立数据库及三个项目账号已就绪；凭据仅写入var/secrets')


def main():
    """解析命令行参数并执行 init/start/stop/status 操作。"""
    p = argparse.ArgumentParser()
    p.add_argument('action', choices=['init', 'start', 'stop', 'status'])
    a = p.parse_args()
    if a.action == 'init':
        init()
    elif a.action == 'start':
        start()
    elif a.action == 'stop':
        if running():
            with connect() as c, c.cursor() as q:
                q.execute('SHUTDOWN')
    else:
        try:
            with connect() as c, c.cursor() as q:
                q.execute(
                    'SELECT VERSION(), @@port, @@innodb_buffer_pool_size, @@max_connections'
                )
                print(q.fetchone())
        except pymysql.MySQLError as err:
            print(f'数据库未运行 ({err})')
            raise SystemExit(1)


if __name__ == '__main__':
    main()
