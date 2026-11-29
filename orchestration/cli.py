"""离线分析编排命令行入口（behaviorctl）。"""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

from .common import *
from .database import (
    backup as database_backup,
    connect,
    migrate,
    pending_migrations,
    require_current,
)
from .control import Lease
from .pipeline import STAGES, pipeline
from .samples import prepare
from ingest.source import examine, ingest


def parser():
    """构建 behaviorctl 命令行参数解析器。

    Returns:
        配置完成的 argparse.ArgumentParser 实例。
    """
    p = argparse.ArgumentParser(prog='behaviorctl')
    p.add_argument('--config', default=str(ROOT / 'config/development.toml'))
    p.add_argument('--baseline', required=True)
    p.add_argument('--credentials', default=str(ROOT / 'var/secrets/writer.cnf'))
    p.add_argument('--dry-run', action='store_true')
    sub = p.add_subparsers(dest='command', required=True)
    m = sub.add_parser('migrate')
    m.add_argument('--backup', action='store_true')
    i = sub.add_parser('ingest')
    i.add_argument('--source')
    i.add_argument('--source-url')
    for name in ('profile', 'pipeline', 'resume'):
        q = sub.add_parser(name)
        q.add_argument('--batch-id', required=True)
        q.add_argument('--reducers', type=int, default=2)
        q.add_argument(
            '--through',
            choices=STAGES,
            default='J02' if name == 'profile' else STAGES[-1] if name == 'resume' else 'J04summary',
        )
        q.add_argument('--audit', action='store_true')
        q.add_argument('--split-bytes', type=int)
    for name in ('prepare-samples', 'status'):
        q = sub.add_parser(name)
        q.add_argument('--batch-id', required=True)
    return p


def execute(args):
    """根据解析后的 CLI 参数执行对应子命令。

    支持 dry-run 预检、数据库迁移、原始归档、离线流水线、断点续跑、
    样本分片准备以及批次状态查询。

    Args:
        args: argparse 解析得到的命名空间对象。

    Returns:
        结构化的执行结果字典。
    """
    c = load(args.config)
    if args.baseline != BASELINE:
        raise ConfigError('Unsupported baseline')
    if hasattr(args, 'batch_id'):
        import uuid

        try:
            uuid.UUID(args.batch_id)
        except ValueError:
            raise ConfigError('Invalid batch UUID') from None
    if args.dry_run:
        from .storage import Hdfs, JAR

        source = examine(args.source or c['source']['path']) if args.command == 'ingest' else None
        with connect(c, args.credentials) as db, db.cursor() as q:
            if args.command != 'migrate':
                require_current(db)
            if hasattr(args, 'batch_id'):
                q.execute('SELECT batch_id FROM data_batch WHERE batch_id=%s', (args.batch_id,))
                if not q.fetchone():
                    raise ConfigError('Unknown batch')
                required = (
                    ('J05', 'J06', 'J04users')
                    if args.command == 'prepare-samples'
                    else ('I00',)
                    if args.command in ('pipeline', 'profile')
                    else ()
                )
                for stage in required:
                    q.execute(
                        "SELECT output_path FROM task_run "
                        "WHERE batch_id=%s AND stage=%s AND status='SUCCEEDED' "
                        "ORDER BY finished_at DESC LIMIT 1",
                        (args.batch_id, stage),
                    )
                    row = q.fetchone()
                    if not row or not Hdfs(c).exists(row['output_path'] + '/_SUCCESS'):
                        raise ConfigError('Missing prerequisite: ' + stage)
            q.execute('SELECT IS_USED_LOCK(%s) AS owner', ('behavior-heavy-task',))
            busy = q.fetchone()['owner'] is not None
        if args.command not in ('migrate', 'status'):
            if not JAR.is_file():
                raise DependencyError('Build business JAR first')
            Hdfs(c).command('-stat', '%F', '/')
        return {
            'status': 'DRY_RUN',
            'command': args.command,
            'source': source,
            'baseline_version': BASELINE,
            'resource_busy': busy,
            'dependencies_checked': True,
            'plan': list(STAGES) if args.command in ('pipeline', 'resume') else [args.command],
        }
    work = Path(c['paths']['work_dir'])
    work.mkdir(parents=True, exist_ok=True)
    if args.command == 'migrate':

        def apply(db, guard=lambda: None):
            """在需要时先执行逻辑备份，再应用待执行迁移脚本。"""
            guard()
            pending = pending_migrations(db)
            if args.backup or pending:
                backup = (
                    work
                    / 'backups'
                    / ('pre-migration-' + stamp().replace(':', '') + '.sql.gz')
                )
                backup.parent.mkdir(parents=True, exist_ok=True)
                database_backup(c, args.credentials, backup)
                guard()
            # 存量表建索引属于离线维护操作，放宽读取与语句超时限制
            db._read_timeout = 900
            with db.cursor() as q:
                q.execute('SET SESSION max_statement_time=840')
            result = migrate(db)
            guard()
            return result

        with connect(c, args.credentials) as db, db.cursor() as q:
            q.execute("SHOW TABLES LIKE 'resource_lease'")
            initialized = q.fetchone() is not None
        if initialized:
            with Lease(c, args.credentials) as lease:
                return apply(lease.db, lease.guard)
        # 首次初始化早于 resource_lease 建表，但仍需抢占同一全局互斥锁
        from .control import LOCK

        with connect(c, args.credentials) as db, db.cursor() as q:
            q.execute('SELECT GET_LOCK(%s,0) AS acquired', (LOCK,))
            if q.fetchone()['acquired'] != 1:
                raise LockBusy('Another heavy task owns resource lock')
            try:
                return apply(db)
            finally:
                q.execute('SELECT RELEASE_LOCK(%s)', (LOCK,))
    with connect(c, args.credentials) as db:
        require_current(db)
        if args.command == 'status':
            with db.cursor() as q:
                q.execute(
                    'SELECT batch_id,status,raw_rows,accepted_rows,rejected_rows,'
                    'in_scope_rows,outside_rows,manifest_path '
                    'FROM data_batch WHERE batch_id=%s',
                    (args.batch_id,),
                )
                batch = q.fetchone()
                q.execute(
                    'SELECT run_id,stage,attempt,status,application_id,error_code '
                    'FROM task_run WHERE batch_id=%s ORDER BY created_at',
                    (args.batch_id,),
                )
                tasks = q.fetchall()
            return {'status': 'SUCCEEDED', 'batch': batch, 'tasks': tasks}
    dirty = subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT, text=True)
    if dirty.strip() and not c.get('synthetic'):
        raise ConfigError('Commit changes before formal execution')
    with Lease(c, args.credentials) as lease:
        if args.command == 'ingest':
            return ingest(lease, args.source or c['source']['path'], args.source_url)
        if args.command == 'prepare-samples':
            return prepare(lease, args.batch_id)
        if args.command == 'resume':
            with lease.db.cursor() as q:
                q.execute(
                    'SELECT source_path,source_url FROM data_batch WHERE batch_id=%s',
                    (args.batch_id,),
                )
                row = q.fetchone()
            if not row:
                raise ConfigError('Unknown batch')
            info = ingest(lease, row['source_path'], row['source_url'])
            if info['batch_id'] != args.batch_id:
                raise ManifestError('Original source now differs')
        return pipeline(
            lease,
            args.batch_id,
            args.reducers,
            'J02' if args.command == 'profile' else args.through,
            args.audit,
            args.split_bytes,
        )


def main():
    """命令行主函数：解析参数、执行命令并以 JSON 输出结果及退出码。"""
    args = parser().parse_args()
    try:
        result = execute(args)
    except PipelineError as e:
        print(encode({'status': 'FAILED', 'error_code': e.code, 'message': str(e)}))
        return e.exit_code
    except (OSError, subprocess.CalledProcessError) as e:
        print(
            encode(
                {
                    'status': 'FAILED',
                    'error_code': 'DEPENDENCY_UNAVAILABLE',
                    'message': f'{type(e).__name__}: {e}',
                }
            )
        )
        return 3
    except Exception as e:
        print(
            encode(
                {
                    'status': 'FAILED',
                    'error_code': 'UNEXPECTED_ERROR',
                    'message': f'{type(e).__name__}: {e}',
                }
            )
        )
        return 5
    print(encode(result))
    return 0


if __name__ == '__main__':
    sys.exit(main())
