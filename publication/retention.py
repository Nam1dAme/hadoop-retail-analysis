"""基于引用保护的存储保留规划与可选清理执行模块。"""
from datetime import timedelta
import json
from pathlib import Path, PurePosixPath
import shutil
from orchestration.common import ROOT, now, stamp, ManifestError
from orchestration.storage import Hdfs


def protected_path(path, roots):
    """判断给定绝对 POSIX 路径是否命中任一受保护根路径或其子路径。

    Args:
        path: 待检查的绝对路径字符串。
        roots: 受保护根路径集合。

    Returns:
        若处于受保护范围内返回 True，否则返回 False。
    """
    p = PurePosixPath(path)
    if not p.is_absolute() or '..' in p.parts:
        raise ManifestError('Unsafe retention path')
    return any(p == PurePosixPath(root) or PurePosixPath(root) in p.parents for root in roots)


def _entry_bytes(path):
    """计算本地文件、符号链接或目录树的总字节数。"""
    p = Path(path)
    if not p.exists():
        return 0
    if p.is_file() or p.is_symlink():
        return p.stat().st_size
    return sum(f.stat().st_size for f in p.rglob('*') if f.is_file())


def _scan_hdfs_tmp(config, active_runs, protected, candidates, blocked):
    """扫描项目 HDFS 根目录下的孤立临时文件并归类到待清理或受阻列表。"""
    hdfs_root = config['hdfs']['root']
    try:
        storage = Hdfs(config)
        out = storage.command('-find', hdfs_root, '-name', '*.tmp').stdout.decode(
            'utf-8',
            errors='replace',
        )
    except Exception:
        return
    seen = {c['path'] for c in candidates} | {b['path'] for b in blocked}
    for line in out.splitlines():
        path = line.strip()
        if not path or path in seen:
            continue
        name = PurePosixPath(path).name
        if not (name.startswith('.source-') or name.endswith('.tmp')):
            continue
        if any(run_id in name for run_id in active_runs):
            blocked.append(dict(path=path, kind='hdfs', reason='active task temporary'))
            continue
        if not path.startswith(hdfs_root + '/'):
            raise ManifestError('Temporary path escaped project HDFS root')
        if protected_path(path, protected):
            blocked.append(dict(path=path, kind='hdfs', reason='referenced or active'))
        else:
            candidates.append(
                dict(path=path, kind='hdfs', reason='orphaned HDFS temporary')
            )


def _scan_local_bloat(protected, model_runs, candidates, blocked):
    """扫描本地临时恢复目录、规模验证产物、历史备份及已取代的 ML Epoch 产物。"""
    def add_local(path, reason):
        s = str(path)
        if protected_path(s, protected):
            blocked.append(dict(path=s, kind='local', reason='referenced or active'))
        else:
            candidates.append(
                dict(path=s, kind='local', bytes=_entry_bytes(path), reason=reason)
            )

    for subdir, reason in (
        ('var/recovery', 'orphaned recovery directory'),
        ('var/scale', 'scale verification artifact'),
        ('var/downloads', 'cached download artifact'),
    ):
        base = ROOT / subdir
        if base.is_dir():
            for item in sorted(base.iterdir()):
                add_local(item, reason)

    pre_mig_dir = ROOT / 'var/production/backups'
    if pre_mig_dir.is_dir():
        for item in sorted(pre_mig_dir.glob('pre-migration-*.sql')):
            add_local(item, 'pre-migration SQL dump')

    backups_dir = ROOT / 'var/backups'
    if backups_dir.is_dir():
        releases = sorted(
            (p for p in backups_dir.glob('release-*') if p.is_dir()),
            key=lambda p: (p.stat().st_mtime, p.name),
            reverse=True,
        )
        for old in releases[1:]:
            add_local(old, 'superseded release backup')

    models_dir = ROOT / 'var/production/models'
    if models_dir.is_dir():
        by_run = {r['model_run_id']: r for r in model_runs}
        for exp_dir in sorted(models_dir.iterdir()):
            if not exp_dir.is_dir():
                continue
            for run_dir in sorted(exp_dir.iterdir()):
                if not run_dir.is_dir():
                    continue
                row = by_run.get(run_dir.name)
                if row is None:
                    continue
                keep = set()
                if row.get('checkpoint_path'):
                    keep.add(Path(row['checkpoint_path']).resolve())
                if row.get('best_epoch') is not None:
                    keep.add(
                        (run_dir / f"epoch-{int(row['best_epoch']):02}-validation.npy").resolve()
                    )
                if row.get('status') in ('RUNNING', 'PENDING') and row.get('resume_path'):
                    keep.add(Path(row['resume_path']).resolve())
                for pattern in ('epoch-*-resume.pt', 'epoch-*-state.pt', 'epoch-*-validation.npy'):
                    for item in sorted(run_dir.glob(pattern)):
                        if item.resolve() not in keep:
                            candidates.append(
                                dict(
                                    path=str(item),
                                    kind='local',
                                    bytes=item.stat().st_size,
                                    reason='superseded ML epoch artifact',
                                )
                            )


def _execute_deletions(config, candidates):
    """按候选列表执行本地与 HDFS 物理删除，并分别收集成功路径与错误信息。"""
    deleted = []
    errors = []
    storage = None
    for item in candidates:
        path = item['path']
        kind = item.get('kind', 'hdfs')
        try:
            if kind == 'local':
                p = Path(path)
                if p.is_dir():
                    shutil.rmtree(p)
                elif p.exists() or p.is_symlink():
                    p.unlink(missing_ok=True)
            else:
                if storage is None:
                    storage = Hdfs(config)
                storage.command('-rm', '-r', '-skipTrash', path)
            deleted.append(path)
        except Exception as exc:
            errors.append(dict(path=path, kind=kind, error=str(exc)))
    return deleted, errors


def plan(db, config, apply=False, dry_run=True):
    """构建引用保护根集合与可回收候选清单，并在显式授权时执行清理。

    Args:
        db: 数据库连接。
        config: 项目运行配置字典。
        apply: 是否实际执行删除，默认 False。
        dry_run: 是否以演练模式运行，默认 True。

    Returns:
        包含受保护路径、候选清理项、受阻项与执行结果的规划报告字典。
    """
    execute = bool(apply) or (not dry_run)
    protected = {config['source']['path']}
    candidates = []
    blocked = []
    active_runs = set()
    model_runs = []
    with db.cursor() as q:
        q.execute('SELECT release_id FROM current_release WHERE singleton_id=1')
        current = q.fetchone()['release_id']
        # 保留所有 READY/STAGING 版本，高于“当前版本 + 上一个 READY 版本”的最低基线。
        q.execute(
            "SELECT release_id,batch_id,experiment_id,manifest_json "
            "FROM data_release WHERE status IN ('READY','STAGING')"
        )
        releases = q.fetchall()
        batches = {r['batch_id'] for r in releases}
        for r in releases:
            manifest = json.loads(r['manifest_json'])
            for key in ('models_archive', 'forecast_archive'):
                if manifest.get(key):
                    protected.add(manifest[key])
            protected.add(str(ROOT / 'var/production/models' / r['experiment_id']))
        q.execute('SELECT run_id,batch_id,status,output_path,finished_at FROM task_run')
        tasks = q.fetchall()
        for task in tasks:
            if task['status'] in ('RUNNING', 'PENDING'):
                active_runs.add(task['run_id'])
            if task['status'] in ('RUNNING', 'PENDING') or (
                task['status'] == 'SUCCEEDED' and task['batch_id'] in batches
            ):
                protected.add(task['output_path'])
                protected.add(str(ROOT / 'var/production/runs' / task['run_id']))
        # 即使存在本地备份，也始终保留唯一原始数据归档，绝不回收。
        q.execute('SELECT batch_id,manifest_path,source_sha256 FROM data_batch')
        sources = q.fetchall()
        for source in sources:
            protected.add(
                config['hdfs']['root'] + '/raw/source_sha256=' + source['source_sha256']
            )
            if source['manifest_path']:
                protected.add(str(PurePosixPath(source['manifest_path']).parent))
        q.execute('SELECT experiment_id,sample_manifest FROM experiment')
        experiments = q.fetchall()
        for exp in experiments:
            if exp['sample_manifest'].startswith('/'):
                protected.add(str(PurePosixPath(exp['sample_manifest']).parent))
        try:
            q.execute(
                'SELECT model_run_id,status,checkpoint_path,resume_path,best_epoch '
                'FROM model_run'
            )
            model_runs = q.fetchall()
        except Exception:
            model_runs = []
    for task in tasks:
        if (
            task['status'] != 'FAILED'
            or not task['finished_at']
            or task['finished_at'] > now() - timedelta(days=7)
        ):
            continue
        final = PurePosixPath(task['output_path'])
        temporary = str(final.parent / ('.' + task['run_id'] + '.tmp'))
        if not temporary.startswith(config['hdfs']['root'] + '/'):
            raise ManifestError('Temporary path escaped project HDFS root')
        if protected_path(temporary, protected):
            blocked.append(dict(path=temporary, kind='hdfs', reason='referenced or active'))
        else:
            candidates.append(
                dict(
                    path=temporary,
                    kind='hdfs',
                    run_id=task['run_id'],
                    reason='failed temporary older than seven days',
                )
            )
    _scan_hdfs_tmp(config, active_runs, protected, candidates, blocked)
    _scan_local_bloat(protected, model_runs, candidates, blocked)
    deleted = []
    errors = []
    if execute and candidates:
        deleted, errors = _execute_deletions(config, candidates)
    return dict(
        status='PASS',
        mode='APPLY' if execute else 'DRY_RUN',
        dry_run=not execute,
        deletion_authorized=execute,
        current_release_id=current,
        retained_release_ids=[r['release_id'] for r in releases],
        protected_roots=sorted(protected),
        candidates=candidates,
        blocked=blocked,
        deleted=deleted,
        errors=errors,
        unique_source_reclaim_allowed=False,
        policy=(
            'Keep all READY/STAGING dependencies; '
            'recheck live tasks and references before any future deletion.'
        ),
        observed_at=stamp(),
    )
