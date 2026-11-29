"""三档规模基准测试只读审计模块：核验真实计数器、数据倾斜、资源覆盖与新鲜作业。"""
from datetime import datetime
import hashlib
import json
import urllib.request
from pathlib import Path
from orchestration.common import (
    ROOT,
    load,
    sha,
    fingerprint,
    atomic_json,
    stamp,
    commit,
    ManifestError,
)
from orchestration.webhdfs import WebHdfs

STAGES = {'J01', 'J02', 'J03', 'J03rank', 'J04users', 'J04summary'}
COUNTERS = (
    'MAP_INPUT_RECORDS',
    'MAP_OUTPUT_RECORDS',
    'REDUCE_INPUT_RECORDS',
    'REDUCE_SHUFFLE_BYTES',
    'SPILLED_RECORDS',
    'CPU_MILLISECONDS',
    'GC_TIME_MILLIS',
    'MAP_PHYSICAL_MEMORY_BYTES_MAX',
    'REDUCE_PHYSICAL_MEMORY_BYTES_MAX',
)


def audit_tier(tier, guard=lambda: None):
    """审计单个规模档位（1000000 / 10000000 / full）的 6 个物理 MapReduce 作业证据。

    Args:
        tier: 规模档位字符串。
        guard: 可选租约保活回调函数。

    Returns:
        当前档位的只读审计结果字典，并同步写入 var/scale/<tier>/audit.json。
    """
    directory = ROOT / 'var/scale' / tier
    path = directory / 'verification.json'
    report = json.loads(path.read_text())
    expected = (
        json.loads((ROOT / 'var/production/m123-verification.json').read_text())['source']['rows']
        if tier == 'full'
        else int(tier)
    )
    if (
        report['status'] != 'PASS'
        or report['rows'] != expected
        or report['sampled'] != (tier != 'full')
    ):
        raise ManifestError('Scale execution identity differs')
    if (
        report['resource_observations'] < 1
        or report['peak_increment_bytes'] is None
        or report['min_memory_available'] is None
    ):
        raise ManifestError('Missing scale resource observations')
    config = load(directory / 'config.toml')
    if not config.get('benchmark') or config['hdfs']['root'] != '/behavior-scale/v1/' + tier:
        raise ManifestError('Scale namespace is not isolated')
    start = datetime.fromisoformat(report['started_at'])
    end = datetime.fromisoformat(report['finished_at'])
    web = WebHdfs()
    jobs = []
    histories = {r['application_id']: r for r in report['task_history']}
    for task in report['tasks']:
        if not task['application_id']:
            continue
        guard()
        local = directory / 'runs' / task['run_id'] / 'manifest.json'
        raw = local.read_bytes()
        manifest = json.loads(raw)
        remote = manifest['output_path']
        if not remote.startswith(config['hdfs']['root'] + '/') or task['status'] != 'SUCCEEDED':
            raise ManifestError('Invalid scale task output')
        with web.open(remote + '/manifest.json') as stream:
            archived = stream.read(2 * 1024 ** 2 + 1)
        if archived != raw:
            raise ManifestError('Local and archived scale manifests differ')
        with web.open(remote + '/_SUCCESS') as stream:
            if stream.read(1) != b'':
                raise ManifestError('Invalid success marker')
        if (
            manifest['application_id'] != task['application_id']
            or manifest['run_id'] != task['run_id']
            or manifest['batch_id'] != report['batch_id']
        ):
            raise ManifestError('Scale application binding differs')
        if (
            manifest['status'] != 'SUCCEEDED'
            or manifest['stage'] != task['stage']
            or manifest['sampled'] != (tier != 'full')
        ):
            raise ManifestError('Scale manifest state differs')
        if (
            fingerprint(manifest['config']) != manifest['config_sha256']
            or fingerprint(manifest['inputs']) != manifest['input_hash']
        ):
            raise ManifestError('Scale manifest fingerprints differ')
        if not start <= datetime.fromisoformat(manifest['created_at']) <= end:
            raise ManifestError('Reused stage cannot count as fresh scale throughput')
        counters = manifest.get('counters', {}).get(
            'org.apache.hadoop.mapreduce.TaskCounter',
            {},
        )
        if 'REDUCE_SHUFFLE_BYTES' not in counters:
            raise ManifestError('Shuffle evidence missing')
        metrics = {key: counters.get(key) for key in COUNTERS}
        history = histories[task['application_id']]
        job_id = task['application_id'].replace('application_', 'job_', 1)
        with urllib.request.urlopen(
            'http://127.0.0.1:19888/ws/v1/history/mapreduce/jobs/' + job_id,
            timeout=10,
        ) as response:
            job_info = json.load(response)['job']
        attempts = {
            key: job_info[key]
            for key in (
                'failedMapAttempts',
                'failedReduceAttempts',
                'killedMapAttempts',
                'killedReduceAttempts',
            )
        }
        if (
            job_info['state'] != 'SUCCEEDED'
            or attempts['failedMapAttempts']
            or attempts['failedReduceAttempts']
        ):
            raise ManifestError(
                'Failed attempts require inspection before claiming OOM-free scale execution'
            )
        inputs = [r['input_records'] for r in history['reducers']]
        if not inputs or any(x is None or x < 0 for x in inputs):
            raise ManifestError('Reducer input evidence missing')
        if sum(inputs) != counters['REDUCE_INPUT_RECORDS']:
            raise ManifestError('Reducer inputs do not match job counter')
        total = sum(inputs)
        least = min(inputs)
        largest = max(inputs)
        skew = dict(
            inputs=inputs,
            max_fraction=largest / total if total else None,
            max_to_min=largest / least if least else None,
            ratio_reason='zero denominator' if not least else None,
            task_durations=history['task_durations'],
        )
        jobs.append(
            dict(
                stage=task['stage'],
                run_id=task['run_id'],
                application_id=task['application_id'],
                manifest_sha256=hashlib.sha256(raw).hexdigest(),
                counters=metrics,
                attempts=attempts,
                unreported_counters=[
                    key for key, value in metrics.items() if value is None
                ],
                skew=skew,
            )
        )
    if {job['stage'] for job in jobs} != STAGES or len(jobs) != 6:
        raise ManifestError('Six physical analysis jobs are required per tier')
    result = dict(
        status='PASS',
        tier=tier,
        rows=expected,
        execution_report_sha256=sha(path),
        fresh_jobs=True,
        jobs=jobs,
        seconds=report['seconds'],
        resource_observations=report['resource_observations'],
        min_memory_available=report['min_memory_available'],
        peak_increment_bytes=report['peak_increment_bytes'],
        disk_admission=report['disk_admission'],
        verified_at=stamp(),
    )
    atomic_json(directory / 'audit.json', result)
    return result


def audit_scale(guard=lambda: None):
    """汇总审计三档规模测试与宿主 cgroup 内存事件，生成 var/scale/audit.json。

    Args:
        guard: 可选租约保活回调函数。

    Returns:
        三档汇总审计报告字典。
    """
    output = ROOT / 'var/scale/audit.json'
    index = ROOT / 'var/scale/verification.json'
    report = dict(
        status='RUNNING',
        baseline_version='UBA-DOC-1.0.0',
        code_commit=commit(),
        started_at=stamp(),
        tiers=[],
    )
    atomic_json(output, report)
    try:
        execution = json.loads(index.read_text())
        if (
            execution['status'] != 'PASS'
            or {r['tier'] for r in execution['tiers']} != {'1000000', '10000000', 'full'}
        ):
            raise ManifestError('Complete three-tier execution is required')
        for tier in ('1000000', '10000000', 'full'):
            report['tiers'].append(audit_tier(tier, guard))
        baseline = ROOT / 'var/production/cgroup-memory-observation.json'
        observed = json.loads(baseline.read_text())
        scope = Path('/proc/self/cgroup').read_text().strip().split('::', 1)[1]
        if scope != observed['scope']:
            raise ManifestError('Cgroup coverage changed; memory-event evidence needs review')
        events = {
            key: int(value)
            for key, value in (
                line.split()
                for line in (
                    Path('/sys/fs/cgroup') / scope.lstrip('/') / 'memory.events'
                ).read_text().splitlines()
            )
        }
        report['memory_events'] = dict(
            scope=scope,
            counters=events,
            baseline_sha256=sha(baseline),
            coverage=(
                'Cumulative shared session cgroup, verified to include project '
                'Hadoop daemons; not an individual process RSS peak'
            ),
        )
        if events['oom'] or events['oom_kill']:
            raise ManifestError(
                'Session recorded OOM events; inspect ownership before claiming project OOM-free'
            )
        report.update(
            status='PASS',
            execution_report_sha256=sha(index),
            verified_at=stamp(),
            scope=(
                'Archived job metadata, Shuffle/spill/CPU/GC, reducer skew, '
                'fresh-run timing and sampled resource coverage'
            ),
        )
        atomic_json(output, report)
        return report
    except BaseException as error:
        report.update(
            status='FAIL',
            error_type=type(error).__name__,
            message=str(error),
            verified_at=stamp(),
        )
        atomic_json(output, report)
        raise
