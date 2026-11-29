#!/usr/bin/env python3
"""规模化压测脚本：在 YARN 上执行 100 万 / 1000 万 / 全量数据分析，抽样记录严禁进入模型训练。"""
import argparse
import json
from pathlib import Path
import shutil
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration.common import ROOT, atomic_json, load, stamp
from orchestration.control import Lease
from orchestration.resources import host_free_bytes
from orchestration.sampling import record_samples
from scripts._common import db_endpoint, history_base_url, load_dev_config

dev_cfg = load_dev_config()
db_host, db_port, _ = db_endpoint(dev_cfg)
hdfs_uri = dev_cfg['hdfs']['uri']
history_url = history_base_url(dev_cfg)

parser = argparse.ArgumentParser()
parser.add_argument(
    '--tiers',
    nargs='+',
    choices=['1000000', '10000000', 'full'],
    default=['1000000', '10000000', 'full'],
)
args = parser.parse_args()

if subprocess.check_output(['git', 'status', '--porcelain'], cwd=ROOT).strip():
    raise SystemExit('Commit changes before scale execution')

work = ROOT / 'var/scale'
work.mkdir(parents=True, exist_ok=True)
original = json.loads((ROOT / 'var/production/m123-verification.json').read_text())['source']
source = load(ROOT / 'config/development.toml')['source']['path']

with Lease(load(ROOT / 'config/development.toml'), ROOT / 'var/secrets/writer.cnf') as sampling_lease:
    sampling = record_samples(
        source,
        work / 'inputs',
        original['sha256'],
        original['rows'],
        guard=sampling_lease.guard,
    )


def history(tasks):
    """从 MapReduce JobHistory Server 拉取各阶段 Map/Reduce 任务耗时与输入记录数统计。

    Args:
        tasks: behaviorctl status 返回的任务字典列表。

    Returns:
        包含各阶段任务耗时汇总与 Reducer 计数器的列表。
    """
    results = []

    def get(url):
        """请求 JobHistory REST 接口并解析 JSON 响应。"""
        full_url = f'{history_url}/ws/v1/history/mapreduce/jobs/' + url
        with urllib.request.urlopen(full_url, timeout=10) as r:
            return json.load(r)

    for task in tasks:
        if not task['application_id']:
            continue
        job = task['application_id'].replace('application_', 'job_', 1)
        deadline = time.monotonic() + 120
        while True:
            try:
                rows = get(job + '/tasks')['tasks']['task']
                break
            except (urllib.error.HTTPError, KeyError):
                if time.monotonic() > deadline:
                    raise
                time.sleep(2)
        if isinstance(rows, dict):
            rows = [rows]
        if not rows or any(r['state'] != 'SUCCEEDED' for r in rows):
            raise RuntimeError('Task history is incomplete')

        result = dict(
            stage=task['stage'],
            application_id=task['application_id'],
            task_count=len(rows),
            task_durations={},
        )
        for kind in ('MAP', 'REDUCE'):
            durations = [r['elapsedTime'] for r in rows if r['type'] == kind]
            result['task_durations'][kind] = dict(
                count=len(durations),
                max_millis=max(durations, default=0),
                median_millis=statistics.median(durations) if durations else None,
            )

        reducers = []
        for row in rows:
            if row['type'] != 'REDUCE':
                continue
            counters = get(job + '/tasks/' + row['id'] + '/counters')['jobTaskCounters']
            input_records = None
            for group in counters.get('taskCounterGroup', []):
                for counter in group.get('counter', []):
                    if counter['name'] == 'REDUCE_INPUT_RECORDS':
                        input_records = counter.get('value', counter.get('totalCounterValue'))
            reducers.append(
                dict(
                    task_id=row['id'],
                    input_records=input_records,
                    elapsed_millis=row['elapsedTime'],
                )
            )
        result['reducers'] = reducers
        results.append(result)
    return results


results = []
for tier in args.tiers:
    root = work / tier
    root.mkdir(parents=True, exist_ok=True)
    path = source if tier == 'full' else sampling['samples'][tier]['path']
    config = root / 'config.toml'
    config.write_text(f'''baseline_version = "UBA-DOC-1.0.0"
benchmark = true
sampled = {'false' if tier == 'full' else 'true'}
[source]
path = "{path}"
[database]
host = "{db_host}"
port = {db_port}
name = "behavior_scale"
[hdfs]
uri = "{hdfs_uri}"
root = "/behavior-scale/v1/{tier}"
[paths]
work_dir = "{root}"
''')
    base = [str(ROOT / 'scripts/behaviorctl'), '--config', str(config), '--baseline', 'UBA-DOC-1.0.0']

    def run(name, options, credentials='writer'):
        """调用 behaviorctl 子命令，校验退出码与 SUCCEEDED 状态并返回 JSON 结果。"""
        with (root / (name + '.json')).open('w') as out, (root / (name + '.log')).open('w') as err:
            cmd = base + ['--credentials', str(ROOT / f'var/secrets/scale_{credentials}.cnf')] + options
            result = subprocess.run(cmd, stdout=out, stderr=err)
        if result.returncode:
            raise SystemExit(f'{tier} {name} failed; inspect {root}')
        value = json.loads((root / (name + '.json')).read_text())
        assert value['status'] == 'SUCCEEDED'
        return value

    started = time.monotonic()
    begin = stamp()
    linux_before = shutil.disk_usage(ROOT).free
    host_before = host_free_bytes()
    required = 120 * 1024**3
    method = 'original conservative full-run reserve'

    # 全量运行前执行磁盘准入检查：默认保留 120 GiB，不足时依据 1000 万档位实测峰值按比例估算
    if tier == 'full' and (
        linux_before < required or host_before is None or host_before < required
    ):
        previous = next((r for r in results if r['tier'] == '10000000'), None)
        if not previous or previous.get('peak_increment_bytes') is None:
            raise SystemExit(
                'Full-run admission requires 120 GiB or observed 10M peak evidence'
            )
        required = int(
            previous['peak_increment_bytes'] * (original['rows'] / 10_000_000) * 1.5
            + 20 * 1024**3
        )
        method = 'observed 10M incremental peak scaled by rows, multiplied by 1.5, plus 20 GiB'
        if linux_before < required or host_before is None or host_before < required:
            raise SystemExit(
                'Full-run estimated disk peak does not fit both Linux and host volume'
            )

    admission = dict(
        linux_free=linux_before,
        host_free=host_before,
        required_free=required if tier == 'full' else 20 * 1024**3,
        method=method if tier == 'full' else 'heavy-task minimum reserve',
    )
    run('migrate', ['migrate'], 'migrator')
    batch = run('ingest', ['ingest', '--source-url', 'https://tianchi.aliyun.com/dataset/649'])[
        'batch_id'
    ]
    outcome = run(
        'pipeline',
        ['pipeline', '--batch-id', batch, '--through', 'J04summary', '--reducers', '2'],
    )
    status = run('status', ['status', '--batch-id', batch])

    actual = outcome['quality']['rows']['raw_rows']
    expected = original['rows'] if tier == 'full' else int(tier)
    assert actual == expected

    end = stamp()
    telemetry = ROOT / 'var/production/resource-telemetry.jsonl'
    observations = []
    if telemetry.exists():
        for line in telemetry.read_text().splitlines():
            point = json.loads(line)
            if begin <= point['observed_at'].replace('+00:00', 'Z') <= end:
                observations.append(point)

    peak_increment = (
        max(0, linux_before - min(x['linux_free'] for x in observations))
        if observations
        else None
    )
    report = dict(
        tier=tier,
        status='PASS',
        sampled=tier != 'full',
        synthetic=False,
        batch_id=batch,
        rows=actual,
        started_at=begin,
        finished_at=stamp(),
        seconds=time.monotonic() - started,
        disk_admission=admission,
        peak_increment_bytes=peak_increment,
        resource_observations=len(observations),
        min_memory_available=min((x['mem_available'] for x in observations), default=None),
        scope='M1-M2 analysis throughput; record samples are not prediction evidence',
        quality=outcome['quality'],
        tasks=status['tasks'],
        task_history=history(status['tasks']),
    )
    atomic_json(root / 'verification.json', report)
    results.append(report)
    print(json.dumps({'tier': tier, 'status': 'PASS', 'seconds': report['seconds']}), flush=True)

atomic_json(
    work / 'verification.json',
    dict(status='PASS', tiers=results, sampling=sampling, observed_at=stamp()),
)
