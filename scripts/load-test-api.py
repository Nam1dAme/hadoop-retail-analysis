#!/usr/bin/env python3
"""API 并发压测脚本（NF-05）：10 并发读请求持续 5 分钟，并单独记录冷启动首包耗时。"""
from array import array
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from orchestration.common import ROOT, atomic_json, load, stamp
from orchestration.control import Lease
from scripts._common import api_base_url, load_dev_config


class ReleaseSwitchError(RuntimeError):
    """压测过程中活跃发布版本发生变化时抛出的异常。"""


def main():
    """重启 Web 服务、采集冷启动耗时、执行 10 并发 300 秒压测并落盘报告。"""
    cfg = load_dev_config()
    base = api_base_url(cfg)
    release = json.loads((ROOT / 'var/production/release.json').read_text())['release_id']

    def read(route, params):
        """发起单次 API GET 请求并校验返回的 release_id 与基线一致。"""
        started = time.perf_counter()
        url = base + route + '?' + urllib.parse.urlencode(params)
        with urllib.request.urlopen(url, timeout=10) as response:
            result = json.load(response)
        if result['meta']['release_id'] != release:
            raise ReleaseSwitchError('Release switched inside benchmark')
        return time.perf_counter() - started, result

    scenarios = [
        ('/overview', {}),
        ('/trends', {'granularity': 'day'}),
        ('/activity', {}),
        ('/entities', {'entity_type': 'ITEM', 'behavior': 'pv', 'limit': 20}),
        ('/predictions', {'mode': 'FORECAST', 'limit': 20}),
        ('/tasks', {'limit': 20}),
    ]
    cold = []

    with Lease(load(ROOT / 'config/development.toml'), ROOT / 'var/secrets/writer.cnf') as lease:
        # 冷启动耗时需基于全新启动的 API 进程缓存，而非浏览器预热后的缓存
        with (ROOT / 'var/production/load-test-restart.log').open('w') as log:
            for action in ('stop', 'start'):
                subprocess.run(
                    [str(ROOT / '.venv/bin/python'), 'scripts/web-service.py', action],
                    cwd=ROOT,
                    stdout=log,
                    stderr=log,
                    check=True,
                )

        for route, params in list(scenarios):
            params['release_id'] = release
            elapsed, value = read(route, params)
            cold.append(dict(route=route, seconds=elapsed))
            if route in ('/entities', '/predictions') and value['meta']['next_cursor']:
                next_params = dict(params, cursor=value['meta']['next_cursor'])
                read(route, next_params)
                scenarios.append((route, next_params))

        for _, params in scenarios:
            params['release_id'] = release

        lock = threading.Lock()
        stop_event = threading.Event()
        latencies = array('d')
        errors = []
        error_count = 0
        counts = {}
        started = time.monotonic()
        deadline = started + 300

        def worker(index):
            """单个并发工作线程：轮询所有压测场景直到达到截止时间或收到停止信号。"""
            nonlocal error_count
            step = index
            while time.monotonic() < deadline and not stop_event.is_set():
                route, params = scenarios[step % len(scenarios)]
                step += 1
                tick = time.perf_counter()
                try:
                    elapsed, _ = read(route, params)
                except ReleaseSwitchError:
                    stop_event.set()
                    raise
                except Exception as error:
                    elapsed = time.perf_counter() - tick
                    with lock:
                        error_count += 1
                        if len(errors) < 20:
                            errors.append(dict(route=route, error=type(error).__name__))
                with lock:
                    latencies.append(elapsed)
                    counts[route] = counts.get(route, 0) + 1

        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = [pool.submit(worker, i) for i in range(10)]
            while not all(f.done() for f in futures):
                lease.guard()
                time.sleep(0.5)
            for future in futures:
                future.result()

        elapsed = time.monotonic() - started
        ordered = sorted(latencies)
        if not ordered:
            report = dict(
                status='FAIL',
                release_id=release,
                concurrency=10,
                duration_seconds=elapsed,
                requests=0,
                p95_seconds=None,
                error_rate=1.0,
                errors=errors,
                requests_by_route=counts,
                cold_timings=cold,
                observed_at=stamp(),
            )
            atomic_json(ROOT / 'var/production/api-load-test.json', report)
            print(json.dumps(report))
            raise SystemExit(1)

        p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]
        error_rate = error_count / len(ordered)
        report = dict(
            status='PASS' if p95 <= 2 and error_rate < 0.01 and elapsed >= 300 else 'FAIL',
            release_id=release,
            concurrency=10,
            duration_seconds=elapsed,
            requests=len(ordered),
            p95_seconds=p95,
            error_rate=error_rate,
            errors=errors,
            requests_by_route=counts,
            cold_timings=cold,
            observed_at=stamp(),
        )
        atomic_json(ROOT / 'var/production/api-load-test.json', report)
        print(json.dumps(report))
        if report['status'] != 'PASS':
            raise SystemExit(1)


if __name__ == '__main__':
    main()
