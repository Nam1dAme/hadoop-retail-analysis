"""从已校验的模型产物中物化封存校准分桶指标，供在线只读 API 展示。"""
import json
from pathlib import Path
from orchestration.common import ROOT, sha, ManifestError


def materialize_calibration(lease):
    """校验所有候选模型的评估产物哈希，并将十分位校准分桶写入 model_metric 表。

    Args:
        lease: 当前运行租约对象，提供数据库连接。
    """
    manifest = json.loads((ROOT / 'var/production/models.json').read_text())
    directory = ROOT / 'var/production/models' / manifest['experiment_id']
    expected = {f['path']: f['sha256'] for f in manifest['outputs']}
    candidates = manifest['selection']['candidates']
    for item in candidates:
        for split, name in [
            ('VALIDATION', 'validation_metrics.json'),
            ('TEST', 'test_metrics.json'),
        ]:
            path = directory / item['model_run_id'] / name
            if not path.exists():
                if split == 'TEST' and item['model_run_id'] not in {
                    x['model_run_id'] for x in manifest['selection']['finalists']
                }:
                    continue
                raise ManifestError('Missing sealed model metrics')
            if sha(path) != expected.get(str(path.relative_to(directory))):
                raise ManifestError('Changed model metric artifact')
            result = json.loads(path.read_text())
            score_path = (
                Path(item['validation_scores'])
                if split == 'VALIDATION'
                else directory / item['model_run_id'] / 'test.npy'
            )
            evaluation_hash = sha(score_path)
            rows = []
            for cohort, metrics in result.items():
                bins = metrics['calibration']
                if metrics['sample_count'] and (
                    len(bins) != 10
                    or sum(b['count'] for b in bins) != metrics['sample_count']
                ):
                    raise ManifestError('Calibration population differs')
                for index, bin in enumerate(bins):
                    for key in ('count', 'mean_score', 'observed_rate'):
                        rows.append(
                            (
                                item['model_run_id'],
                                split,
                                cohort,
                                f'calibration_{index}_{key}',
                                bin[key],
                                metrics['sample_count'],
                                metrics['positive_count'],
                                metrics.get('reason'),
                                evaluation_hash,
                            )
                        )
            if rows:
                with lease.db.cursor() as q:
                    q.executemany(
                        'INSERT INTO model_metric VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) '
                        'ON DUPLICATE KEY UPDATE value=VALUES(value),'
                        'sample_count=VALUES(sample_count),'
                        'positive_count=VALUES(positive_count),'
                        'reason=VALUES(reason),evaluation_hash=VALUES(evaluation_hash)',
                        rows,
                    )
