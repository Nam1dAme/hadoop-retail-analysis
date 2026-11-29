"""隔离集成测试共享的 pytest fixture 配置。"""

import configparser
import getpass
import os
import secrets
from uuid import uuid4

import pymysql
import pytest
from fastapi.testclient import TestClient

from orchestration.common import ROOT, encode, fingerprint, load, now
from orchestration.database import connect, migrate
from service.api import create_app
from service.database import Pool


@pytest.fixture(scope='session')
def api():
    """初始化隔离的 MariaDB 测试数据与只读 API TestClient。

    执行表结构迁移、创建只读测试账号，并写入覆盖 READY/STAGING/RETIRED
    发布版本及预测、汇总明细的合成测试数据。

    Returns:
        包含 TestClient、各状态 release_id、模型映射、配置与连接池的字典。
    """
    config = load(ROOT / 'var/fixtures/test.toml')
    with connect(config, ROOT / 'var/secrets/test_migrator.cnf') as db:
        migrate(db)

    # 若测试只读凭据尚不存在，则以 0600 权限原子创建
    secret = ROOT / 'var/secrets/test_reader.cnf'
    if not secret.exists():
        secret.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        password = secrets.token_hex(24)
        with os.fdopen(
            os.open(secret, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600),
            'w',
        ) as f:
            f.write(f'[client]\nuser=behavior_test_reader\npassword={password}\n')

    parsed = configparser.ConfigParser()
    parsed.read(secret)
    with pymysql.connect(
        unix_socket=str(ROOT / 'var/mariadb/server.sock'),
        user=getpass.getuser(),
        autocommit=True,
    ) as admin, admin.cursor() as q:
        q.execute(
            'CREATE USER IF NOT EXISTS %s@%s IDENTIFIED BY %s',
            ('behavior_test_reader', '127.0.0.1', parsed['client']['password']),
        )
        q.execute(
            'GRANT SELECT ON behavior_test_m123.* TO %s@%s',
            ('behavior_test_reader', '127.0.0.1'),
        )

    experiment = str(uuid4())
    release = str(uuid4())
    staging = str(uuid4())
    retired = str(uuid4())
    models = {k: str(uuid4()) for k in ('CONSTANT', 'LOGISTIC', 'GRU')}

    # 写入最小闭环的合成实验、模型指标、三态版本及分析聚合表记录
    with connect(config, ROOT / 'var/secrets/test_writer.cnf') as db, db.cursor() as q:
        q.execute('SELECT batch_id FROM data_batch LIMIT 1')
        row = q.fetchone()
        if row is None:
            batch = str(uuid4())
            ts = now()
            q.execute(
                'INSERT INTO data_batch VALUES(%s,%s,NULL,%s,100,%s,%s,NULL,%s,%s,%s,2,2,0,2,0,NULL,%s,%s,%s)',
                (
                    batch,
                    str(ROOT / 'var/fixtures/sample-a.csv'),
                    fingerprint(batch),
                    ts,
                    ts,
                    'behavior-v1',
                    'UBA-DOC-1.0.0',
                    'SUCCEEDED',
                    '{}',
                    ts,
                    ts,
                ),
            )
        else:
            batch = row['batch_id']

        selection = {
            'reason': 'synthetic API fixture',
            'finalists': [{'algorithm': k, 'model_run_id': v} for k, v in models.items()],
        }
        q.execute(
            'INSERT INTO experiment VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
            (
                experiment,
                batch,
                'synthetic-api-fixture',
                'synthetic',
                fingerprint(experiment),
                fingerprint({}),
                'SUCCEEDED',
                models['LOGISTIC'],
                now(),
                encode(selection),
                now(),
                now(),
            ),
        )
        for k, v in models.items():
            q.execute(
                'INSERT INTO model_run(model_run_id,experiment_id,algorithm,status,seed,'
                'config_hash,config_json,device,parameter_count,hardware_json,created_at,'
                'updated_at,threshold,training_seconds) '
                'VALUES(%s,%s,%s,%s,42,%s,%s,%s,%s,%s,%s,%s,.5,1)',
                (
                    v,
                    experiment,
                    k,
                    'SUCCEEDED',
                    fingerprint(v),
                    '{"synthetic":true}',
                    'cpu',
                    0 if k == 'CONSTANT' else 15,
                    '{}',
                    now(),
                    now(),
                ),
            )
            for split in ('VALIDATION', 'TEST'):
                q.execute(
                    'INSERT INTO model_metric VALUES(%s,%s,%s,%s,.5,2,1,NULL,%s)',
                    (v, split, 'ALL', 'ap', '0' * 64),
                )

        manifest = {
            'samples': {
                k: {'rows': 2, 'positive_count': 1}
                for k in ('TRAIN', 'VALIDATION', 'TEST')
            }
        }
        for rid, status in ((release, 'READY'), (staging, 'STAGING'), (retired, 'RETIRED')):
            q.execute(
                'INSERT INTO data_release VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',
                (
                    rid,
                    batch,
                    experiment,
                    models['LOGISTIC'],
                    status,
                    'synthetic',
                    fingerprint(rid),
                    encode(manifest),
                    '2017-12-03 16:00:00',
                    '2017-12-04 16:00:00',
                    now(),
                    now(),
                ),
            )

        q.execute(
            'UPDATE current_release SET release_id=%s,generation=generation+1 WHERE singleton_id=1',
            (release,),
        )
        q.execute(
            'INSERT INTO event_cube VALUES(%s,%s,0,%s,2)',
            (release, '2017-11-25', 'pv'),
        )
        q.execute(
            'INSERT INTO range_summary VALUES(%s,%s,%s,2,2,1,2)',
            (release, '2017-11-25', '2017-12-04'),
        )
        q.execute(
            'INSERT INTO range_summary VALUES(%s,%s,%s,2,2,1,2)',
            (release, '2017-11-25', '2017-11-26'),
        )
        q.execute(
            'INSERT INTO activity_daily VALUES(%s,%s,2,2,NULL)',
            (release, '2017-11-25'),
        )
        q.execute(
            'INSERT INTO user_daily VALUES(%s,%s,%s,1,0,0,0,1511539200,1511539200,1)',
            (release, '001', '2017-11-25'),
        )
        for entity in ('001', '10', '2'):
            q.execute(
                'INSERT INTO entity_daily VALUES(%s,%s,%s,%s,%s,2)',
                (release, '2017-11-25', 'ITEM', entity, 'pv'),
            )
        for mode in ('TEST', 'FORECAST'):
            for i, user in enumerate(('001', '10', '2')):
                q.execute(
                    'INSERT INTO prediction VALUES(%s,%s,%s,%s,%s,%s,.5,1,%s,3,%s)',
                    (
                        release,
                        mode,
                        models['LOGISTIC'],
                        user,
                        '2017-12-03 16:00:00',
                        '2017-12-04 16:00:00',
                        None if mode == 'FORECAST' else i % 2,
                        fingerprint([mode, user]),
                    ),
                )

    pool = Pool(config, secret)
    with TestClient(create_app(config, pool=pool, cursor_key=b'x' * 32)) as client:
        yield dict(
            client=client,
            release=release,
            staging=staging,
            retired=retired,
            models=models,
            config=config,
            pool=pool,
        )
