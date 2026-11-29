"""只读业务查询 FastAPI 服务；所有业务读取严格限定于不可变 READY 发布版本，不访问 GPU 或 HDFS。"""

from collections import OrderedDict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import threading
import time
from typing import Annotated, Literal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

import pymysql
from fastapi import FastAPI, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator
from starlette.exceptions import HTTPException as StarletteHTTPException

from orchestration.common import ROOT, BASELINE, dataset_window, fingerprint, load
from .database import Pool
from .ranking import CandidateBudgetExceeded, rank_entities
from .security import Cursors, CursorError

COUNT_FIELDS = {
    'event_count',
    'pv_count',
    'buy_count',
    'cart_count',
    'fav_count',
    'uv',
    'pv_users',
    'pv_buy_users',
    'active_users',
    'first_observed_users',
    'return_next_users',
    'history_event_count',
    'raw_rows',
    'accepted_rows',
    'rejected_rows',
    'in_scope_rows',
    'outside_rows',
    'sample_count',
    'positive_count',
    'negative_count',
    'parameter_count',
    'value_count',
    'source_bytes',
    'rows',
    'seen_count',
    'unseen_count',
}


def public(value, key=''):
    """递归将查询结果规范化为可安全 JSON 序列化的公开响应结构。

    将计数字段与全大写整数字段转为字符串以防前端精度丢失，时间转为 UTC ISO-8601。
    """
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, dict):
        return {k: public(v, k) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [public(x, key) for x in value]
    if isinstance(value, datetime):
        dt = (
            value.astimezone(timezone.utc)
            if value.tzinfo is not None
            else value.replace(tzinfo=timezone.utc)
        )
        return dt.isoformat().replace('+00:00', 'Z')
    if isinstance(value, date):
        return value.isoformat()
    if key in COUNT_FIELDS:
        return str(int(value))
    if key.isupper() and isinstance(value, int):
        return str(value)
    return float(value) if isinstance(value, Decimal) else value


class Fault(Exception):
    """封装带 HTTP 状态码、业务错误码与中文提示的受控接口异常。"""

    def __init__(self, status, code, message):
        self.status, self.code, self.message = status, code, message


class Params(BaseModel):
    """禁止未知额外参数的查询模型基类。"""

    model_config = ConfigDict(extra='forbid')


class ReleaseParams(Params):
    """仅包含发布版本 ID 的基础查询参数。"""

    release_id: UUID


class WindowParams(ReleaseParams):
    """带可选左闭右开日期窗口的查询参数。"""

    # 边界与缺省值由 create_app 根据配置推导，避免第二份写死的观察期。
    start: date | None = None
    end: date | None = None

    @model_validator(mode='after')
    def valid_window(self):
        """校验 `start` 与 `end` 成对提供且满足 `start < end`。"""
        if (self.start is None) != (self.end is None):
            raise ValueError('start and end must be supplied together')
        if self.start is not None and self.start >= self.end:
            raise ValueError('Date range requires start<end; end is exclusive')
        return self


class PageParams(Params):
    """游标分页参数模型。"""

    cursor: str | None = None
    limit: int = Field(default=20, ge=1, le=100)


class TrendsParams(WindowParams):
    """趋势接口查询参数（支持按日或按小时聚合）。"""

    granularity: Literal['day', 'hour'] = 'day'


class EntityParams(WindowParams, PageParams):
    """商品/类目排行接口查询参数。"""

    entity_type: Literal['ITEM', 'CATEGORY'] = 'ITEM'
    behavior: Literal['pv', 'buy', 'cart', 'fav'] = 'pv'


class EntityTrendParams(WindowParams):
    """单实体每日行为趋势查询参数。"""

    entity_type: Literal['ITEM', 'CATEGORY'] = 'ITEM'


class PredictionParams(ReleaseParams, PageParams):
    """用户预测结果列表查询参数。"""

    mode: Literal['TEST', 'FORECAST'] = 'FORECAST'
    model_run_id: UUID | None = None
    user_id: str | None = Field(default=None, pattern=r'^\d{1,20}$')


class TasksParams(ReleaseParams, PageParams):
    """任务运行审计列表分页参数。"""

    pass


class Cache:
    """带 60 秒 TTL、LRU 容量上限与并发单飞抑制（single-flight）的内存缓存。"""

    def __init__(self, max_entries=256, max_ephemeral=128):
        """初始化常规缓存池、临时缓存池与并发锁表。"""
        self.lock = threading.Lock()
        self.values = OrderedDict()
        self.ephemeral_values = OrderedDict()
        self.inflight = {}
        self.max_entries = max_entries
        self.max_ephemeral = max_ephemeral

    def get(self, key, producer, *, ephemeral=False):
        """读取缓存项；未命中或过期时通过键级锁串行回源并按 LRU 淘汰。"""
        store = self.ephemeral_values if ephemeral else self.values
        limit = self.max_ephemeral if ephemeral else self.max_entries
        now_ts = time.monotonic()
        with self.lock:
            cached = store.get(key)
            if cached and cached[0] > now_ts:
                store.move_to_end(key)
                return cached[1]
            key_lock = self.inflight.get(key)
            if key_lock is None:
                key_lock = threading.Lock()
                self.inflight[key] = key_lock
        with key_lock:
            now_ts = time.monotonic()
            with self.lock:
                cached = store.get(key)
                if cached and cached[0] > now_ts:
                    store.move_to_end(key)
                    return cached[1]
            value = producer()
            with self.lock:
                store[key] = (time.monotonic() + 60, value)
                store.move_to_end(key)
                while len(store) > limit:
                    store.popitem(last=False)
                self.inflight.pop(key, None)
            return value


def create_app(config=None, pool=None, cursor_key=None):
    """创建并装配只读业务查询 FastAPI 应用实例。

    Args:
        config: 可选配置字典；缺省时加载 `config/development.toml`。
        pool: 可选只读数据库连接池。
        cursor_key: 可选分页游标签名密钥字节串。

    Returns:
        配置完成的 `FastAPI` 实例。
    """
    config = config or load(ROOT / 'config/development.toml')
    window = dataset_window(config)
    source_start = window['start']
    source_end = window['exclusive_end']  # 右开边界；配置 end_date 为包含的末日
    business_tz = str(config.get('dataset', {}).get('timezone', 'Asia/Shanghai'))
    business_zone = ZoneInfo(business_tz)
    db = pool or Pool(config, ROOT / 'var/secrets/reader.cnf')
    if cursor_key is None:
        cursor_key = (ROOT / 'var/secrets/cursor.key').read_bytes()
    signer = Cursors(cursor_key)
    cache = Cache()
    app = FastAPI(
        title='零售观察：Hadoop 电商用户行为分析与预测系统 · 只读 API',
        version='1.0.0',
        openapi_url='/api/v1/openapi.json',
        docs_url='/api/v1/docs',
    )

    @app.middleware('http')
    async def envelope(request: Request, call_next):
        """为每个请求注入唯一 request_id、统一错误封装与安全响应头。"""
        request.state.request_id = str(uuid4())
        try:
            response = await call_next(request)
        except CandidateBudgetExceeded:
            response = JSONResponse(
                {
                    'error': {
                        'code': 'DEPENDENCY_UNAVAILABLE',
                        'message': '候选实体数量超过上限，请缩小日期范围或更换筛选条件后重试。',
                        'request_id': request.state.request_id,
                    }
                },
                status_code=503,
            )
        except (pymysql.MySQLError, TimeoutError, OSError) as error:
            timed_out = isinstance(error, TimeoutError) or (
                isinstance(error, pymysql.MySQLError)
                and error.args
                and error.args[0] in (1969, 3024)
            )
            message = (
                '查询超过时限，请调整查询范围或分页后重试。'
                if timed_out
                else '结果库暂不可用，请稍后重试。'
            )
            response = JSONResponse(
                {
                    'error': {
                        'code': 'DEPENDENCY_UNAVAILABLE',
                        'message': message,
                        'request_id': request.state.request_id,
                    }
                },
                status_code=503,
            )
        except Exception:
            response = JSONResponse(
                {
                    'error': {
                        'code': 'INTERNAL_ERROR',
                        'message': '查询未完成，请保留请求编号重试。',
                        'request_id': request.state.request_id,
                    }
                },
                status_code=500,
            )
        response.headers['X-Request-ID'] = request.state.request_id
        response.headers['X-Content-Type-Options'] = 'nosniff'
        return response

    @app.exception_handler(Fault)
    async def fault_handler(request, exc):
        """将业务 `Fault` 异常转换为标准错误 JSON 响应。"""
        return JSONResponse(
            {
                'error': {
                    'code': exc.code,
                    'message': exc.message,
                    'request_id': request.state.request_id,
                }
            },
            status_code=exc.status,
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException):
        """将框架级 HTTP 异常转换为统一错误结构与中文提示。"""
        code_map = {404: 'NOT_FOUND', 405: 'METHOD_NOT_ALLOWED'}
        msg_map = {404: '请求的接口或资源不存在。', 405: '不支持该请求方法。'}
        code = code_map.get(exc.status_code, 'HTTP_ERROR')
        message = msg_map.get(exc.status_code, str(exc.detail) if exc.detail else '请求失败。')
        return JSONResponse(
            {
                'error': {
                    'code': code,
                    'message': message,
                    'request_id': request.state.request_id,
                }
            },
            status_code=exc.status_code,
        )

    @app.exception_handler(CursorError)
    async def cursor_handler(request, exc):
        """处理签名校验失败或条件变更导致的无效分页游标。"""
        return await fault_handler(
            request,
            Fault(422, 'INVALID_QUERY', '分页游标无效或查询条件已经变化。'),
        )

    @app.exception_handler(RequestValidationError)
    async def invalid_handler(request, exc):
        """处理 Pydantic 查询/路径参数校验错误。"""
        return await fault_handler(
            request,
            Fault(422, 'INVALID_QUERY', '请检查日期、编号、枚举值和查询参数。'),
        )

    def check_release_status(row):
        """校验数据版本存在且处于 `READY` 可读状态。"""
        if not row:
            raise Fault(404, 'NOT_FOUND', '数据版本不存在。')
        if row['status'] == 'RETIRED':
            raise Fault(410, 'RELEASE_RETIRED', '数据版本已停用。')
        if row['status'] != 'READY':
            raise Fault(409, 'RELEASE_NOT_READY', '数据版本尚未发布。')
        return row

    def ready(release):
        """按 ID 查询并确认目标数据版本处于 `READY` 状态。"""
        return check_release_status(
            db.one('SELECT * FROM data_release WHERE release_id=%s', (str(release),))
        )

    def scope(p):
        """解析并校验查询日期窗口是否完全落于数据集观察期内。"""
        start = p.start or source_start
        end = p.end or source_end
        if not source_start <= start < end <= source_end:
            raise Fault(
                422,
                'INVALID_QUERY',
                'Date range must be inside the observation window; end is exclusive',
            )
        return start, end

    def response(request, data, release=None, next_cursor=None, has_more=False):
        """构造含 `data`/`meta` 信封与 2 MiB 载荷上限保护的 JSON 响应。"""
        result = public(
            dict(
                data=data,
                meta=dict(
                    release_id=str(release) if release else None,
                    baseline_version=BASELINE,
                    request_id=request.state.request_id,
                    next_cursor=next_cursor,
                    has_more=has_more,
                    business_timezone=business_tz,
                ),
            )
        )
        payload = json.dumps(result, ensure_ascii=False, allow_nan=False).encode('utf-8')
        if len(payload) > 2 * 1024 ** 2:
            raise Fault(422, 'INVALID_QUERY', '结果过大，请缩小查询范围或分页。')
        return Response(content=payload, media_type='application/json')

    def context(route, p, extra=None):
        """生成不含游标字段的查询上下文指纹，用于缓存键与游标防篡改绑定。"""
        values = p.model_dump(mode='json')
        values.pop('cursor', None)
        return fingerprint(dict(route=route, params=values, extra=extra))

    def paged(request, p, route, rows, position, extra=None):
        """根据多取一条记录判断是否存在下一页，并签发下一页游标令牌。"""
        more = len(rows) > p.limit
        rows = rows[:p.limit]
        token = signer.encode(context(route, p, extra), position(rows[-1])) if more else None
        return response(request, rows, getattr(p, 'release_id', None), token, more)

    @app.get('/api/v1/health')
    def health(request: Request):
        """服务健康检查接口，验证只读数据库连接可用。"""
        if request.query_params:
            raise Fault(422, 'INVALID_QUERY', '健康接口不接受查询参数。')
        db.one('SELECT 1 AS ok')
        return response(request, dict(status='ok', database_available=True, baseline=BASELINE))

    def release_info(row):
        """提取数据版本公开元数据字段。"""
        return {
            k: row[k]
            for k in (
                'release_id',
                'batch_id',
                'experiment_id',
                'selected_model_id',
                'status',
                'published_at',
                'manifest_hash',
            )
        }

    @app.get('/api/v1/releases/current')
    def current(request: Request):
        """查询当前激活发布的 `READY` 数据版本及其观察/预测窗口边界。"""
        if request.query_params:
            raise Fault(422, 'INVALID_QUERY', '当前版本接口不接受查询参数。')
        row = db.one(
            'SELECT r.* FROM current_release c JOIN data_release r '
            'ON r.release_id=c.release_id WHERE c.singleton_id=1'
        )
        if not row:
            raise Fault(404, 'NO_ACTIVE_RELEASE', '尚无可用数据版本。')
        check_release_status(row)
        info = release_info(row)
        info.update(
            source_start=source_start.isoformat(),
            source_end=source_end.isoformat(),
            forecast_as_of=row['forecast_as_of'],
            forecast_window_end=row['forecast_window_end'],
        )
        return response(request, info, row['release_id'])

    @app.get('/api/v1/releases')
    def releases(request: Request, p: Annotated[PageParams, Query()]):
        """按发布时间倒序分页列出所有 `READY` 数据版本。"""
        conditions = "r.status='READY'"
        args = []
        if p.cursor:
            at, rid = signer.decode(p.cursor, context('releases', p))
            conditions += ' AND (r.published_at<%s OR (r.published_at=%s AND r.release_id>%s))'
            args += [at, at, rid]
        rows = db.all(
            'SELECT r.release_id,r.status,r.published_at,r.selected_model_id,'
            '(c.release_id=r.release_id) AS is_current FROM data_release r '
            'LEFT JOIN current_release c ON c.singleton_id=1 WHERE '
            + conditions
            + ' ORDER BY r.published_at DESC,r.release_id ASC LIMIT %s',
            (*args, p.limit + 1),
        )
        for row in rows:
            row.update(
                source_start=source_start.isoformat(),
                source_end=source_end.isoformat(),
                is_current=bool(row['is_current']),
            )
        return paged(
            request,
            p,
            'releases',
            rows,
            lambda r: [
                r['published_at'].isoformat(sep=' ') if r['published_at'] is not None else None,
                r['release_id'],
            ],
        )

    def overview_data(release_id, start, end):
        """查询并缓存指定日期区间的去重 UV、四类行为总量与浏览购买比例。"""
        key = ('overview', str(release_id), start, end)

        def query():
            result = db.one(
                'SELECT uv,pv_users,pv_buy_users FROM range_summary '
                'WHERE release_id=%s AND start_date=%s AND end_date=%s',
                (str(release_id), start, end),
            )
            if not result:
                raise Fault(404, 'NOT_FOUND', '该范围没有已发布统计。')
            counts = db.all(
                'SELECT behavior_type,SUM(event_count) AS event_count FROM event_cube '
                'WHERE release_id=%s AND date>=%s AND date<%s GROUP BY behavior_type',
                (str(release_id), start, end),
            )
            result.update({kind + '_count': 0 for kind in ('pv', 'buy', 'cart', 'fav')})
            result.update({r['behavior_type'] + '_count': int(r['event_count']) for r in counts})
            result['pv_buy_ratio'] = (
                int(result['pv_buy_users']) / int(result['pv_users'])
                if result['pv_users']
                else None
            )
            return result

        return cache.get(key, query)

    @app.get('/api/v1/overview')
    def overview(request: Request, p: Annotated[WindowParams, Query()]):
        """返回所选区间内的行为总览核心指标。"""
        ready(p.release_id)
        start, end = scope(p)
        return response(request, overview_data(p.release_id, start, end), p.release_id)

    @app.get('/api/v1/trends')
    def trends(request: Request, p: Annotated[TrendsParams, Query()]):
        """返回按日或按小时补齐零值桶的四类行为时间序列。"""
        ready(p.release_id)
        start, end = scope(p)

        def hour_bucket(day_val, hour_val):
            return datetime(
                day_val.year,
                day_val.month,
                day_val.day,
                hour_val,
                tzinfo=business_zone,
            ).isoformat()

        def query():
            rows = db.all(
                'SELECT date,hour,behavior_type,event_count FROM event_cube '
                'WHERE release_id=%s AND date>=%s AND date<%s ORDER BY date,hour,behavior_type',
                (str(p.release_id), start, end),
            )
            counts = {}
            for row in rows:
                bucket = (
                    hour_bucket(row['date'], row['hour'])
                    if p.granularity == 'hour'
                    else str(row['date'])
                )
                k = (bucket, row['behavior_type'])
                counts[k] = counts.get(k, 0) + int(row['event_count'])
            output = []
            day = start
            while day < end:
                for hour in range(24) if p.granularity == 'hour' else (None,):
                    bucket = hour_bucket(day, hour) if hour is not None else str(day)
                    for kind in ('pv', 'buy', 'cart', 'fav'):
                        output.append(
                            dict(
                                bucket_start=bucket,
                                behavior_type=kind,
                                event_count=counts.get((bucket, kind), 0),
                            )
                        )
                day += timedelta(days=1)
            return output

        return response(request, cache.get(('trends', context('trends', p)), query), p.release_id)

    @app.get('/api/v1/entities')
    def entities(request: Request, p: Annotated[EntityParams, Query()]):
        """按所选行为类型分页返回商品或类目的关注度排行榜。"""
        ready(p.release_id)
        start, end = scope(p)
        position = signer.decode(p.cursor, context('entities', p)) if p.cursor else None

        def query():
            return rank_entities(
                db,
                str(p.release_id),
                start,
                end,
                p.entity_type,
                p.behavior,
                p.limit + 1,
                position,
            )

        rows = cache.get(('entities', context('entities', p), p.cursor), query, ephemeral=True)
        rows = [
            dict(r, rank=i + 1 + (int(position[2]) if position else 0))
            for i, r in enumerate(rows)
        ]
        return paged(
            request,
            p,
            'entities',
            rows,
            lambda r: [str(r['event_count']), r['entity_id'], r['rank']],
        )

    @app.get('/api/v1/entities/{entity_id}/trend')
    def entity_trend(
        request: Request,
        entity_id: Annotated[str, Field(pattern=r'^\d{1,20}$')],
        p: Annotated[EntityTrendParams, Query()],
    ):
        """查询单个商品或类目在区间内的每日四类行为次数趋势。"""
        ready(p.release_id)
        start, end = scope(p)
        rows = db.all(
            'SELECT date,behavior_type,event_count FROM entity_daily FORCE INDEX (entity_lookup) '
            'WHERE release_id=%s AND entity_type=%s AND entity_id=%s AND date>=%s AND date<%s '
            'ORDER BY date',
            (str(p.release_id), p.entity_type, entity_id, start, end),
        )
        grouped = {}
        for row in rows:
            value = grouped.setdefault(
                str(row['date']),
                dict(date=str(row['date']), pv_count=0, buy_count=0, cart_count=0, fav_count=0),
            )
            value[row['behavior_type'] + '_count'] = row['event_count']
        return response(request, list(grouped.values()), p.release_id)

    @app.get('/api/v1/activity')
    def activity(request: Request, p: Annotated[WindowParams, Query()]):
        """查询每日活跃用户、首次观察用户、次日复访率与浏览购买比例。"""
        ready(p.release_id)
        start, end = scope(p)

        def query():
            rows = db.all(
                'SELECT a.*,r.pv_users,r.pv_buy_users FROM activity_daily a '
                'LEFT JOIN range_summary r ON r.release_id=a.release_id '
                'AND r.start_date=a.date AND r.end_date=DATE_ADD(a.date,INTERVAL 1 DAY) '
                'WHERE a.release_id=%s AND a.date>=%s AND a.date<%s ORDER BY a.date',
                (str(p.release_id), start, end),
            )
            for r in rows:
                r.pop('release_id', None)
                r['return_next_rate'] = (
                    r['return_next_users'] / r['active_users']
                    if r['active_users'] and r['return_next_users'] is not None
                    else None
                )
                r['pv_buy_ratio'] = r['pv_buy_users'] / r['pv_users'] if r['pv_users'] else None
            return rows

        return response(
            request,
            cache.get(('activity', context('activity', p)), query),
            p.release_id,
        )

    @app.get('/api/v1/users/{user_id}/activity')
    def user_activity(
        request: Request,
        user_id: Annotated[str, Field(pattern=r'^\d{1,20}$')],
        p: Annotated[WindowParams, Query()],
    ):
        """查询单个用户在区间内的每日四类行为汇总及首末条行为时间。"""
        ready(p.release_id)
        start, end = scope(p)
        rows = db.all(
            'SELECT date,pv_count,buy_count,cart_count,fav_count,first_ts,last_ts '
            'FROM user_daily WHERE release_id=%s AND user_id=%s AND date>=%s AND date<%s '
            'ORDER BY date',
            (str(p.release_id), user_id, start, end),
        )
        if not rows:
            raise Fault(404, 'NOT_FOUND', '该用户在查询范围内没有活动记录。')
        for row in rows:
            for field in ('first_ts', 'last_ts'):
                row[field] = datetime.fromtimestamp(row[field], timezone.utc)
        return response(request, rows, p.release_id)

    def _cursor_datetime(value):
        """将预测游标中的时间字段规范为 UTC 无时区 SQL 字符串。"""
        if isinstance(value, datetime):
            if value.tzinfo is not None:
                value = value.astimezone(timezone.utc).replace(tzinfo=None)
            return value.isoformat(sep=' ')
        return str(value)

    @app.get('/api/v1/predictions')
    def predictions(request: Request, p: Annotated[PredictionParams, Query()]):
        """按预测分数降序分页查询历史测试（TEST）或未来窗口（FORECAST）用户打分。"""
        release = ready(p.release_id)
        model = str(p.model_run_id or release['selected_model_id'])
        if p.mode == 'FORECAST' and model != release['selected_model_id']:
            raise Fault(422, 'INVALID_QUERY', '未来评分仅提供该版本选定的模型。')
        row = db.one(
            'SELECT model_run_id FROM model_run WHERE model_run_id=%s AND experiment_id=%s',
            (model, release['experiment_id']),
        )
        if not row:
            raise Fault(404, 'NOT_FOUND', '模型不属于该版本。')
        conditions = 'release_id=%s AND mode=%s AND model_run_id=%s'
        args = [str(p.release_id), p.mode, model]
        if p.user_id:
            conditions += ' AND user_id=%s'
            args.append(p.user_id)
        if p.cursor:
            pos = signer.decode(p.cursor, context('predictions', p, model))
            if not isinstance(pos, list) or len(pos) != 3:
                raise CursorError('Invalid prediction cursor')
            last_score, last_user, last_as_of = pos
            conditions += (
                ' AND (score<%s OR (score=%s AND (user_id>%s OR (user_id=%s AND as_of>%s))))'
            )
            args += [last_score, last_score, last_user, last_user, last_as_of]
        rows = db.all(
            'SELECT user_id,score,predicted_positive,label AS observed_label,'
            'history_event_count,as_of,window_end,model_run_id FROM prediction WHERE '
            + conditions
            + ' ORDER BY score DESC,user_id ASC,as_of ASC LIMIT %s',
            (*args, p.limit + 1),
        )
        for row in rows:
            row.update(
                predicted_positive=bool(row['predicted_positive']),
                label_status='UNOBSERVED' if p.mode == 'FORECAST' else 'OBSERVED',
            )
        return paged(
            request,
            p,
            'predictions',
            rows,
            lambda r: [r['score'], r['user_id'], _cursor_datetime(r['as_of'])],
            model,
        )

    def model_data(release, model_id):
        """汇总单个模型的配置、训练曲线、评估指标、校准分桶与基准测试记录。"""
        row = db.one(
            'SELECT * FROM model_run WHERE model_run_id=%s AND experiment_id=%s',
            (str(model_id), release['experiment_id']),
        )
        if not row:
            raise Fault(404, 'NOT_FOUND', '模型不属于该版本。')
        result = {
            k: row[k]
            for k in (
                'model_run_id',
                'algorithm',
                'status',
                'device',
                'seed',
                'best_epoch',
                'threshold',
                'parameter_count',
                'training_seconds',
                'peak_allocated_mib',
                'peak_reserved_mib',
                'rss_mib',
            )
        }
        result['config'] = json.loads(row['config_json'])
        result['hardware'] = json.loads(row['hardware_json'])
        result['history'] = db.all(
            'SELECT epoch,train_loss,validation_ap,validation_logloss,duration_seconds,'
            'sample_count,peak_gpu_mib,skipped_updates FROM model_epoch '
            'WHERE model_run_id=%s ORDER BY epoch',
            (str(model_id),),
        )
        all_metrics = db.all(
            'SELECT split,cohort,name,value,sample_count,positive_count,reason '
            'FROM model_metric WHERE model_run_id=%s ORDER BY split,cohort,name',
            (str(model_id),),
        )
        result['metrics'] = [m for m in all_metrics if not m['name'].startswith('calibration_')]
        result['calibration'] = {}
        for metric in all_metrics:
            if not metric['name'].startswith('calibration_'):
                continue
            _, index, key = metric['name'].split('_', 2)
            cohort = result['calibration'].setdefault(metric['split'], {}).setdefault(
                metric['cohort'],
                {},
            )
            val = (
                int(metric['value'])
                if key == 'count' and metric['value'] is not None
                else metric['value']
            )
            cohort.setdefault(index, dict(start=int(index) / 10, end=(int(index) + 1) / 10))[
                key
            ] = val
        for split in result['calibration'].values():
            for cohort, bins in list(split.items()):
                split[cohort] = [bins[str(i)] for i in range(10) if str(i) in bins]
        result['benchmarks'] = db.all(
            'SELECT device,`precision`,repeat_index,steps,elapsed_seconds,throughput,'
            'peak_allocated_mib,peak_reserved_mib,rss_mib FROM benchmark '
            'WHERE experiment_id=%s AND model_run_id=%s ORDER BY device,repeat_index',
            (release['experiment_id'], str(model_id)),
        )
        return result

    @app.get('/api/v1/models/{model_run_id}')
    def model(request: Request, model_run_id: UUID, p: Annotated[ReleaseParams, Query()]):
        """查询指定版本下单个模型运行的完整详情。"""
        release = ready(p.release_id)
        return response(request, model_data(release, model_run_id), p.release_id)

    @app.get('/api/v1/experiments')
    def experiments(request: Request, p: Annotated[ReleaseParams, Query()]):
        """查询当前版本关联的完整模型实验、入围算法详情、样本切分与额外种子方差。"""
        release = ready(p.release_id)

        def query():
            row = db.one(
                'SELECT experiment_id,split_version,status,selected_model_id,'
                'test_sealed_at,selection_json FROM experiment WHERE experiment_id=%s',
                (release['experiment_id'],),
            )
            selection = json.loads(row.pop('selection_json'))
            row.update(
                selection_reason=selection['reason'],
                models=[model_data(release, m['model_run_id']) for m in selection['finalists']],
            )
            manifest = json.loads(release['manifest_json'])
            row['splits'] = manifest['samples']
            row['seed_variance'] = manifest.get('seed_variance', {})
            return row

        return response(
            request,
            cache.get(('experiments', str(p.release_id)), query),
            p.release_id,
        )

    def quality_data(release):
        """查询数据批次质量汇总统计及逐项质量审计明细。"""
        batch = db.one(
            'SELECT raw_rows,accepted_rows,rejected_rows,in_scope_rows,outside_rows,status '
            'FROM data_batch WHERE batch_id=%s',
            (release['batch_id'],),
        )
        batch['metrics'] = db.all(
            'SELECT name,dimension,value AS value_count FROM quality_metric '
            'WHERE batch_id=%s ORDER BY name,dimension',
            (release['batch_id'],),
        )
        batch['source_status'] = 'provenance_pending'
        batch['scope'] = '本地研究；许可文字与链接存在差异'
        return batch

    @app.get('/api/v1/quality')
    def quality(request: Request, p: Annotated[ReleaseParams, Query()]):
        """返回数据质量与来源审计信息。"""
        release = ready(p.release_id)
        return response(request, quality_data(release), p.release_id)

    @app.get('/api/v1/tasks')
    def tasks(request: Request, p: Annotated[TasksParams, Query()]):
        """按创建时间倒序分页返回当前批次的 Hadoop 与控制任务运行记录。"""
        release = ready(p.release_id)
        args = [release['batch_id']]
        condition = 'batch_id=%s'
        if p.cursor:
            created, run = signer.decode(p.cursor, context('tasks', p))
            condition += ' AND (created_at<%s OR (created_at=%s AND run_id>%s))'
            args += [created, created, run]
        rows = db.all(
            'SELECT run_id,stage,attempt,status,application_id,started_at,finished_at,'
            'error_code,created_at FROM task_run WHERE '
            + condition
            + ' ORDER BY created_at DESC,run_id ASC LIMIT %s',
            (*args, p.limit + 1),
        )
        evidence = json.loads(release['manifest_json']).get('task_evidence', {})
        for row in rows:
            row['performance'] = evidence.get(row['run_id'])
        return paged(
            request,
            p,
            'tasks',
            rows,
            lambda r: [r['created_at'].isoformat(sep=' '), r['run_id']],
        )

    @app.get('/api/v1/reports/summary')
    def summary(request: Request, p: Annotated[ReleaseParams, Query()]):
        """生成可下载的版本汇总报告（版本元数据、全期总览与数据质量）。"""
        release = ready(p.release_id)
        return response(
            request,
            dict(
                release=release_info(release),
                overview=overview_data(p.release_id, source_start, source_end),
                quality=quality_data(release),
            ),
            p.release_id,
        )

    return app
