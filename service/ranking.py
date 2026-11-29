"""基于每日有序流与未见得分上界证明的精确区间 TopK 排行算法。"""

from datetime import timedelta
import time


class CandidateBudgetExceeded(TimeoutError):
    """精确实体排行超出候选集数量上限时抛出，避免返回不完整排行。"""


def rank_entities(
    db,
    release,
    start,
    end,
    kind,
    behavior,
    limit,
    position=None,
    *,
    chunk=128,
    max_candidates=100000,
    budget_seconds=4.5,
):
    """在指定日期区间内精确计算商品或类目的 TopK 行为排行。

    通过按日降序拉取候选实体并累加其完整区间计数，同时利用各日流尾部计数之和作为
    未见实体的得分上界（Threshold Algorithm），在保证精确性的前提下避免全表扫描。

    Args:
        db: 只读数据库连接池。
        release: 数据版本 ID。
        start: 起始日期（含）。
        end: 结束日期（不含）。
        kind: 实体类型（ITEM 或 CATEGORY）。
        behavior: 行为类型（pv/buy/cart/fav）。
        limit: 期望返回的最大条数。
        position: 可选游标位置 ``[event_count, entity_id, ...]``，用于向后翻页。
        chunk: 每轮从单个日期流拉取的批大小。
        max_candidates: 候选实体数硬上限，超出则抛出 CandidateBudgetExceeded。
        budget_seconds: 整体查询时间预算（秒）。

    Returns:
        按 ``event_count`` 降序、``entity_id`` 升序排列的精确结果列表。
    """
    deadline = time.monotonic() + budget_seconds
    days = []
    day = start
    while day < end:
        days.append(day)
        day += timedelta(days=1)
    streams = {day: dict(cursor=None, upper=None, done=False) for day in days}
    totals = {}

    def read(sql, args):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('Entity ranking exceeded its bounded query budget')
        return db.all(sql, args, timeout=remaining)

    def eligible():
        rows = [
            dict(entity_id=entity, event_count=count)
            for entity, count in totals.items()
            if position is None
            or count < int(position[0])
            or (count == int(position[0]) and entity > position[1])
        ]
        rows.sort(key=lambda row: (-row['event_count'], row['entity_id']))
        return rows

    while True:
        new = set()
        for day, stream in streams.items():
            if stream['done']:
                continue
            args = [release, kind, behavior, day]
            seek = ''
            if stream['cursor']:
                count, entity = stream['cursor']
                seek = ' AND (event_count<%s OR (event_count=%s AND entity_id>%s))'
                args.extend((count, count, entity))
            rows = read(
                'SELECT entity_id,event_count FROM entity_daily FORCE INDEX (entity_rank_daily) '
                'WHERE release_id=%s AND entity_type=%s AND behavior_type=%s AND date=%s'
                + seek
                + ' ORDER BY event_count DESC,entity_id ASC LIMIT %s',
                (*args, chunk),
            )
            for row in rows:
                if row['entity_id'] not in totals:
                    new.add(row['entity_id'])
            stream['done'] = len(rows) < chunk
            stream['upper'] = 0 if stream['done'] else int(rows[-1]['event_count'])
            if rows:
                stream['cursor'] = (int(rows[-1]['event_count']), rows[-1]['entity_id'])
        if len(totals) + len(new) > max_candidates:
            raise CandidateBudgetExceeded(
                'Entity ranking candidate budget exceeded; no partial result returned'
            )
        # 对每个新候选实体补齐完整日期区间总和，绝不仅累加每日 TopK 片段。
        ids = sorted(new)
        totals.update((entity, 0) for entity in ids)
        for offset in range(0, len(ids), 128):
            subset = ids[offset:offset + 128]
            marks = ','.join(['%s'] * len(subset))
            rows = read(
                'SELECT entity_id,SUM(event_count) AS event_count FROM entity_daily '
                'FORCE INDEX (entity_lookup) WHERE release_id=%s AND entity_type=%s '
                'AND entity_id IN ('
                + marks
                + ') AND behavior_type=%s AND date>=%s AND date<%s GROUP BY entity_id',
                (release, kind, *subset, behavior, start, end),
            )
            for row in rows:
                totals[row['entity_id']] = int(row['event_count'])
        ordered = eligible()
        upper = sum(stream['upper'] or 0 for stream in streams.values())
        exhausted = all(stream['done'] for stream in streams.values())
        # 使用严格大于（>）可同时证明同分时的 ID 字典序也已最终确定。
        if exhausted or (len(ordered) >= limit and ordered[limit - 1]['event_count'] > upper):
            if time.monotonic() > deadline:
                raise TimeoutError('Entity ranking exceeded its bounded query budget')
            return ordered[:limit]
