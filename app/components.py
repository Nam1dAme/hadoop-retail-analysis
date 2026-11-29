"""Streamlit 前端公共样式注入、格式化工具与交互组件。"""

import base64
from datetime import date
from html import escape
from pathlib import Path

import streamlit as st


@st.cache_data
def _load_theme_css():
    """读取主题样式表并将本地 WOFF2 字体以 Base64 Data URI 内联进 CSS。"""
    assets = Path(__file__).parent / 'assets'
    css = (assets / 'theme.css').read_text(encoding='utf-8')
    for name in ('plex', 'noto'):
        encoded = base64.b64encode((assets / f'{name}.woff2').read_bytes()).decode('ascii')
        css = css.replace('{{' + name + '}}', encoded)
    return css


def install_style():
    """向当前 Streamlit 页面注入内联主题样式表。"""
    st.html('<style>' + _load_theme_css() + '</style>')


def h(value):
    """对任意值执行 HTML 属性与正文转义，防止注入。"""
    return escape(str(value), quote=True)


def empty(title, message):
    """渲染统一的空状态占位卡片。"""
    st.html(f'<div class="empty-state"><h3>{h(title)}</h3><p>{h(message)}</p></div>')


def section(title, note=''):
    """渲染面板区块标题与辅助说明文字。"""
    st.html(f'<div class="section-title"><h2>{h(title)}</h2><p>{h(note)}</p></div>')


def metrics(items):
    """渲染指标条网格组件，每项为 ``(标题, 数值, 说明)`` 三元组。"""
    st.html(
        '<div class="metric-strip">'
        + ''.join(
            f'<div class="metric"><span>{h(label)}</span>'
            f'<strong>{h(value)}</strong><small>{h(note)}</small></div>'
            for label, value, note in items
        )
        + '</div>'
    )


def number(value):
    """将整数计数格式化为千分位字符串，空值显示为破折号。"""
    return f'{int(value):,}' if value is not None else '—'


def ratio(value):
    """将比率数值格式化为两位小数百分比，空值显示为不可计算提示。"""
    return f'{float(value):.2%}' if value is not None else '无可计算样本'


def filters(page):
    """渲染观察期日期区间表单并返回当前页面持久化的起止日期参数。

    Args:
        page: 页面标识前缀，用于隔离各页面的日期表单与 session_state 状态。

    Returns:
        包含 ISO 格式 ``start`` 与 ``end`` 的字典。
    """
    with st.form(page + '_dates', border=False):
        a, b, c = st.columns([2, 2, 1], vertical_alignment='bottom')
        with a:
            start = st.date_input(
                '开始日期',
                date(2017, 11, 25),
                min_value=date(2017, 11, 25),
                max_value=date(2017, 12, 3),
                key=page + '_start',
            )
        with b:
            end = st.date_input(
                '结束日期（不含）',
                date(2017, 12, 4),
                min_value=date(2017, 11, 26),
                max_value=date(2017, 12, 4),
                key=page + '_end',
            )
        with c:
            submitted = st.form_submit_button('应用范围', use_container_width=True, type='primary')
    if submitted:
        if start >= end:
            st.error('开始日期必须早于结束日期。')
        else:
            st.session_state[page + '_window'] = (start.isoformat(), end.isoformat())
    start, end = st.session_state.get(page + '_window', ('2017-11-25', '2017-12-04'))
    return dict(start=start, end=end)


def table(rows, labels=None):
    """渲染全宽数据表；无数据时自动展示空状态卡片。"""
    if not rows:
        empty('没有匹配结果', '请检查查询条件，或切换到其他日期范围。')
        return
    st.dataframe(
        rows,
        use_container_width=True,
        hide_index=True,
        column_config={
            key: st.column_config.Column(label) for key, label in (labels or {}).items()
        },
    )


def pagination(api, path, page, params, labels=None):
    """基于签名游标栈渲染分页表格与翻页按钮，并返回当前页数据列表。

    当查询条件或固定发布版本变化时，自动重置游标栈回到第 1 页。

    Args:
        api: BehaviorAPI 客户端实例。
        path: 后端分页接口路径。
        page: 分页状态键前缀。
        params: 除 cursor/limit 外的查询参数字典。
        labels: 可选列名映射字典。

    Returns:
        当前页的 ``data`` 行列表。
    """
    identity = str(sorted(params.items())) + str(api.release['release_id'])
    if st.session_state.get(page + '_identity') != identity:
        st.session_state[page + '_identity'] = identity
        st.session_state[page + '_cursors'] = [None]
    cursors = st.session_state[page + '_cursors']
    result = api.get(path, **params, cursor=cursors[-1], limit=20)
    table(result['data'], labels)
    a, b, c = st.columns([1, 2, 1])
    with a:
        if st.button(
            '上一页',
            disabled=len(cursors) == 1,
            key=page + '_previous',
            use_container_width=True,
        ):
            cursors.pop()
            st.rerun()
    with b:
        st.caption(f'第 {len(cursors)} 页；每页最多 20 条。')
    with c:
        if st.button(
            '下一页',
            disabled=not result['meta']['has_more'],
            key=page + '_next',
            use_container_width=True,
        ):
            cursors.append(result['meta']['next_cursor'])
            st.rerun()
    return result['data']
