"""Streamlit 工作台通用样式注入、格式化与分页/筛选 UI 组件。"""

import base64
from datetime import date, timedelta
from html import escape
from pathlib import Path

import streamlit as st


@st.cache_data
def _load_theme_css():
    """读取主题样式表并内联 Base64 编码字体资源。"""
    assets = Path(__file__).parent / 'assets'
    css = (assets / 'theme.css').read_text(encoding='utf-8')
    for name in ('plex', 'noto'):
        encoded = base64.b64encode((assets / f'{name}.woff2').read_bytes()).decode('ascii')
        css = css.replace('{{' + name + '}}', encoded)
    return css


def install_style():
    """向当前 Streamlit 页面注入全局自定义主题 CSS。"""
    st.html('<style>' + _load_theme_css() + '</style>')


def h(value):
    """对任意值执行 HTML 转义，防止模板拼接引入注入风险。"""
    return escape(str(value), quote=True)


def empty(title, message):
    """渲染统一的空状态提示卡片。"""
    st.html(f'<div class="empty-state"><h3>{h(title)}</h3><p>{h(message)}</p></div>')


def section(title, note=''):
    """渲染面板分区标题与副标题说明。"""
    st.html(f'<div class="section-title"><h2>{h(title)}</h2><p>{h(note)}</p></div>')


def metrics(items):
    """将 `(标签, 数值, 备注)` 列表渲染为横向核心指标条。"""
    st.html(
        '<div class="metric-strip">'
        + ''.join(
            f'<div class="metric"><span>{h(label)}</span><strong>{h(value)}</strong>'
            f'<small>{h(note)}</small></div>'
            for label, value, note in items
        )
        + '</div>'
    )


def number(value):
    """将整数格式化为千分位字符串，空值显示破折号。"""
    return f'{int(value):,}' if value is not None else '—'


def ratio(value):
    """将浮点比例格式化为两位小数百分比，空值提示无可计算样本。"""
    return f'{float(value):.2%}' if value is not None else '无可计算样本'


def release_window(release):
    """解析版本观察期边界；窗口来自 API `/releases/current`，`source_end` 为右开边界。"""
    return date.fromisoformat(release['source_start']), date.fromisoformat(release['source_end'])


def filters(page, release):
    """渲染页面日期范围筛选表单并持久化到会话状态，返回 `{'start', 'end'}`。"""
    start_bound, end_bound = release_window(release)
    with st.form(page + '_dates', border=False):
        a, b, c = st.columns([2, 2, 1], vertical_alignment='bottom')
        with a:
            start = st.date_input(
                '开始日期',
                start_bound,
                min_value=start_bound,
                max_value=end_bound - timedelta(days=1),
                key=page + '_start',
            )
        with b:
            end = st.date_input(
                '结束日期（不含）',
                end_bound,
                min_value=start_bound + timedelta(days=1),
                max_value=end_bound,
                key=page + '_end',
            )
        with c:
            submitted = st.form_submit_button('应用范围', use_container_width=True, type='primary')
    if submitted:
        if start >= end:
            st.error('开始日期必须早于结束日期。')
        else:
            st.session_state[page + '_window'] = (start.isoformat(), end.isoformat())
    start, end = st.session_state.get(
        page + '_window',
        (start_bound.isoformat(), end_bound.isoformat()),
    )
    return dict(start=start, end=end)


def table(rows, labels=None):
    """渲染自适应宽度表格，无数据时展示空状态提示。"""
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
    """基于后端签名游标渲染分页表格与翻页按钮，并返回当前页数据列表。"""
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
