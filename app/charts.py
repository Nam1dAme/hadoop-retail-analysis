"""基于 Plotly 的行为分析与模型实验可视化图表构造器。"""

import plotly.graph_objects as go

COLORS = {'pv': '#3159D6', 'buy': '#B66A16', 'cart': '#16838B', 'fav': '#7765AE'}
LABELS = {'pv': '浏览', 'buy': '购买', 'cart': '加购', 'fav': '收藏'}


def finish(fig, height=320):
    """统一应用工作台视觉主题、字体、网格线与交互布局配置。

    Args:
        fig: 待收尾配置的 Plotly Figure 对象。
        height: 图表画布高度（像素）。

    Returns:
        应用统一样式后的 Plotly Figure 对象。
    """
    fig.update_layout(
        height=height,
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        font=dict(family='Retail Numerals, Retail Chinese, sans-serif', size=12, color='#1D2B45'),
        margin=dict(l=8, r=16, t=30, b=12),
        legend=dict(orientation='h', y=1.13, x=0),
        hovermode='x unified',
        dragmode=False,
    )
    fig.update_xaxes(showgrid=False, zeroline=False, automargin=True)
    fig.update_yaxes(gridcolor='#EAF0F6', zeroline=False, automargin=True)
    return fig


def trends(rows):
    """绘制四类用户行为随时间变化的折线图。"""
    fig = go.Figure()
    for kind in COLORS:
        data = [r for r in rows if r['behavior_type'] == kind]
        fig.add_trace(
            go.Scatter(
                x=[r['bucket_start'] for r in data],
                y=[int(r['event_count']) for r in data],
                name=LABELS[kind],
                mode='lines',
                line=dict(color=COLORS[kind], width=2),
                hovertemplate='%{y:,} 次<extra>' + LABELS[kind] + '</extra>',
            )
        )
    return finish(fig)


def heatmap(rows):
    """按日期 × 小时（0–23）汇总全部行为记录并绘制活跃热力图。"""
    dates = sorted({r['bucket_start'][:10] for r in rows})
    values = {}
    for row in rows:
        key = (row['bucket_start'][:10], int(row['bucket_start'][11:13]))
        values[key] = values.get(key, 0) + int(row['event_count'])
    fig = go.Figure(
        go.Heatmap(
            x=list(range(24)),
            y=dates,
            z=[[values.get((d, h), 0) for h in range(24)] for d in dates],
            colorscale=[[0, '#F0F4FB'], [0.45, '#A5B9EE'], [1, '#3159D6']],
            hovertemplate='%{y} %{x}:00<br>%{z:,} 次<extra></extra>',
            colorbar=dict(title='次数', thickness=10),
        )
    )
    finish(fig, 310)
    fig.update_layout(hovermode='closest')
    fig.update_yaxes(autorange='reversed')
    return fig


def ranking(rows):
    """绘制前 15 名商品或类目的水平排行条形图。"""
    data = rows[:15][::-1]
    fig = go.Figure(
        go.Bar(
            x=[int(r['event_count']) for r in data],
            y=[r['entity_id'] for r in data],
            orientation='h',
            marker_color='#3159D6',
            hovertemplate='ID %{y}<br>%{x:,} 次<extra></extra>',
        )
    )
    finish(fig, max(240, len(data) * 24 + 50))
    fig.update_yaxes(type='category')
    fig.update_layout(hovermode='closest')
    return fig


def lines(rows, x, series, height=310):
    """绘制多序列折线图，空值点保持断开而不插值连接。

    Args:
        rows: 行字典列表。
        x: 横轴字段名。
        series: ``(字段名, 图例标签, 颜色)`` 三元组序列。
        height: 图表画布高度（像素）。
    """
    fig = go.Figure()
    for key, label, color in series:
        fig.add_trace(
            go.Scatter(
                x=[r[x] for r in rows],
                y=[float(r[key]) if r.get(key) is not None else None for r in rows],
                name=label,
                mode='lines+markers',
                line=dict(color=color, width=2),
                connectgaps=False,
            )
        )
    fig.update_layout(showlegend=True)
    return finish(fig, height)


def calibration(bins, height=310):
    """绘制模型预测概率分桶的校准曲线及理想对角参考线（y = x）。"""
    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=[0, 1],
            y=[0, 1],
            name='理想校准 (y = x)',
            mode='lines',
            line=dict(color='#9AA8BE', width=1.5, dash='dash'),
            hoverinfo='skip',
        )
    )
    fig.add_trace(
        go.Scatter(
            x=[float(r['mean_score']) if r.get('mean_score') is not None else None for r in bins],
            y=[
                float(r['observed_rate']) if r.get('observed_rate') is not None else None
                for r in bins
            ],
            name='实际购买比例',
            mode='lines+markers',
            line=dict(color='#16838B', width=2),
            connectgaps=False,
        )
    )
    fig.update_layout(showlegend=True)
    return finish(fig, height)
