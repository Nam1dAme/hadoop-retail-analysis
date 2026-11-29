#!/usr/bin/env python3
"""使用 Playwright 对七个前端页面执行真实浏览器截图与响应式布局检查。"""
from pathlib import Path
import sys
import json
import time
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
# 确保从项目根目录导入本地脚本公共模块
sys.path.insert(0, str(ROOT))

from scripts._common import load_dev_config, ui_base_url

UI_BASE = ui_base_url(load_dev_config())
output = ROOT / 'var/production/browser'
output.mkdir(parents=True, exist_ok=True)
pages = {
    'overview': '行为总览',
    'entities': '商品与类目',
    'activity': '用户活跃',
    'predictions': '行为预测',
    'experiments': '模型实验',
    'quality': '数据质量与任务',
    'versions': '版本与方法',
}
results = []

with sync_playwright() as p:
    browser = p.chromium.launch(headless=True, args=['--disable-gpu'])
    # 分别在桌面端 (1600x1100) 与移动端 (390x844) 视口下校验全部页面
    for width, height in ((1600, 1100), (390, 844)):
        context = browser.new_context(
            viewport={'width': width, 'height': height},
            device_scale_factor=1,
        )
        page = context.new_page()
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        for name, label in pages.items():
            page.goto(f'{UI_BASE}/?page=' + name, wait_until='domcontentloaded')
            page.get_by_role('heading', name=label, exact=True).wait_for(timeout=30000)
            page.get_by_text('数据版本已固定', exact=False).wait_for(timeout=30000)
            # 该标记仅在完整视图渲染成功后才会输出
            page.locator(
                f'[data-behavior-page-ready="{name}"],'
                '[data-testid="stAlertContentError"],'
                '[data-testid="stException"]'
            ).first.wait_for(state='attached', timeout=30000)
            page.evaluate('document.fonts.ready')
            page.wait_for_timeout(1000)
            if page.locator('[data-testid="stException"]').count():
                raise AssertionError('Streamlit exception: ' + name)
            faults = page.locator('[data-testid="stAlertContentError"]')
            if faults.count():
                raise AssertionError('Page error: ' + name + ' ' + faults.all_text_contents()[0])
            if name != 'overview' and not page.locator('[data-testid="stDataFrame"]').count():
                raise AssertionError('Missing real result table: ' + name)
            geometry = page.evaluate(
                '({width:innerWidth,scrollWidth:document.documentElement.scrollWidth})'
            )
            if geometry['scrollWidth'] > width + 2:
                raise AssertionError('Horizontal page overflow: ' + name + ' ' + str(geometry))
            path = output / f'{name}-{width}.png'
            page.screenshot(path=str(path), full_page=True)
            results.append(dict(page=name, width=width, path=str(path), geometry=geometry))
        if errors:
            raise AssertionError(errors)
        context.close()
    browser.close()

(output / 'verification.json').write_text(
    json.dumps(dict(status='PASS', screenshots=results), ensure_ascii=False, indent=2) + '\n'
)
print(json.dumps(dict(status='PASS', screenshots=len(results), output=str(output))))
