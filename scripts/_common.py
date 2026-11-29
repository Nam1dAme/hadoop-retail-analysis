#!/usr/bin/env python3
"""脚本公共工具模块：提供开发环境配置加载与数据库凭据文件管理。"""
import configparser
import os
from pathlib import Path
import secrets
import tomllib

ROOT = Path(__file__).resolve().parents[1]
DEFAULTS = {
    'database': {'host': '127.0.0.1', 'port': 3307, 'name': 'behavior_analytics'},
    'hdfs': {'uri': 'hdfs://127.0.0.1:19000', 'root': '/behavior/v1'},
    'api': {'host': '127.0.0.1', 'port': 8010},
    'ui': {'host': '127.0.0.1', 'port': 8510},
    'yarn': {'host': '127.0.0.1', 'port': 18088},
    'history': {'host': '127.0.0.1', 'port': 19888},
}


def load_dev_config(root: Path = ROOT) -> dict:
    """加载 config/development.toml 并为各配置节合并默认值。

    Args:
        root: 项目根目录路径，默认为 ROOT。

    Returns:
        合并默认配置后的完整配置字典。
    """
    path = root / 'config/development.toml'
    raw = tomllib.loads(path.read_text()) if path.is_file() else {}
    merged = {}
    for section, defaults in DEFAULTS.items():
        section_data = dict(defaults)
        if isinstance(raw.get(section), dict):
            section_data.update(raw[section])
        merged[section] = section_data
    for key, value in raw.items():
        if key not in merged:
            merged[key] = value
    return merged


def api_base_url(cfg: dict | None = None) -> str:
    """返回后端 API 的基础 URL（含 /api/v1 前缀）。"""
    cfg = cfg or load_dev_config()
    api = cfg['api']
    return f"http://{api['host']}:{api['port']}/api/v1"


def ui_base_url(cfg: dict | None = None) -> str:
    """返回前端 UI 服务的基础 URL。"""
    cfg = cfg or load_dev_config()
    ui = cfg['ui']
    return f"http://{ui['host']}:{ui['port']}"


def db_endpoint(cfg: dict | None = None) -> tuple[str, int, str]:
    """返回数据库连接三元组 (host, port, database_name)。"""
    cfg = cfg or load_dev_config()
    db = cfg['database']
    return str(db['host']), int(db['port']), str(db['name'])


def yarn_base_url(cfg: dict | None = None) -> str:
    """返回 YARN ResourceManager Web UI 的基础 URL。"""
    cfg = cfg or load_dev_config()
    yarn = cfg['yarn']
    return f"http://{yarn['host']}:{yarn['port']}"


def history_base_url(cfg: dict | None = None) -> str:
    """返回 MapReduce JobHistory Server Web UI 的基础 URL。"""
    cfg = cfg or load_dev_config()
    history = cfg['history']
    return f"http://{history['host']}:{history['port']}"


def ensure_db_secret(
    path: Path,
    user: str,
    database: str,
    host: str = '127.0.0.1',
    port: int = 3307,
) -> str:
    """在 0700 权限目录中创建或规范化 0600 权限的 MariaDB 客户端 .cnf 凭据文件。

    Args:
        path: 目标凭据文件路径。
        user: 数据库用户名。
        database: 默认数据库名。
        host: 数据库主机地址。
        port: 数据库端口。

    Returns:
        该凭据文件对应的数据库密码字符串。
    """
    secret_dir = path.parent
    secret_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(secret_dir, 0o700)

    password = None
    needs_write = not path.exists()
    if path.exists():
        os.chmod(path, 0o600)
        cfg = configparser.ConfigParser()
        cfg.read(path)
        client = cfg['client'] if cfg.has_section('client') else {}
        password = client.get('password')
        if not password:
            password = secrets.token_hex(24)
            needs_write = True
        expected_fields = (
            ('user', user),
            ('host', host),
            ('port', port),
            ('database', database),
        )
        if any(client.get(k) != str(v) for k, v in expected_fields):
            needs_write = True
    else:
        password = secrets.token_hex(24)

    if needs_write:
        text = (
            f"[client]\n"
            f"user={user}\n"
            f"password={password}\n"
            f"host={host}\n"
            f"port={port}\n"
            f"database={database}\n"
        )
        # 通过临时文件原子替换并强制 0600 权限，避免凭据泄露或半写入状态
        tmp = path.with_suffix(path.suffix + '.tmp')
        if tmp.exists():
            tmp.unlink()
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        with os.fdopen(os.open(tmp, flags, 0o600), 'w') as f:
            f.write(text)
        os.replace(tmp, path)
        os.chmod(path, 0o600)

    return password
