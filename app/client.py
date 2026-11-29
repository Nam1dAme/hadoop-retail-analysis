"""只读行为分析 API 的轻量级 HTTP 客户端封装。"""

import http.client
import json
import urllib.error
import urllib.parse
import urllib.request


class ApiFault(Exception):
    """后端 API 返回错误信封或网络通信失败时抛出的客户端异常。"""

    def __init__(self, code, message, request_id=None):
        self.code, self.message, self.request_id = code, message, request_id


class BehaviorAPI:
    """面向固定发布版本的只读 API GET 客户端。"""

    def __init__(self, base, release=None):
        """初始化 API 客户端。

        Args:
            base: API 根路径（例如 ``http://127.0.0.1:8010/api/v1``）。
            release: 可选当前固定的发布版本字典；设置后将自动附加 ``release_id``。
        """
        self.base = base.rstrip('/')
        self.release = release

    def get(self, path, **params):
        """发起只读 GET 请求并解析 JSON 响应。

        Args:
            path: 相对接口路径（以 ``/`` 开头）。
            **params: 查询参数键值对；空字符串与 None 会被自动忽略。

        Returns:
            解析后的响应 JSON 字典（包含 ``data`` 与 ``meta``）。

        Raises:
            ApiFault: 当服务端返回业务/HTTP 错误或网络/解析异常时抛出。
        """
        if self.release and path not in ('/health', '/releases', '/releases/current'):
            params['release_id'] = self.release['release_id']
        params = {k: v for k, v in params.items() if v is not None and v != ''}
        url = self.base + path + ('?' + urllib.parse.urlencode(params) if params else '')
        try:
            with urllib.request.urlopen(url, timeout=7) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            try:
                detail = json.load(error)['error']
                raise ApiFault(
                    detail['code'],
                    detail['message'],
                    detail.get('request_id'),
                ) from None
            except (ValueError, KeyError, json.JSONDecodeError, http.client.HTTPException):
                raise ApiFault('HTTP_ERROR', '查询服务返回了无法读取的响应。') from None
        except (
            urllib.error.URLError,
            TimeoutError,
            http.client.HTTPException,
            json.JSONDecodeError,
        ):
            raise ApiFault(
                'DEPENDENCY_UNAVAILABLE',
                '无法连接查询服务或响应异常，请确认服务已启动。',
            ) from None
