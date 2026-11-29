"""基于 HMAC-SHA256 签名的防篡改分页游标编解码模块。"""

import base64
import hashlib
import hmac
import json


class CursorError(ValueError):
    """分页游标格式非法、签名校验失败或与当前查询上下文不匹配时抛出。"""

    pass


class Cursors:
    """带上下文绑定的分页游标签名器。"""

    def __init__(self, key):
        """初始化游标签名器。

        Args:
            key: 至少 32 字节的 HMAC 签名密钥。
        """
        if len(key) < 32:
            raise ValueError('Cursor signing key must contain at least 32 bytes')
        self.key = key

    def encode(self, context, position):
        """将查询上下文与分页位置编码为 URL 安全的签名游标。

        Args:
            context: 路由与查询条件的指纹，防止跨条件复用游标。
            position: 当前页末条记录的排序键位置。

        Returns:
            去除尾部填充符的 URL-safe Base64 游标字符串。
        """
        body = json.dumps(
            dict(schema=1, context=context, position=position),
            sort_keys=True,
            separators=(',', ':'),
        ).encode()
        signature = hmac.new(self.key, body, hashlib.sha256).digest()
        return base64.urlsafe_b64encode(signature + body).decode().rstrip('=')

    def decode(self, token, context):
        """校验并解码分页游标，返回原始排序位置。

        Args:
            token: 客户端传入的游标字符串。
            context: 期望匹配的查询上下文指纹。

        Returns:
            解码后的分页位置数据。

        Raises:
            CursorError: 游标超长、编码非法、签名不匹配或上下文不一致时抛出。
        """
        try:
            if len(token) > 4096:
                raise ValueError()
            raw = base64.b64decode(
                token + '=' * (-len(token) % 4),
                altchars=b'-_',
                validate=True,
            )
            signature, body = raw[:32], raw[32:]
            if not hmac.compare_digest(
                signature,
                hmac.new(self.key, body, hashlib.sha256).digest(),
            ):
                raise ValueError()
            result = json.loads(body)
            if result['schema'] != 1 or result['context'] != context:
                raise ValueError()
            return result['position']
        except (ValueError, KeyError, TypeError, UnicodeError) as error:
            raise CursorError('Invalid cursor for this release and filter') from error
