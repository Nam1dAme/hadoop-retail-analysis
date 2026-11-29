"""本地流式 WebHDFS 客户端，用于元数据查询与备份/恢复，避免为每个文件启动独立 JVM。"""

import hashlib
import http.client
import json
import urllib.error
import urllib.parse
import urllib.request

from .common import ManifestError


class LocalDataNodeRedirect(urllib.request.HTTPRedirectHandler):
    """将 DataNode 重定向主机名改写为本地回环地址的 HTTP 重定向处理器。"""

    def __init__(self, host='127.0.0.1', port=19864):
        self.host = host
        self.port = int(port)

    def redirect_request(self, request, fp, code, message, headers, newurl):
        location = urllib.parse.urlsplit(newurl)
        # 当前单节点部署将 DataNode 绑定在回环地址，但对外通告的是宿主机名
        if location.scheme == 'http' and location.port == self.port:
            newurl = urllib.parse.urlunsplit(
                ('http', f'{self.host}:{self.port}', location.path, location.query, location.fragment)
            )
        return super().redirect_request(request, fp, code, message, headers, newurl)


class WebHdfs:
    """轻量 WebHDFS HTTP 客户端，支持文件状态查询、流式读取与不可变上传。"""

    def __init__(
        self,
        base='http://127.0.0.1:19870',
        user='hadoop',
        datanode_host='127.0.0.1',
        datanode_port=19864,
    ):
        self.base = base.rstrip('/')
        self.user = user
        self.datanode_host = datanode_host
        self.datanode_port = int(datanode_port)

    @classmethod
    def from_config(cls, config):
        """从运行时配置字典的 `hdfs` 节构造 WebHdfs 实例。"""
        hdfs = config.get('hdfs', {})
        return cls(
            base=hdfs.get('webhdfs_base', 'http://127.0.0.1:19870'),
            user=hdfs.get('webhdfs_user', 'hadoop'),
            datanode_host=hdfs.get('webhdfs_host', '127.0.0.1'),
            datanode_port=hdfs.get('webhdfs_port', 19864),
        )

    def url(self, path, operation, **params):
        """构造指定 HDFS 路径与操作的 WebHDFS REST 请求 URL。"""
        return (
            self.base
            + '/webhdfs/v1'
            + urllib.parse.quote(path, safe='/')
            + '?'
            + urllib.parse.urlencode(dict(op=operation, **{'user.name': self.user}, **params))
        )

    def status(self, path):
        """查询目标路径的 `FileStatus` 字典；路径不存在（404）时返回 None。"""
        try:
            with urllib.request.urlopen(self.url(path, 'GETFILESTATUS'), timeout=10) as r:
                return json.load(r).get('FileStatus')
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            raise

    def exists(self, path):
        """判断目标 HDFS 路径是否存在。"""
        return self.status(path) is not None

    def open(self, path):
        """以流式 HTTP 响应对象打开目标 HDFS 文件。"""
        return urllib.request.build_opener(
            LocalDataNodeRedirect(self.datanode_host, self.datanode_port)
        ).open(self.url(path, 'OPEN'), timeout=30)

    def read_bytes(self, path):
        """完整读取目标 HDFS 文件的原始字节内容。"""
        with self.open(path) as r:
            return r.read()

    def put(self, path, source, size, guard=None):
        """按 WebHDFS 两阶段重定向协议流式上传文件并返回 SHA-256 摘要。

        Args:
            path: 目标 HDFS 文件路径（禁止覆盖已有文件）。
            source: 可读取字节流的本地文件类对象。
            size: 期望上传的精确字节长度。
            guard: 可选的周期性租约守卫回调。

        Returns:
            已上传内容的 SHA-256 十六进制摘要。
        """
        request = urllib.request.Request(
            self.url(path, 'CREATE', overwrite='false', createparent='true'),
            data=b'',
            method='PUT',
        )
        try:
            with urllib.request.urlopen(request, timeout=30):
                raise ManifestError('Expected WebHDFS create redirect')
        except urllib.error.HTTPError as error:
            if error.code != 307:
                raise
            location = urllib.parse.urlsplit(error.headers['Location'])
        if location.scheme != 'http' or location.port != self.datanode_port:
            raise ManifestError('Unexpected DataNode upload target')
        connection = http.client.HTTPConnection(self.datanode_host, location.port, timeout=30)
        digest = hashlib.sha256()
        count = 0
        try:
            connection.putrequest('PUT', location.path + '?' + location.query)
            connection.putheader('Content-Length', str(size))
            connection.putheader('Content-Type', 'application/octet-stream')
            connection.endheaders()
            while block := source.read(1024**2):
                if guard:
                    guard()
                connection.send(block)
                digest.update(block)
                count += len(block)
            result = connection.getresponse()
            result.read()
            if result.status != 201 or count != size:
                raise ManifestError('Incomplete WebHDFS restoration')
        finally:
            connection.close()
        return digest.hexdigest()
