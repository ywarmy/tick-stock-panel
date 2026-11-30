"""mytdx 异常层级。

设计原则：调用方能按**可恢复性**分派，而不是 ``except Exception``。

::

    MytdxError
    ├── ProtocolError              协议编解码错误（对端数据/本端编码不符规范）
    │   └── FrameError             帧层：魔数/长度/zlib/回程 msg_id 不符
    ├── TransportError             传输层错误（连接、超时、池准入）
    │   ├── ConnectionClosedError  对端主动关闭连接
    │   ├── ConnectTimeoutError    建连超时
    │   ├── ResponseTimeoutError   建连成功但未在期限内收到完整响应
    │   ├── PoolBusyError          连接池待处理请求数达到上限
    │   └── TransportCloseTimeoutError  关闭时未能在期限内证明资源已释放
    ├── ResourceFormatError        服务器资源（zhb.zip 等）格式不符
    │   └── TdxStatsDateError      统计资源无法与目标交易日对齐
    ├── UnsupportedCommandError    请求的命令在本实现中尚未迁移
    └── F10Error                   7615/TQLEX F10 HTTP 网关错误

向后兼容：``FrameError`` 同时继承 ``ValueError``、``TransportError`` 同时继承
``RuntimeError``、``F10Error`` 同时继承 ``RuntimeError``，历史代码里
``except ValueError`` / ``except RuntimeError`` 仍然生效。
"""

from __future__ import annotations


class MytdxError(Exception):
    """mytdx 全部异常的基类。"""


# ---------------------------------------------------------------- 协议层


class ProtocolError(MytdxError):
    """协议编解码失败：字节流不符合 7709 规范。"""


class FrameError(ProtocolError, ValueError):
    """帧层错误：魔数错误、长度不符、zlib 解压失败、回程 msg_id 不一致。

    同时继承 ``ValueError`` 以兼容历史调用方的 ``except ValueError``。
    """


# ---------------------------------------------------------------- 传输层


class TransportError(MytdxError, RuntimeError):
    """传输层错误基类。同时继承 ``RuntimeError`` 以保持向后兼容。"""


class ConnectionClosedError(TransportError):
    """对端在响应完成前关闭了连接。

    通常意味着主站限流或节点下线，**可安全重试其它主站**。
    """


class ConnectTimeoutError(TransportError):
    """TCP 建连超时（网络不可达或端口被过滤）。"""


class ResponseTimeoutError(TransportError):
    """连接已建立，但未在 ``timeout`` 内收到完整响应帧。

    重试前建议重建连接——超时后旧连接的迟到帧可能污染下一次请求。
    """


class MissingCodesError(ProtocolError):
    """请求的代码里有「服务端未返回数据」的（ELTDX 3.3.2 同款语义）。

    典型成因：代码不存在/已退市/当日停牌无报价，或主站对批量请求**静默丢弃尾码**
    （``0x054C`` 响应计数小于请求数时不报错）。与传输故障区分开，便于调用方只对
    ``missing_codes`` 做隔离/降级，而不是把整批当网络故障重试。

    :ivar missing_codes: 缺失的**带市场前缀全码**（如 ``["sz199998"]``），保持请求顺序。
    """

    def __init__(self, missing_codes: list[str], what: str = "snapshot") -> None:
        self.missing_codes = list(missing_codes)
        preview = ",".join(self.missing_codes[:8])
        more = f" …共 {len(self.missing_codes)} 只" if len(self.missing_codes) > 8 else ""
        super().__init__(f"{what} 响应缺少 {len(self.missing_codes)} 只代码: {preview}{more}")


class PoolBusyError(TransportError):
    """连接池待处理请求数达到 ``max_pending_requests``。

    属于**背压信号**而非故障：调用方应降速或扩容 ``pool_size``，
    而不是立刻重试（立刻重试会加剧拥塞）。
    """


class TransportCloseTimeoutError(TransportError):
    """关闭连接时未能在期限内证明资源已释放。"""


# ---------------------------------------------------------------- 资源层


class ResourceFormatError(MytdxError):
    """从主站下载的资源文件（板块、统计等）格式不符合预期。"""


class TdxStatsDateError(ResourceFormatError):
    """TDX 统计资源无法与目标交易日对齐（资源未更新或日期超出范围）。"""


# ---------------------------------------------------------------- 能力层


class UnsupportedCommandError(MytdxError):
    """请求的 7709 命令在本实现中尚未迁移。"""


# ---------------------------------------------------------------- F10


class F10Error(MytdxError, RuntimeError):
    """7615/TQLEX F10 网关错误。

    三种来源：

    * HTTP 层失败（超时、5xx）
    * 响应非 JSON（Entry 未注册，服务端返回 ``E|-7202|功能未注册!``）
    * 响应是 JSON 但 ``ErrorCode != 0``（参数顺序/数量错，如 ``-1005``）
    """

    def __init__(self, message: str, *, entry: str | None = None,
                 error_code: int | None = None) -> None:
        super().__init__(message)
        self.entry = entry
        self.error_code = error_code


__all__ = [
    "MytdxError",
    "ProtocolError",
    "FrameError",
    "TransportError",
    "ConnectionClosedError",
    "ConnectTimeoutError",
    "ResponseTimeoutError",
    "PoolBusyError",
    "TransportCloseTimeoutError",
    "ResourceFormatError",
    "TdxStatsDateError",
    "UnsupportedCommandError",
    "F10Error",
]
