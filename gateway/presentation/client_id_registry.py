import uuid
from typing import Set


class ClientIdRegistry:
    """跟踪当前活跃的有效 clientId，保证同一时刻一个 id 只登记一条 ws 连接。

    下游连接表以 clientId 为键，且旧连接结束时无条件删除自己的登记；同一 id 上
    重叠的两条连接会让旧连接的收尾删掉新连接的登记。撞 id 的新连接因此必须改用
    唯一 id。本组件只做占用登记，不关闭任何连接。
    """

    def __init__(self) -> None:
        self._active_ids: Set[str] = set()

    def acquire(self, client_id: str) -> str:
        """登记一条连接并返回其有效 id；id 已被占用时返回新的唯一 id。"""
        if client_id not in self._active_ids:
            self._active_ids.add(client_id)
            return client_id
        effective_id = uuid.uuid4().hex
        self._active_ids.add(effective_id)
        return effective_id

    def release(self, effective_id: str) -> None:
        """幂等释放有效 id，允许其被后续连接再次使用。"""
        self._active_ids.discard(effective_id)
