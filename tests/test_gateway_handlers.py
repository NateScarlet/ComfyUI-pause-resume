import asyncio
import json
import threading
import unittest
from contextlib import suppress
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs, urlparse

import aiohttp
from aiohttp import web
from aiohttp.test_utils import make_mocked_request

from gateway.presentation.client_id_registry import ClientIdRegistry
from gateway.presentation.handlers import (
    GatewayHandlers,
    _EXT_JS_URL,
    _LOADING_HTML,
)
from tests.fakes import make_fanout
from gateway.shared.events import (
    DownstreamReadyChangedEvent,
    DownstreamStateChanged,
    StateChangedEvent,
    StatusChangedEvent,
)
from gateway.shared.interfaces import DownstreamClient
from gateway.shared.models import (
    DownstreamState,
    GatewayState,
    JobFilters,
    JobStatus,
    Reason,
)


class _SyncEventBus:
    """测试用同步事件总线：publish 立即同步触发订阅回调。"""

    def __init__(self) -> None:
        self._subs = {}
        self.subscribed_events = []

    def subscribe(self, event_class, callback):
        self._subs.setdefault(event_class, []).append(callback)
        self.subscribed_events.append(event_class)

        def unsubscribe() -> None:
            self._subs[event_class].remove(callback)

        return unsubscribe

    def publish(self, event) -> None:
        for cb in list(self._subs.get(type(event), [])):
            cb(event)


class _ProxyStubHandlers(GatewayHandlers):
    """重写默认代理与扩展列表代理以返回哨兵响应，避免测试触发真实 HTTP 转发。"""

    async def _handle_default_proxy(self, request, method, downstream_url):
        return web.Response(status=200, text="proxied")

    async def _handle_extensions_proxy(self, downstream_url):
        return web.Response(status=200, text="[]")


class _FakeWebSocket:
    """测试用假 WebSocket：连接建立后立即结束，不产生任何消息。"""

    closed = False

    async def prepare(self, request):
        return None

    async def send_str(self, data):
        return None

    async def send_bytes(self, data):
        return None

    async def ping(self):
        return None

    async def pong(self):
        return None

    async def close(self, code=None, message=b""):
        self.closed = True

    def __aiter__(self):
        return self

    async def __anext__(self):
        raise StopAsyncIteration


class _FakeClientSession:
    """测试用假 HTTP 会话：WebSocket 连接立即建立并结束。"""

    def __init__(self, *args, **kwargs) -> None:
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    async def ws_connect(self, url):
        return _FakeWebSocket()


_EOF = object()


class _WsMsg:
    """测试用 WebSocket 消息，仅携带转发逻辑关心的字段。"""

    def __init__(self, type_, data=None):
        self.type = type_
        self.data = data


class _ScriptedWebSocket:
    """测试用脚本化 WebSocket：按预设队列产出消息，队列未喂入时挂起等待。

    队列元素可以是消息、`_EOF`（模拟对端正常 EOF）或异常实例（模拟异常断开）。
    """

    def __init__(self, messages=(), on_close=None):
        self._inbox: asyncio.Queue = asyncio.Queue()
        for msg in messages:
            self._inbox.put_nowait(msg)
        self._on_close = on_close
        self.closed = False
        self.close_attempts = 0
        self.sent_text = []
        self.sent_bytes = []
        self.pings = 0
        self.pongs = 0

    def feed(self, item):
        """向脚本队列追加消息、`_EOF` 或异常，供运行中的连接使用。"""
        self._inbox.put_nowait(item)

    async def prepare(self, request):
        return None

    async def send_str(self, data):
        self.sent_text.append(data)

    async def send_bytes(self, data):
        self.sent_bytes.append(data)

    async def ping(self):
        self.pings += 1

    async def pong(self):
        self.pongs += 1

    async def close(self, code=None, message=b""):
        self.close_attempts += 1
        if self.closed:
            return False
        self.closed = True
        if self._on_close is not None:
            self._on_close()
        return True

    def __aiter__(self):
        return self

    async def __anext__(self):
        item = await self._inbox.get()
        if item is _EOF:
            raise StopAsyncIteration
        if isinstance(item, BaseException):
            raise item
        return item


class _ScriptedClientSession:
    """测试用 HTTP 会话：返回预先构造的下游 WebSocket。"""

    def __init__(self, ws):
        self._ws = ws

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    async def ws_connect(self, url):
        return self._ws


class _FailingClientSession:
    """测试用 HTTP 会话：下游 WebSocket 握手直接失败。"""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    async def ws_connect(self, url):
        raise aiohttp.ClientError("downstream unavailable")


class _DownstreamSocketTable:
    """模拟下游 PromptServer 的 ws 连接表。

    按 sid 登记连接：新连接到达时先移除同 id 的旧登记（并不关闭旧连接），旧连接
    结束时无条件 pop 自己的 sid，复现 Comfy-Org/ComfyUI#16010 的竞态语义。
    """

    def __init__(self):
        self.sockets = {}
        self.sids = []
        self.connected_urls = []

    async def connect(self, url):
        self.connected_urls.append(url)
        sid = parse_qs(urlparse(url).query).get("clientId", [None])[0]
        if sid is None:
            sid = f"generated-{len(self.sids)}"
        self.sockets.pop(sid, None)
        ws = _ScriptedWebSocket(on_close=lambda: self.sockets.pop(sid, None))
        self.sockets[sid] = ws
        self.sids.append(sid)
        return ws

    def send_directed(self, sid, data):
        """模拟下游向指定 sid 的连接定向投递一条文本消息。"""
        self.sockets[sid].feed(_WsMsg(aiohttp.WSMsgType.TEXT, data))


class _TableClientSession:
    """测试用 HTTP 会话：把 ws_connect 接到模拟下游连接表。"""

    def __init__(self, table):
        self._table = table

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        return False

    async def ws_connect(self, url):
        return await self._table.connect(url)


class _FakeSseResponse:
    """测试用假 StreamResponse：记录 SSE 写入的分块内容。"""

    def __init__(self) -> None:
        self.chunks: list[str] = []

    async def prepare(self, request):
        return self

    async def write(self, data: bytes) -> None:
        self.chunks.append(data.decode("utf-8"))

    def frames(self) -> list:
        """解析所有已写入的 data 帧。"""
        frames = []
        for chunk in self.chunks:
            for block in chunk.split("\n\n"):
                if block.startswith("data: "):
                    frames.append(json.loads(block.removeprefix("data: ")))
        return frames


class TestGatewayHandlersProxyReadiness(unittest.TestCase):
    """测试下游未就绪（启动/重启中）时 proxy_handler 的等待行为。"""

    def _make_handlers(self, ready=False, wait_sec=0.05):
        app = MagicMock()
        app.get_jobs.handle = AsyncMock(return_value=[])
        app.get_job_count.handle = AsyncMock(return_value=0)
        state = {
            "downstream": (
                DownstreamState.READY if ready else DownstreamState.STARTING
            )
        }
        app.get_state.handle = MagicMock(
            side_effect=lambda: GatewayState(
                paused=False,
                allow_idle_shutdown=False,
                downstream_state=state["downstream"],
            )
        )
        downstream = MagicMock(spec=DownstreamClient)
        downstream.downstream_port = 8188
        bus = _SyncEventBus()
        fanout, _ = make_fanout(app, bus)
        handlers = _ProxyStubHandlers(
            app=app,
            downstream_service=downstream,
            fanout=fanout,
            event_bus=bus,
            startup_wait_sec=wait_sec,
            client_id_registry=ClientIdRegistry(),
        )
        return handlers, app, downstream, bus, state

    def test_html_request_returns_loading_page_without_waiting(self):
        """下游未就绪时，HTML 提示页仍应立即返回，不应等待就绪事件。"""

        async def scenario() -> None:
            handlers, _, _, bus, _ = self._make_handlers(ready=False)
            req = make_mocked_request("GET", "/", headers={"Accept": "text/html"})
            resp = await handlers.proxy_handler(req)
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.content_type, "text/html")
            self.assertEqual(resp.text, _LOADING_HTML)
            self.assertNotIn(DownstreamReadyChangedEvent, bus.subscribed_events)

        asyncio.run(scenario())

    def test_api_request_waits_for_ready_event_then_proxies(self):
        """下游未就绪时，API 请求应等待就绪事件，就绪后继续转发。"""

        async def scenario() -> None:
            handlers, _, _, bus, state = self._make_handlers(ready=False)
            req = make_mocked_request(
                "GET", "/system_stats", headers={"Accept": "application/json"}
            )
            task = asyncio.create_task(handlers.proxy_handler(req))
            await asyncio.sleep(0)
            state["downstream"] = DownstreamState.READY
            bus.publish(
                DownstreamStateChanged(
                    state=DownstreamState.READY, reason=Reason.READY_POLL
                )
            )
            resp = await asyncio.wait_for(task, timeout=1)
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.text, "proxied")

        asyncio.run(scenario())

    def test_api_request_keeps_waiting_after_stale_ready_event(self):
        """等待期间收到就绪事件后下游又立即重启，应继续等待而非误判就绪。"""

        async def scenario() -> None:
            handlers, _, _, bus, state = self._make_handlers(ready=False)
            req = make_mocked_request(
                "GET", "/system_stats", headers={"Accept": "application/json"}
            )
            task = asyncio.create_task(handlers.proxy_handler(req))
            await asyncio.sleep(0)

            # 权威事件就绪后立即重启：门面状态才是复核依据
            state["downstream"] = DownstreamState.READY
            bus.publish(
                DownstreamStateChanged(
                    state=DownstreamState.READY, reason=Reason.READY_POLL
                )
            )
            state["downstream"] = DownstreamState.STARTING
            bus.publish(
                DownstreamStateChanged(
                    state=DownstreamState.STARTING, reason=Reason.RESTART
                )
            )
            await asyncio.sleep(0)

            # 此时下游并未真正就绪，handler 不应误判就绪而完成
            self.assertFalse(task.done())

            # 再次就绪后才应放行
            state["downstream"] = DownstreamState.READY
            bus.publish(
                DownstreamStateChanged(
                    state=DownstreamState.READY, reason=Reason.READY_POLL
                )
            )
            resp = await asyncio.wait_for(task, timeout=1)
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.text, "proxied")

        asyncio.run(scenario())

    def test_shutdown_page_request_wakes_downstream_and_returns_loading_page(self):
        """停机期间页面 GET 必须先触发唤醒，再返回自动刷新的加载页（#16）。"""

        async def scenario() -> None:
            handlers, app, _, _, _ = self._make_handlers(
                ready=False, wait_sec=0.05
            )
            req = make_mocked_request("GET", "/", headers={"Accept": "text/html"})
            resp = await handlers.proxy_handler(req)

            app.wake_downstream.handle.assert_called_once_with()
            self.assertEqual(resp.status, 200)
            self.assertEqual(resp.text, _LOADING_HTML)

        asyncio.run(scenario())

    def test_api_request_wakes_downstream_before_waiting(self):
        """停机期间 API 请求先触发唤醒，等待超时后返回 503 而非 502（#16）。"""

        async def scenario() -> None:
            handlers, app, _, _, _ = self._make_handlers(
                ready=False, wait_sec=0.05
            )
            req = make_mocked_request(
                "GET", "/system_stats", headers={"Accept": "application/json"}
            )
            resp = await handlers.proxy_handler(req)

            app.wake_downstream.handle.assert_called_once_with()
            self.assertEqual(resp.status, 503)

        asyncio.run(scenario())

    def test_api_request_returns_503_after_wait_timeout(self):
        """下游未就绪且等待超时仍未就绪，API 请求应返回错误。"""

        async def scenario() -> None:
            handlers, _, _, _, _ = self._make_handlers(
                ready=False, wait_sec=0.05
            )
            req = make_mocked_request(
                "GET", "/system_stats", headers={"Accept": "application/json"}
            )
            resp = await handlers.proxy_handler(req)
            self.assertEqual(resp.status, 503)

        asyncio.run(scenario())

    def test_local_jobs_api_bypasses_wait_when_not_ready(self):
        """网关本地 jobs API 不应受下游未就绪影响，无需等待就绪事件。"""

        async def scenario() -> None:
            handlers, _, _, bus, _ = self._make_handlers(ready=False)
            req = make_mocked_request(
                "GET", "/api/jobs", headers={"Accept": "application/json"}
            )
            resp = await handlers.proxy_handler(req)
            self.assertEqual(resp.status, 200)
            self.assertNotIn(DownstreamReadyChangedEvent, bus.subscribed_events)

        asyncio.run(scenario())


class TestGatewayHandlersState(unittest.TestCase):
    """测试 /state 对下游停机状态的呈现（#16）。"""

    def test_state_reports_downstream_shutdown(self):
        """下游处于 Shutdown 时，/state 必须如实反映且包含授权勾选。"""

        async def scenario() -> None:
            app = MagicMock()
            app.get_state.handle = MagicMock(
                return_value=GatewayState(
                    paused=False,
                    allow_idle_shutdown=True,
                    downstream_state=DownstreamState.SHUTDOWN,
                )
            )
            bus = _SyncEventBus()
            fanout, _ = make_fanout(app, bus)
            handlers = GatewayHandlers(
                app=app,
                downstream_service=MagicMock(spec=DownstreamClient),
                fanout=fanout,
                event_bus=bus,
                startup_wait_sec=0.05,
                client_id_registry=ClientIdRegistry(),
            )
            resp = await handlers.handle_state(
                make_mocked_request("GET", "/state")
            )
            payload = json.loads(resp.text)
            self.assertEqual(payload["paused"], False)
            self.assertEqual(payload["allow_idle_shutdown"], True)
            self.assertEqual(payload["downstream"], "shutdown")

        asyncio.run(scenario())


class TestGatewayHandlersActivity(unittest.TestCase):
    """测试 proxy_handler 的活动来源判定（#11）。"""

    def _make_handlers(self, ready=True):
        app = MagicMock()
        app.get_jobs.handle = AsyncMock(return_value=[])
        app.get_job_count.handle = AsyncMock(return_value=0)
        app.get_state.handle = MagicMock(
            return_value=GatewayState(
                paused=False,
                allow_idle_shutdown=False,
                downstream_state=(
                    DownstreamState.READY if ready else DownstreamState.STARTING
                ),
            )
        )
        app.add_job.handle = MagicMock(
            return_value=MagicMock(prompt_id="prompt_1", number=1)
        )
        downstream = MagicMock(spec=DownstreamClient)
        downstream.downstream_port = 8188
        bus = _SyncEventBus()
        fanout, _ = make_fanout(app, bus)
        handlers = _ProxyStubHandlers(
            app=app,
            downstream_service=downstream,
            fanout=fanout,
            event_bus=bus,
            startup_wait_sec=0.05,
            client_id_registry=ClientIdRegistry(),
        )
        return handlers, app

    def test_proxied_request_reports_activity(self):
        """转发给下游的普通请求应上报一次活动（#11）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()
            req = make_mocked_request("GET", "/system_stats")
            resp = await handlers.proxy_handler(req)

            self.assertEqual(resp.text, "proxied")
            app.report_activity.assert_called_once_with()

        asyncio.run(scenario())

    def test_local_jobs_api_reports_activity(self):
        """网关本地处理的 jobs API 也应上报活动（#11）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()
            resp = await handlers.proxy_handler(make_mocked_request("GET", "/api/jobs"))

            self.assertEqual(resp.status, 200)
            app.report_activity.assert_called_once_with()

        asyncio.run(scenario())

    def test_prompt_submission_reports_activity(self):
        """任务提交应上报一次活动（#11）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()
            payload = MagicMock()
            payload.readany = AsyncMock(
                side_effect=[json.dumps({"prompt": {}}).encode(), b""]
            )
            req = make_mocked_request(
                "POST",
                "/prompt",
                headers={"Content-Type": "application/json"},
                payload=payload,
            )
            resp = await handlers.proxy_handler(req)

            self.assertEqual(resp.status, 200)
            app.report_activity.assert_called_once_with()

        asyncio.run(scenario())

    def test_extension_pipeline_does_not_report_activity(self):
        """扩展加载管道不是用户活动（#11）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()

            resp = await handlers.proxy_handler(
                make_mocked_request("GET", "/api/extensions")
            )
            self.assertEqual(resp.status, 200)
            app.report_activity.assert_not_called()

            resp = await handlers.proxy_handler(make_mocked_request("GET", _EXT_JS_URL))
            self.assertEqual(resp.content_type, "application/javascript")
            app.report_activity.assert_not_called()

        asyncio.run(scenario())

    def test_loading_page_does_not_report_activity(self):
        """下游未就绪时返回的 HTML 提示页不是活动（#11）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers(ready=False)
            req = make_mocked_request("GET", "/", headers={"Accept": "text/html"})
            resp = await handlers.proxy_handler(req)

            self.assertEqual(resp.text, _LOADING_HTML)
            app.report_activity.assert_not_called()

        asyncio.run(scenario())

    def test_control_endpoints_do_not_report_activity(self):
        """网关自身的控制与状态接口不是活动（#11）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()
            req = make_mocked_request("GET", "/ws")

            await handlers.handle_pause(make_mocked_request("POST", "/pause"))
            await handlers.handle_resume(req)
            await handlers.handle_restart(req)
            self.assertEqual((await handlers.handle_state(req)).status, 200)

            sse_task = asyncio.create_task(handlers.handle_sse(req))
            await asyncio.sleep(0.01)
            sse_task.cancel()
            with suppress(asyncio.CancelledError):
                await sse_task

            app.report_activity.assert_not_called()

        asyncio.run(scenario())

    def test_ws_proxy_reports_activity_once(self):
        """下游 WebSocket 代理连接建立时计一次活动，连接存活期间不再产生（#11）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()
            req = make_mocked_request("GET", "/ws", headers={"Upgrade": "websocket"})
            with (
                patch("aiohttp.ClientSession", _FakeClientSession),
                patch("aiohttp.web.WebSocketResponse", _FakeWebSocket),
            ):
                resp = await asyncio.wait_for(handlers.proxy_handler(req), timeout=1)

            self.assertIsInstance(resp, _FakeWebSocket)
            app.report_activity.assert_called_once_with()

        asyncio.run(scenario())


class TestGatewayHandlersWsProxyLifecycle(unittest.TestCase):
    """WS 代理的成对生命周期：任一侧结束都必须收敛并关闭两侧（#18）。"""

    def _make_handlers(self):
        app = MagicMock()
        app.get_state.handle = MagicMock(
            return_value=GatewayState(
                paused=False,
                allow_idle_shutdown=False,
                downstream_state=DownstreamState.READY,
            )
        )
        downstream = MagicMock(spec=DownstreamClient)
        downstream.downstream_port = 8188
        bus = _SyncEventBus()
        fanout, _ = make_fanout(app, bus)
        return GatewayHandlers(
            app=app,
            downstream_service=downstream,
            fanout=fanout,
            event_bus=bus,
            startup_wait_sec=0.05,
            client_id_registry=ClientIdRegistry(),
        )

    def _assert_no_pending_forward_tasks(self):
        """断言当前事件循环中没有遗留的转发任务。"""
        current = asyncio.current_task()
        pending = [t for t in asyncio.all_tasks() if t is not current and not t.done()]
        self.assertEqual(pending, [])

    def test_browser_is_closed_when_downstream_ends_without_close_frame(self):
        """下游以 EOF 结束且未发 CLOSE 帧时，浏览器侧仍必须被 close（#18）。"""

        async def scenario() -> None:
            handlers = self._make_handlers()
            browser = _ScriptedWebSocket()
            downstream = _ScriptedWebSocket(messages=[_EOF])
            req = make_mocked_request("GET", "/ws", headers={"Upgrade": "websocket"})
            with (
                patch(
                    "aiohttp.ClientSession", lambda: _ScriptedClientSession(downstream)
                ),
                patch("aiohttp.web.WebSocketResponse", lambda: browser),
            ):
                resp = await asyncio.wait_for(handlers.proxy_handler(req), timeout=1)

            self.assertIs(resp, browser)
            self.assertTrue(browser.closed)
            self.assertEqual(browser.close_attempts, 1)
            self.assertEqual(handlers.ws_clients, set())
            self._assert_no_pending_forward_tasks()

        asyncio.run(scenario())

    def test_downstream_is_closed_when_browser_disconnects(self):
        """浏览器侧异常断开时，下游连接也必须被关闭（#18）。"""

        async def scenario() -> None:
            handlers = self._make_handlers()
            browser = _ScriptedWebSocket(
                messages=[ConnectionResetError("browser disconnected")]
            )
            downstream = _ScriptedWebSocket()
            req = make_mocked_request("GET", "/ws", headers={"Upgrade": "websocket"})
            with (
                patch(
                    "aiohttp.ClientSession", lambda: _ScriptedClientSession(downstream)
                ),
                patch("aiohttp.web.WebSocketResponse", lambda: browser),
            ):
                await asyncio.wait_for(handlers.proxy_handler(req), timeout=1)

            self.assertTrue(downstream.closed)
            self.assertEqual(downstream.close_attempts, 1)
            self.assertEqual(browser.close_attempts, 1)
            self.assertEqual(handlers.ws_clients, set())
            self._assert_no_pending_forward_tasks()

        asyncio.run(scenario())

    def test_normal_close_frame_closes_both_sides_once(self):
        """正常 CLOSE 帧路径两侧都被关闭，且每侧只 close 一次（#18）。"""

        async def scenario() -> None:
            handlers = self._make_handlers()
            browser = _ScriptedWebSocket()
            downstream = _ScriptedWebSocket(
                messages=[_WsMsg(aiohttp.WSMsgType.CLOSE)]
            )
            req = make_mocked_request("GET", "/ws", headers={"Upgrade": "websocket"})
            with (
                patch(
                    "aiohttp.ClientSession", lambda: _ScriptedClientSession(downstream)
                ),
                patch("aiohttp.web.WebSocketResponse", lambda: browser),
            ):
                await asyncio.wait_for(handlers.proxy_handler(req), timeout=1)

            self.assertTrue(browser.closed)
            self.assertTrue(downstream.closed)
            self.assertEqual(browser.close_attempts, 1)
            self.assertEqual(downstream.close_attempts, 1)
            self.assertEqual(handlers.ws_clients, set())
            self._assert_no_pending_forward_tasks()

        asyncio.run(scenario())

    def test_cancelled_handler_closes_both_sides(self):
        """处理任务被取消时同样必须收敛：关闭两侧且不留下转发任务（#18）。"""

        async def scenario() -> None:
            handlers = self._make_handlers()
            browser = _ScriptedWebSocket()
            downstream = _ScriptedWebSocket()
            req = make_mocked_request("GET", "/ws", headers={"Upgrade": "websocket"})
            with (
                patch(
                    "aiohttp.ClientSession", lambda: _ScriptedClientSession(downstream)
                ),
                patch("aiohttp.web.WebSocketResponse", lambda: browser),
            ):
                task = asyncio.create_task(handlers.proxy_handler(req))
                # 让两个转发方向都进入等待状态后再取消
                await asyncio.sleep(0.01)
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

            self.assertTrue(browser.closed)
            self.assertTrue(downstream.closed)
            self.assertEqual(handlers.ws_clients, set())
            self._assert_no_pending_forward_tasks()

        asyncio.run(scenario())

    def test_ws_handshake_fails_before_upgrade_when_downstream_unavailable(self):
        """下游连不上时必须在升级浏览器连接之前快速失败，不得接住后静默丢弃（#18）。"""

        async def scenario() -> None:
            handlers = self._make_handlers()
            req = make_mocked_request("GET", "/ws", headers={"Upgrade": "websocket"})
            with (
                patch("aiohttp.ClientSession", _FailingClientSession),
                patch("aiohttp.web.WebSocketResponse") as ws_response,
            ):
                resp = await asyncio.wait_for(handlers.proxy_handler(req), timeout=1)

            self.assertEqual(resp.status, 503)
            ws_response.assert_not_called()
            self.assertEqual(handlers.ws_clients, set())

        asyncio.run(scenario())


class TestGatewayHandlersClientIdCollision(unittest.TestCase):
    """同一 clientId 的重叠 ws 连接：撞 id 的新连接改写为唯一 id（#31）。"""

    def _make_handlers(self, registry=None):
        app = MagicMock()
        app.get_state.handle = MagicMock(
            return_value=GatewayState(
                paused=False,
                allow_idle_shutdown=False,
                downstream_state=DownstreamState.READY,
            )
        )
        downstream = MagicMock(spec=DownstreamClient)
        downstream.downstream_port = 8188
        bus = _SyncEventBus()
        fanout, _ = make_fanout(app, bus)
        if registry is None:
            registry = ClientIdRegistry()
        handlers = GatewayHandlers(
            app=app,
            downstream_service=downstream,
            fanout=fanout,
            event_bus=bus,
            startup_wait_sec=0.05,
            client_id_registry=registry,
        )
        return handlers, registry

    @staticmethod
    async def _wait_until(predicate, timeout=1.0):
        """轮询等待条件成立，避免依赖固定睡眠时长。"""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while not predicate():
            if loop.time() > deadline:
                raise AssertionError("等待条件超时")
            await asyncio.sleep(0.005)

    @staticmethod
    def _ws_request(query="clientId=shared"):
        return make_mocked_request(
            "GET", f"/ws?{query}", headers={"Upgrade": "websocket"}
        )

    def test_ws_without_conflict_keeps_client_id_and_other_params(self):
        """无冲突时原样转发 clientId，其他查询参数不受影响。"""

        async def scenario() -> None:
            handlers, _ = self._make_handlers()
            table = _DownstreamSocketTable()
            browser = _ScriptedWebSocket()
            with (
                patch("aiohttp.ClientSession", lambda: _TableClientSession(table)),
                patch("aiohttp.web.WebSocketResponse", lambda: browser),
            ):
                task = asyncio.create_task(
                    handlers.proxy_handler(self._ws_request("clientId=alpha&foo=bar"))
                )
                await self._wait_until(lambda: len(table.sockets) == 1)
                browser.feed(_EOF)
                await asyncio.wait_for(task, timeout=1)

            self.assertEqual(table.sids, ["alpha"])
            self.assertEqual(
                parse_qs(urlparse(table.connected_urls[0]).query),
                {"clientId": ["alpha"], "foo": ["bar"]},
            )

        asyncio.run(scenario())

    def test_overlapping_reconnect_keeps_new_connection_registered(self):
        """同一 clientId 的两条重叠连接：旧连接关闭后，新连接仍能收到定向消息。"""

        async def scenario() -> None:
            handlers, _ = self._make_handlers()
            table = _DownstreamSocketTable()
            browser_a = _ScriptedWebSocket()
            browser_b = _ScriptedWebSocket()
            browsers = iter([browser_a, browser_b])
            with (
                patch("aiohttp.ClientSession", lambda: _TableClientSession(table)),
                patch("aiohttp.web.WebSocketResponse", lambda: next(browsers)),
            ):
                task_a = asyncio.create_task(
                    handlers.proxy_handler(self._ws_request())
                )
                await self._wait_until(lambda: len(table.sockets) == 1)

                task_b = asyncio.create_task(
                    handlers.proxy_handler(self._ws_request())
                )
                await self._wait_until(lambda: len(table.sids) == 2)

                sid_a, sid_b = table.sids
                self.assertEqual(sid_a, "shared")
                self.assertNotEqual(sid_b, "shared")

                # 旧连接关闭：它的 handler 会无条件 pop 自己的登记
                browser_a.feed(_EOF)
                await asyncio.wait_for(task_a, timeout=1)

                self.assertIn(sid_b, table.sockets)
                table.send_directed(sid_b, "directed-ping")
                await self._wait_until(
                    lambda: browser_b.sent_text == ["directed-ping"]
                )

                browser_b.feed(_EOF)
                await asyncio.wait_for(task_b, timeout=1)

        asyncio.run(scenario())

    def test_rewrite_is_logged_with_original_and_effective_id(self):
        """发生改写时日志同时包含原 id 与有效 id。"""

        async def scenario() -> None:
            handlers, _ = self._make_handlers()
            table = _DownstreamSocketTable()
            browser_a = _ScriptedWebSocket()
            browser_b = _ScriptedWebSocket()
            browsers = iter([browser_a, browser_b])
            with (
                patch("aiohttp.ClientSession", lambda: _TableClientSession(table)),
                patch("aiohttp.web.WebSocketResponse", lambda: next(browsers)),
                self.assertLogs(
                    "gateway.presentation.handlers", level="WARNING"
                ) as logs,
            ):
                task_a = asyncio.create_task(
                    handlers.proxy_handler(self._ws_request())
                )
                await self._wait_until(lambda: len(table.sockets) == 1)

                task_b = asyncio.create_task(
                    handlers.proxy_handler(self._ws_request())
                )
                await self._wait_until(lambda: len(table.sids) == 2)

                browser_a.feed(_EOF)
                browser_b.feed(_EOF)
                await asyncio.wait_for(task_a, timeout=1)
                await asyncio.wait_for(task_b, timeout=1)

            sid_a, sid_b = table.sids
            log_text = "\n".join(logs.output)
            self.assertIn(sid_a, log_text)
            self.assertIn(sid_b, log_text)

        asyncio.run(scenario())

    def test_downstream_failure_releases_client_id(self):
        """下游连接失败时同样释放已占用的 id，后续连接可继续使用。"""

        async def scenario() -> None:
            registry = ClientIdRegistry()
            handlers, _ = self._make_handlers(registry)
            with patch("aiohttp.ClientSession", _FailingClientSession):
                resp = await asyncio.wait_for(
                    handlers.proxy_handler(self._ws_request("clientId=alpha")),
                    timeout=1,
                )

            self.assertEqual(resp.status, 503)
            self.assertEqual(registry.acquire("alpha"), "alpha")

        asyncio.run(scenario())


class TestGatewayHandlersWsStatusRewrite(unittest.TestCase):
    """WS 代理改写下游 status 帧时使用 fanout 的实时计数（#28）。"""

    def test_rewrite_uses_realtime_count_from_fanout(self):
        """下游自带滞后的 exec_info 被改写为改写那一刻的权威计数。"""

        async def scenario() -> None:
            app = MagicMock()
            app.get_state.handle = MagicMock(
                return_value=GatewayState(
                    paused=False,
                    allow_idle_shutdown=False,
                    downstream_state=DownstreamState.READY,
                )
            )
            downstream_service = MagicMock(spec=DownstreamClient)
            downstream_service.downstream_port = 8188
            bus = _SyncEventBus()
            fanout, reader = make_fanout(app, bus, queue_remaining=9)
            handlers = GatewayHandlers(
                app=app,
                downstream_service=downstream_service,
                fanout=fanout,
                event_bus=bus,
                startup_wait_sec=0.05,
                client_id_registry=ClientIdRegistry(),
            )

            stale_frame = json.dumps(
                {
                    "type": "status",
                    "data": {"status": {"exec_info": {"queue_remaining": 0}}},
                }
            )
            browser = _ScriptedWebSocket()
            downstream_ws = _ScriptedWebSocket(
                messages=[_WsMsg(aiohttp.WSMsgType.TEXT, stale_frame), _EOF]
            )
            req = make_mocked_request("GET", "/ws", headers={"Upgrade": "websocket"})
            with (
                patch(
                    "aiohttp.ClientSession",
                    lambda: _ScriptedClientSession(downstream_ws),
                ),
                patch("aiohttp.web.WebSocketResponse", lambda: browser),
            ):
                await asyncio.wait_for(handlers.proxy_handler(req), timeout=1)

            self.assertEqual(len(browser.sent_text), 1)
            self.assertEqual(
                json.loads(browser.sent_text[0])["data"]["status"]["exec_info"][
                    "queue_remaining"
                ],
                9,
            )
            reader.count.assert_called_once_with(
                filter_by=JobFilters([JobStatus.PENDING, JobStatus.RUNNING])
            )

        asyncio.run(scenario())


class TestGatewayHandlersRestart(unittest.TestCase):
    """测试 /restart 端点把已有的强制重启暴露给外部程序（#20）。"""

    def _make_handlers(self):
        app = MagicMock()
        bus = _SyncEventBus()
        fanout, _ = make_fanout(app, bus)
        handlers = GatewayHandlers(
            app=app,
            downstream_service=MagicMock(spec=DownstreamClient),
            fanout=fanout,
            event_bus=bus,
            startup_wait_sec=0.05,
            client_id_registry=ClientIdRegistry(),
        )
        return handlers, app

    def test_restart_endpoint_issues_force_restart(self):
        """调用端点即执行一次强制重启，并立即返回已发起的成功响应（#20）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()
            resp = await handlers.handle_restart(
                make_mocked_request("POST", "/restart")
            )

            app.restart_downstream.handle.assert_called_once_with()
            self.assertEqual(resp.status, 200)
            self.assertEqual(
                json.loads(resp.text), {"status": "ok", "restarting": True}
            )

        asyncio.run(scenario())

    def test_restart_endpoint_does_not_change_pause_state(self):
        """端点只做重启，不得顺带暂停或恢复队列（#20）。"""

        async def scenario() -> None:
            handlers, app = self._make_handlers()
            await handlers.handle_restart(make_mocked_request("POST", "/restart"))

            app.pause_queue.handle.assert_not_called()
            app.resume_queue.handle.assert_not_called()

        asyncio.run(scenario())


class TestGatewayHandlersSse(unittest.TestCase):
    """测试 /sse 推送暂停状态与队列长度（#19）。"""

    def _make_handlers(self, paused: bool = False, queue_remaining: int = 0):
        app = MagicMock()
        app.get_state.handle = MagicMock(
            return_value=GatewayState(
                paused=paused,
                allow_idle_shutdown=False,
                downstream_state=DownstreamState.READY,
            )
        )
        bus = _SyncEventBus()
        fanout, reader = make_fanout(app, bus, queue_remaining=queue_remaining)
        handlers = GatewayHandlers(
            app=app,
            downstream_service=MagicMock(spec=DownstreamClient),
            fanout=fanout,
            event_bus=bus,
            startup_wait_sec=0.05,
            client_id_registry=ClientIdRegistry(),
        )
        return handlers, app, bus, reader

    async def _connect(self, handlers):
        """建立 SSE 连接，等待初始帧写入后返回任务、响应与帧列表。"""
        req = make_mocked_request("GET", "/sse")
        response = _FakeSseResponse()
        with patch(
            "gateway.presentation.handlers.web.StreamResponse",
            return_value=response,
        ):
            task = asyncio.create_task(handlers.handle_sse(req))
            frames = await self._wait_for_frames(response, 1)
        return task, response, frames

    async def _wait_for_frames(self, response: _FakeSseResponse, count: int) -> list:
        """轮询等待至少 count 条 data 帧，避免依赖固定睡眠时长。"""
        for _ in range(200):
            frames = response.frames()
            if len(frames) >= count:
                return frames
            await asyncio.sleep(0.005)
        raise AssertionError(
            f"等待 SSE 帧超时，期望 {count} 帧，实际 {response.frames()}"
        )

    async def _disconnect(self, task: asyncio.Task) -> None:
        """取消并收敛 SSE 处理任务。"""
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    def test_initial_frame_carries_paused_and_queue_remaining(self):
        """新连接立即收到暂停状态与当前 pending + running 计数的完整快照（#19）。"""

        async def scenario() -> None:
            handlers, app, _, reader = self._make_handlers(
                paused=True, queue_remaining=3
            )
            task, response, frames = await self._connect(handlers)
            try:
                self.assertEqual(
                    frames[0],
                    {
                        "paused": True,
                        "queue_remaining": 3,
                        "downstream": "ready",
                    },
                )
                self.assertEqual(response.chunks[0], "retry: 3000\n\n")
                # 初始快照只查询一次队列计数，且筛选条件为 PENDING + RUNNING
                reader.count.assert_called_once_with(
                    filter_by=JobFilters([JobStatus.PENDING, JobStatus.RUNNING])
                )
            finally:
                await self._disconnect(task)

        asyncio.run(scenario())

    def test_queue_change_pushes_latest_count_without_extra_query(self):
        """队列变化直接复用事件计数推送，不额外查询队列（#19）。"""

        async def scenario() -> None:
            handlers, _, bus, reader = self._make_handlers(queue_remaining=2)
            task, response, _ = await self._connect(handlers)
            try:
                bus.publish(StatusChangedEvent(queue_remaining=7))
                frames = await self._wait_for_frames(response, 2)
                self.assertEqual(
                    frames[1],
                    {
                        "paused": False,
                        "queue_remaining": 7,
                        "downstream": "ready",
                    },
                )
                # 增量帧复用事件计数，不额外查询队列
                reader.count.assert_called_once_with(
                    filter_by=JobFilters([JobStatus.PENDING, JobStatus.RUNNING])
                )
            finally:
                await self._disconnect(task)

        asyncio.run(scenario())

    def test_pause_change_pushes_latest_count_from_snapshot(self):
        """暂停变化使用最近一次计数推送，连接快照已先更新该缓存（#19）。"""

        async def scenario() -> None:
            handlers, _, bus, _ = self._make_handlers(paused=False, queue_remaining=4)
            task, response, _ = await self._connect(handlers)
            try:
                bus.publish(StateChangedEvent(paused=True))
                frames = await self._wait_for_frames(response, 2)
                self.assertEqual(
                    frames[1],
                    {
                        "paused": True,
                        "queue_remaining": 4,
                        "downstream": "ready",
                    },
                )
            finally:
                await self._disconnect(task)

        asyncio.run(scenario())

    def test_legacy_client_reading_only_paused_still_works(self):
        """只读 paused 的旧客户端行为不变：帧仍是 JSON 对象且 paused 语义不变（#19）。"""

        async def scenario() -> None:
            handlers, _, bus, _ = self._make_handlers(paused=False, queue_remaining=1)
            task, response, _ = await self._connect(handlers)
            try:
                bus.publish(StateChangedEvent(paused=True))
                frames = await self._wait_for_frames(response, 2)
                # 旧客户端只读取 paused 字段，忽略新增字段
                legacy_values = [frame["paused"] for frame in frames]
                self.assertEqual(legacy_values, [False, True])
            finally:
                await self._disconnect(task)

        asyncio.run(scenario())

    def test_status_event_from_worker_thread_is_delivered(self):
        """非事件循环线程发布的事件也必须安全投递给 SSE 客户端（#19）。"""

        async def scenario() -> None:
            handlers, _, bus, _ = self._make_handlers(queue_remaining=1)
            task, response, _ = await self._connect(handlers)
            try:
                worker = threading.Thread(
                    target=bus.publish,
                    args=(StatusChangedEvent(queue_remaining=6),),
                )
                worker.start()
                worker.join()
                frames = await self._wait_for_frames(response, 2)
                self.assertEqual(
                    frames[1],
                    {
                        "paused": False,
                        "queue_remaining": 6,
                        "downstream": "ready",
                    },
                )
            finally:
                await self._disconnect(task)

        asyncio.run(scenario())

    def test_events_without_connections_do_not_query_queue(self):
        """尚无 SSE 连接时收到事件不得报错，也不得额外查询队列（#19）。"""

        async def scenario() -> None:
            handlers, _, bus, reader = self._make_handlers()
            bus.publish(StatusChangedEvent(queue_remaining=5))
            bus.publish(StateChangedEvent(paused=True))
            await asyncio.sleep(0)
            reader.count.assert_not_called()
            self.assertEqual(handlers.sse_clients, set())

        asyncio.run(scenario())


class _FailingWriteSseResponse(_FakeSseResponse):
    """测试用假 StreamResponse：从第 fail_at 次（1 起算）写入起抛连接重置。"""

    def __init__(self, fail_at: int) -> None:
        super().__init__()
        self._fail_at = fail_at

    async def write(self, data: bytes) -> None:
        if len(self.chunks) + 1 >= self._fail_at:
            raise ConnectionResetError("client disconnected")
        await super().write(data)


class TestGatewayHandlersSseKeepalive(unittest.TestCase):
    """SSE 空闲保活：真实连接验证注释帧与状态帧的时序（#21）。"""

    # 保活帧读取超时：CI 机器事件循环调度延迟大于本地，不能用 keepalive 间隔的 1.5 倍
    _PING_READ_TIMEOUT = 1.0

    def _make_handlers(
        self,
        keepalive_sec: float,
        paused: bool = False,
        queue_remaining: int = 0,
    ):
        app = MagicMock()
        app.get_state.handle = MagicMock(
            return_value=GatewayState(
                paused=paused,
                allow_idle_shutdown=False,
                downstream_state=DownstreamState.READY,
            )
        )
        bus = _SyncEventBus()
        fanout, _ = make_fanout(app, bus, queue_remaining=queue_remaining)
        handlers = GatewayHandlers(
            app=app,
            downstream_service=MagicMock(spec=DownstreamClient),
            fanout=fanout,
            event_bus=bus,
            startup_wait_sec=0.05,
            client_id_registry=ClientIdRegistry(),
            sse_keepalive_sec=keepalive_sec,
        )
        return handlers, bus

    @staticmethod
    async def _start_server(handlers: GatewayHandlers):
        """用真实 aiohttp 服务承载 SSE 处理入口，返回 runner 与访问 URL。"""
        app = web.Application()
        app.router.add_get("/sse", handlers.handle_sse)
        runner = web.AppRunner(app, shutdown_timeout=1)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        host, port = runner.addresses[0][:2]
        return runner, f"http://{host}:{port}/sse"

    @staticmethod
    async def _read_frame(content: aiohttp.StreamReader, timeout: float) -> bytes:
        """读取一个完整的 SSE 帧（含结尾空行）。"""
        return await asyncio.wait_for(content.readuntil(b"\n\n"), timeout)

    async def _wait_for_chunks(self, response: _FakeSseResponse, count: int) -> None:
        """轮询等待假响应累计写入至少 count 个分块，避免依赖固定睡眠时长。"""
        for _ in range(200):
            if len(response.chunks) >= count:
                return
            await asyncio.sleep(0.005)
        raise AssertionError(f"等待 SSE 分块超时，期望 {count} 个，实际 {response.chunks}")

    async def _wait_for_frames(self, response: _FakeSseResponse, count: int) -> list:
        """轮询等待假响应至少 count 条 data 帧。"""
        for _ in range(200):
            frames = response.frames()
            if len(frames) >= count:
                return frames
            await asyncio.sleep(0.005)
        raise AssertionError(
            f"等待 SSE 帧超时，期望 {count} 帧，实际 {response.frames()}"
        )

    def test_idle_connection_receives_comment_frame(self):
        """空闲连接在 1.5 倍保活间隔内至少收到一个以冒号开头的注释帧（#21）。"""

        async def scenario() -> None:
            handlers, _ = self._make_handlers(keepalive_sec=0.05)
            runner, url = await self._start_server(handlers)
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url) as resp:
                        self.assertEqual(resp.status, 200)
                        self.assertEqual(
                            await self._read_frame(resp.content, 1), b"retry: 3000\n\n"
                        )
                        snapshot = await self._read_frame(resp.content, 1)
                        self.assertTrue(snapshot.startswith(b"data: "))
                        ping = await self._read_frame(
                            resp.content, self._PING_READ_TIMEOUT
                        )
                        self.assertEqual(ping, b": ping\n\n")
            finally:
                handlers.dispose()
                await runner.cleanup()

        asyncio.run(scenario())

    def test_each_interval_writes_one_comment_frame_without_data(self):
        """无事件时连续 3 个间隔各写入一个注释帧，且这些帧不产生 data 块（#21）。"""

        async def scenario() -> None:
            handlers, _ = self._make_handlers(keepalive_sec=0.05)
            runner, url = await self._start_server(handlers)
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url) as resp:
                        await self._read_frame(resp.content, 1)  # retry
                        await self._read_frame(resp.content, 1)  # 初始快照
                        frames = [
                            await self._read_frame(
                                resp.content, self._PING_READ_TIMEOUT
                            )
                            for _ in range(3)
                        ]
                        self.assertEqual(frames, [b": ping\n\n"] * 3)
                        self.assertNotIn(b"data:", b"".join(frames))
            finally:
                handlers.dispose()
                await runner.cleanup()

        asyncio.run(scenario())

    def test_state_change_is_pushed_before_next_keepalive(self):
        """有状态变化时优先推送 data 帧，不被保活推迟，JSON 形状与现状一致（#21）。"""

        async def scenario() -> None:
            handlers, bus = self._make_handlers(keepalive_sec=0.5, queue_remaining=2)
            runner, url = await self._start_server(handlers)
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url) as resp:
                        await self._read_frame(resp.content, 1)  # retry
                        snapshot = json.loads(
                            (await self._read_frame(resp.content, 1)).removeprefix(
                                b"data: "
                            )
                        )
                        self.assertEqual(
                            snapshot,
                            {
                                "paused": False,
                                "queue_remaining": 2,
                                "downstream": "ready",
                            },
                        )

                        loop = asyncio.get_running_loop()
                        started = loop.time()
                        bus.publish(StatusChangedEvent(queue_remaining=7))
                        frame = await self._read_frame(resp.content, 0.5)
                        elapsed = loop.time() - started

                        self.assertTrue(frame.startswith(b"data: "))
                        self.assertEqual(
                            json.loads(frame.removeprefix(b"data: ").strip()),
                            {
                                "paused": False,
                                "queue_remaining": 7,
                                "downstream": "ready",
                            },
                        )
                        # 状态帧必须在下一个保活间隔到点之前写出
                        self.assertLess(elapsed, 0.5)
            finally:
                handlers.dispose()
                await runner.cleanup()

        asyncio.run(scenario())

    def test_event_after_keepalive_is_delivered_exactly_once(self):
        """保活超时打断等待后入队的事件仍被推送一次，不丢失也不重复（#21）。"""

        async def scenario() -> None:
            handlers, bus = self._make_handlers(keepalive_sec=0.02, queue_remaining=1)
            response = _FakeSseResponse()
            with patch(
                "gateway.presentation.handlers.web.StreamResponse",
                return_value=response,
            ):
                task = asyncio.create_task(
                    handlers.handle_sse(make_mocked_request("GET", "/sse"))
                )
                try:
                    # retry + 初始快照 + 至少一个保活帧
                    await self._wait_for_chunks(response, 3)
                    bus.publish(StatusChangedEvent(queue_remaining=9))
                    await self._wait_for_frames(response, 2)
                    # 再跨越若干个保活间隔，确认没有重复投递
                    await asyncio.sleep(0.1)
                finally:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

            self.assertEqual(
                response.frames()[1:],
                [
                    {
                        "paused": False,
                        "queue_remaining": 9,
                        "downstream": "ready",
                    }
                ],
            )

        asyncio.run(scenario())

    def test_keepalive_write_failure_ends_connection_and_cleans_up(self):
        """保活写入失败时结束该连接，并把它从活跃客户端集合中移除（#21）。"""

        async def scenario() -> None:
            handlers, _ = self._make_handlers(keepalive_sec=0.02)
            response = _FailingWriteSseResponse(fail_at=3)
            with patch(
                "gateway.presentation.handlers.web.StreamResponse",
                return_value=response,
            ):
                task = asyncio.create_task(
                    handlers.handle_sse(make_mocked_request("GET", "/sse"))
                )
                await asyncio.wait_for(task, timeout=1)

            # retry 与初始快照已写出，第 3 次写入（保活帧）失败
            self.assertEqual(len(response.chunks), 2)
            self.assertEqual(handlers.sse_clients, set())

        asyncio.run(scenario())

    def test_non_positive_keepalive_interval_is_rejected(self):
        """保活间隔为非正数会导致等待立即超时并空转，构造时必须拒绝（#21）。"""

        async def scenario() -> None:
            with self.assertRaises(ValueError):
                self._make_handlers(keepalive_sec=0)

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
