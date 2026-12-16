import json
import logging
import traceback
import asyncio
import time
from pathlib import Path
from urllib.parse import urlencode
import aiohttp
from aiohttp import web
from typing import List, Optional, Set, Union, cast, Dict, Any

from gateway.shared.utils import raw_json_dumps
from gateway.shared.interfaces import (
    DownstreamClient,
    EventBus,
)
from gateway.shared.models import DownstreamState, JobStatus, JobFilters
from gateway.shared.events import DownstreamStateChanged
from gateway.shared.exceptions import GatewayError, JobNotFoundError
from gateway.application.facade import AppFacade
from gateway.presentation.client_id_registry import ClientIdRegistry
from gateway.presentation.formatters import format_job_summary, format_job_detail
from gateway.presentation.status_fanout import StatusFanout

_STATIC_DIR = Path(__file__).parent / "static"
_LOADING_HTML = (_STATIC_DIR / "loading.html").read_text(encoding="utf-8")
_EXT_EXTENSION_JS = (_STATIC_DIR / "index.js").read_text(encoding="utf-8")
_EXT_JS_URL = "/extensions/io.github.natescarlet.pause-resume/index.js"

# 默认 SSE 保活间隔：给 60s 级的反向代理空闲阈值留出余量
_DEFAULT_SSE_KEEPALIVE_SEC = 25.0
# SSE 注释帧：以冒号开头，客户端按协议忽略，不会触发 message 事件
_SSE_KEEPALIVE_FRAME = b": ping\n\n"

logger = logging.getLogger(__name__)


class GatewayHandlers:
    """HTTP/SSE/WebSocket 反向代理请求处理器，承载了表示层与 web 框架的具体交互。"""

    def __init__(
        self,
        app: AppFacade,
        downstream_service: DownstreamClient,
        fanout: StatusFanout,
        event_bus: EventBus,
        startup_wait_sec: float,
        client_id_registry: ClientIdRegistry,
        sse_keepalive_sec: float = _DEFAULT_SSE_KEEPALIVE_SEC,
    ):
        self._app = app
        self._downstream_service = downstream_service
        self._fanout = fanout
        self._event_bus = event_bus
        self._client_id_registry = client_id_registry
        # 下游未就绪时，代理 API 请求等待其就绪的最长秒数
        self._startup_wait_sec = startup_wait_sec
        # SSE 连接空闲多久写一次保活注释帧；0 或负值会让等待立即超时并空转
        if sse_keepalive_sec <= 0:
            raise ValueError(
                f"sse_keepalive_sec 必须为正数，实际为 {sse_keepalive_sec}"
            )
        self._sse_keepalive_sec = sse_keepalive_sec

    @property
    def sse_clients(self) -> Set[asyncio.Queue[str]]:
        """活跃 SSE 帧队列，由 fanout 统一管理。"""
        return self._fanout.sse_clients

    @property
    def ws_clients(self) -> Set[web.WebSocketResponse]:
        """活跃 WS 连接，由 fanout 统一管理。"""
        return self._fanout.ws_clients

    async def handle_pause(self, request: web.Request) -> web.Response:
        """暂停队列接口。"""
        restart_after_idle = False
        if request.body_exists:
            try:
                body = await request.json()
            except (json.JSONDecodeError, TypeError):
                return web.Response(status=400, text="Bad Request: Invalid JSON body")
            if not isinstance(body, dict):
                return web.Response(
                    status=400, text="Bad Request: Body must be a JSON object"
                )
            body_dict = cast(Dict[str, Any], body)
            val = body_dict.get("restart_after_idle")
            if val is not None:
                if not isinstance(val, bool):
                    return web.Response(
                        status=400,
                        text="Bad Request: 'restart_after_idle' must be a boolean",
                    )
                restart_after_idle = val

        self._app.pause_queue.handle(restart_after_idle=restart_after_idle)
        return web.json_response({"status": "ok", "paused": True})

    async def handle_resume(self, request: web.Request) -> web.Response:
        """恢复队列接口。"""
        self._app.resume_queue.handle()
        return web.json_response({"status": "ok", "paused": False})

    async def handle_restart(self, request: web.Request) -> web.Response:
        """立即强制重启下游接口。

        与托盘「立即重启下游」语义一致：正在执行的任务按中断重新入列。
        不改变暂停状态，也不等待下游就绪，发起重启后立即返回。
        """
        self._app.restart_downstream.handle()
        return web.json_response({"status": "ok", "restarting": True})

    async def handle_state(self, request: web.Request) -> web.Response:
        """查询网关状态接口。"""
        state = self._app.get_state.handle()
        return web.json_response(
            {
                "paused": state.paused,
                "allow_idle_shutdown": state.allow_idle_shutdown,
                "downstream": state.downstream_state.value,
            }
        )

    async def handle_sse(self, request: web.Request) -> web.StreamResponse:
        """建立 SSE 连接推送暂停状态与队列长度。"""
        response = web.StreamResponse(
            status=200,
            reason="OK",
            headers={
                "Content-Type": "text/event-stream",
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
            },
        )
        await response.prepare(request)

        # 初始快照与后续增量帧均由 fanout 派生，字段不会各自为政
        q, status = self._fanout.connect_sse()
        try:
            await response.write(b"retry: 3000\n\n")
            await response.write(f"data: {status.to_sse_data()}\n\n".encode("utf-8"))

            while True:
                try:
                    # 空闲超过保活间隔时写注释帧，避免客户端与代理按空闲断流
                    async with asyncio.timeout(self._sse_keepalive_sec):
                        data = await q.get()
                except TimeoutError:
                    await response.write(_SSE_KEEPALIVE_FRAME)
                    continue
                if data == "shutdown":
                    q.task_done()
                    break
                await response.write(f"data: {data}\n\n".encode("utf-8"))
                q.task_done()
        except (asyncio.CancelledError, ConnectionResetError):
            pass
        finally:
            self._fanout.disconnect_sse(q)
        return response

    async def proxy_handler(
        self, request: web.Request
    ) -> Union[web.Response, web.StreamResponse]:
        """核心反向代理路由，将请求分发到对应的拦截处理器。"""
        path = request.path
        if path == "/io.github.natescarlet.pause-resume" or path.startswith(
            "/io.github.natescarlet.pause-resume/"
        ):
            return web.Response(status=404, text="Not Found")

        method = request.method
        accept = request.headers.get("Accept", "")

        # 停机只能由活动结束：任何代理请求都在就绪检查之前先触发唤醒，
        # 随后的等待与加载页逻辑与冷启动中的下游完全一致
        self._app.wake_downstream.handle()

        # 检查是否为网关可以独立处理的本地接口，放行其 503 检查
        is_local_jobs_api = (
            (method == "GET" and path in ("/api/jobs", "/api/jobs/"))
            or (
                method == "GET"
                and path.startswith("/api/jobs/")
                and len(path.strip("/").split("/")) == 3
            )
            or (
                method == "POST"
                and path.startswith("/api/jobs/")
                and path.endswith("/cancel")
            )
        )

        if (
            self._app.get_state.handle().downstream_state != DownstreamState.READY
            and not is_local_jobs_api
        ):
            if method == "GET" and (
                path == "/" or path == "/index.html" or "text/html" in accept
            ):
                return web.Response(
                    content_type="text/html",
                    text=_LOADING_HTML,
                )
            # API 调用通常不便重发，改为持续等待下游就绪，超时才返回错误
            if not await self._wait_for_downstream_ready():
                return web.Response(
                    status=503, text="Service Unavailable: Downstream is booting up"
                )

        # 以下按"是否产生活动"分组排列，请勿随意调换顺序：
        # 1-2 扩展加载管道：页面自身的加载过程，不算用户活动
        # 3 WebSocket 代理：连接建立时单独计一次活动（见 _handle_ws_proxy）
        # 4 之后的所有分支都是用户发起的真实使用，统一计为一次活动

        # 1. 扩展加载管道：向扩展列表追加我们的扩展 URL
        if method == "GET" and (path == "/api/extensions" or path == "/extensions"):
            downstream_url = self._build_downstream_url(request)
            return await self._handle_extensions_proxy(downstream_url)

        # 2. 扩展加载管道：返回我们的扩展 JS 文件
        if method == "GET" and path == _EXT_JS_URL:
            return web.Response(
                content_type="application/javascript",
                text=_EXT_EXTENSION_JS,
            )

        # 3. WebSocket 代理连接并拦截 status 推送
        if request.headers.get("Upgrade", "").lower() == "websocket":
            return await self._handle_ws_proxy(request)

        self._app.report_activity()

        # 4. 拦截任务提交：POST /prompt
        if method == "POST" and path in ("/prompt", "/api/prompt"):
            return await self._handle_prompt_submission(request)

        # 5. 拦截队列状态查询：GET /queue
        if method == "GET" and path in ("/queue", "/api/queue"):
            return await self._handle_queue_status()

        # 6. 拦截合并 jobs 查询：GET /api/jobs
        if method == "GET" and path in ("/api/jobs", "/api/jobs/"):
            return await self._handle_jobs_list(request)

        # 7. 拦截具体 job 取消：POST /api/jobs/{job_id}/cancel
        if (
            method == "POST"
            and path.startswith("/api/jobs/")
            and path.endswith("/cancel")
        ):
            return await self._handle_job_cancel(path)

        # 8. 拦截具体 job 详情查询：GET /api/jobs/{job_id}
        if method == "GET" and path.startswith("/api/jobs/"):
            return await self._handle_job_detail(path)

        # 9. 拦截清空/删除操作：POST /queue
        if method == "POST" and path in ("/queue", "/api/queue"):
            return await self._handle_queue_modify(request)

        # 10. 默认普通代理
        downstream_url = self._build_downstream_url(request)
        return await self._handle_default_proxy(request, method, downstream_url)

    async def _wait_for_downstream_ready(self) -> bool:
        """等待下游进入权威 READY 状态，最多等待 _startup_wait_sec 秒。

        通过事件总线订阅领域 seam 发布的 DownstreamStateChanged；事件唤醒后仍从门面复核
        权威状态，避免就绪后立即再次重启导致误判就绪。
        超过 _startup_wait_sec 秒仍未就绪则返回 False。
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._startup_wait_sec
        while True:
            if self._app.get_state.handle().downstream_state == DownstreamState.READY:
                return True
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False

            ready_event = asyncio.Event()

            def _on_state_changed(ev: DownstreamStateChanged) -> None:
                if ev.state == DownstreamState.READY:
                    ready_event.set()

            unsubscribe = self._event_bus.subscribe(
                DownstreamStateChanged, _on_state_changed
            )
            try:
                try:
                    await asyncio.wait_for(ready_event.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    return False
            finally:
                unsubscribe()

    def _build_downstream_url(
        self, request: web.Request, client_id: Optional[str] = None
    ) -> str:
        """构建下游 URL（仅用于代理转发，不含业务逻辑）。

        给出 client_id 时只替换查询串中的 clientId，其余参数语义不变
        （查询串会被重新编码）。
        """
        path_qs = request.path_qs
        if client_id is not None and request.query.get("clientId") != client_id:
            query = urlencode(
                [
                    (key, client_id if key == "clientId" else value)
                    for key, value in request.query.items()
                ]
            )
            path_qs = f"{request.path}?{query}" if query else request.path
        return f"http://127.0.0.1:{self._downstream_service.downstream_port}{path_qs}"

    async def _handle_prompt_submission(self, request: web.Request) -> web.Response:
        """拦截 POST /prompt，将任务加入网关队列。"""
        path = request.path
        t_start = time.perf_counter()
        try:
            t_json_start = time.perf_counter()
            body = await request.json()
            body_dict = cast(Dict[str, Any], body)
            t_json = (time.perf_counter() - t_json_start) * 1000

            prompt = cast(Dict[str, Any], body_dict.get("prompt", {}))
            extra_data_raw = body_dict.get("extra_data", {})
            extra_data = (
                dict(cast(Dict[str, Any], extra_data_raw))
                if isinstance(extra_data_raw, dict)
                else {}
            )
            prompt_id = body_dict.get("prompt_id")
            if prompt_id is not None:
                prompt_id = str(prompt_id)

            number = None
            if "number" in body_dict:
                try:
                    number = float(body_dict["number"])
                except (ValueError, TypeError):
                    pass

            front = bool(body_dict.get("front", False))

            result = self._app.add_job.handle(
                prompt=prompt,
                extra_data=extra_data,
                prompt_id=prompt_id,
                number=number,
                front=front,
            )

            t_total = (time.perf_counter() - t_start) * 1000
            logger.info(
                f"📥 Intercepted workflow {result.prompt_id} "
                f"number={result.number} "
                f"(json={t_json:.1f}ms total={t_total:.1f}ms)"
            )

            return web.json_response(
                {
                    "prompt_id": result.prompt_id,
                    "number": result.number,
                    "node_errors": {},
                }
            )
        except (GatewayError, ValueError, TypeError) as e:
            logger.error(f"Error processing {path}: {e}")
            traceback.print_exc()
            return web.Response(status=400, text=str(e))

    async def _handle_queue_status(self) -> web.Response:
        """返回网关队列状态（GET /queue）。"""
        jobs = self._app.get_queue.handle()
        res_data = {
            "queue_running": [
                t.to_list() for t in jobs if t.status == JobStatus.RUNNING
            ],
            "queue_pending": [
                t.to_list() for t in jobs if t.status == JobStatus.PENDING
            ],
        }
        return web.json_response(res_data, dumps=raw_json_dumps)

    async def _handle_jobs_list(self, request: web.Request) -> web.Response:
        """拦截 GET /api/jobs，返回分页的任务列表。"""
        t_total_start = time.perf_counter()
        query_params = {k: v for k, v in request.rel_url.query.items()}
        try:
            valid_statuses = {
                "pending",
                "in_progress",
                "completed",
                "failed",
                "cancelled",
            }
            status_param = query_params.get("status")
            if status_param:
                status_filter = [
                    s.strip().lower() for s in status_param.split(",") if s.strip()
                ]
                statuses: List[JobStatus] = []
                invalid_statuses: List[str] = []
                for sf in status_filter:
                    if sf == "pending":
                        statuses.append(JobStatus.PENDING)
                    elif sf == "in_progress":
                        statuses.append(JobStatus.RUNNING)
                    elif sf == "completed":
                        statuses.append(JobStatus.COMPLETED)
                    elif sf == "failed":
                        statuses.append(JobStatus.FAILED)
                    elif sf == "cancelled":
                        statuses.append(JobStatus.CANCELLED)
                    else:
                        invalid_statuses.append(sf)
                if invalid_statuses:
                    raise ValueError(
                        f"Invalid status value(s): {', '.join(invalid_statuses)}. "
                        f"Valid values: {', '.join(sorted(valid_statuses))}"
                    )
            else:
                statuses = [
                    JobStatus.PENDING,
                    JobStatus.RUNNING,
                    JobStatus.COMPLETED,
                    JobStatus.FAILED,
                    JobStatus.CANCELLED,
                ]

            limit_val = None
            if query_params.get("limit"):
                try:
                    limit_val = int(query_params["limit"])
                except ValueError:
                    pass
            offset_val = 0
            if query_params.get("offset"):
                try:
                    offset_val = int(query_params["offset"])
                except ValueError:
                    pass

            sort_order = query_params.get("sort_order", "desc").lower()
            reverse = sort_order == "desc"
            workflow_id_param = query_params.get("workflow_id")

            filter_by = JobFilters(statuses=statuses, workflow_id=workflow_id_param)

            t_get_jobs_start = time.perf_counter()
            page = await self._app.get_jobs.handle(
                filter_by=filter_by,
                limit=limit_val,
                offset=offset_val,
                desc=reverse,
            )
            t_get_jobs = (time.perf_counter() - t_get_jobs_start) * 1000

            t_get_job_count_start = time.perf_counter()
            total = await self._app.get_job_count.handle(filter_by=filter_by)
            t_get_job_count = (time.perf_counter() - t_get_job_count_start) * 1000

            t_format_start = time.perf_counter()

            jobs_json: List[Dict[str, Any]] = [
                format_job_summary(summary) for summary in page
            ]

            has_more = (offset_val + len(jobs_json)) < total

            res_data = {
                "jobs": jobs_json,
                "pagination": {
                    "offset": offset_val,
                    "limit": limit_val,
                    "total": total,
                    "has_more": has_more,
                },
            }
            t_format_data = (time.perf_counter() - t_format_start) * 1000

            t_total = (time.perf_counter() - t_total_start) * 1000
            server_timing = (
                f"get_jobs;dur={t_get_jobs:.2f}, "
                f"get_job_count;dur={t_get_job_count:.2f}, "
                f"format_data;dur={t_format_data:.2f}, "
                f"total;dur={t_total:.2f}"
            )
            headers = {"Server-Timing": server_timing}

            return web.json_response(res_data, headers=headers)
        except ValueError as e:
            return web.json_response({"error": str(e)}, status=400)

    async def _handle_job_cancel(self, path: str) -> web.Response:
        """拦截 POST /api/jobs/{job_id}/cancel，取消指定任务。"""
        parts = path.strip("/").split("/")
        if len(parts) == 4 and parts[3] == "cancel":
            job_id = parts[2]
            try:
                cancel_result = await self._app.cancel_job.handle(job_id)
                return web.json_response({"cancelled": cancel_result.cancelled})
            except JobNotFoundError:
                return web.Response(status=404, text="Job not found")
        return web.Response(status=404, text="Not found")

    async def _handle_job_detail(self, path: str) -> web.Response:
        """拦截 GET /api/jobs/{job_id}，返回任务详情。"""
        parts = path.strip("/").split("/")
        if len(parts) == 3:
            job_id = parts[2]
            res_data = await self._app.get_job_detail.handle(job_id)
            if res_data is not None:
                job_detail = format_job_detail(res_data)
                return web.json_response(job_detail, dumps=raw_json_dumps)
        return web.Response(status=404, text="Not found")

    async def _handle_queue_modify(self, request: web.Request) -> web.Response:
        """拦截 POST /queue，处理清空/删除操作。"""
        try:
            raw_body = await request.json()
        except (json.JSONDecodeError, TypeError):
            return web.Response(status=400, text="Bad Request: Invalid JSON body")
        body_json: Dict[str, Any] = {}
        if isinstance(raw_body, dict):
            body_json = cast(Dict[str, Any], raw_body)

        clear = bool(body_json.get("clear"))
        raw_delete = body_json.get("delete")
        delete_ids = None
        if isinstance(raw_delete, list):
            delete_ids = [str(item) for item in cast(List[Any], raw_delete)]

        self._app.modify_queue.handle(clear=clear, delete_ids=delete_ids)
        return web.Response(status=200)

    async def _handle_ws_proxy(
        self, request: web.Request
    ) -> Union[web.WebSocketResponse, web.Response]:
        """WebSocket 代理，拦截 status 消息注入 queue_remaining。

        收尾契约：返回前两侧连接均已结束、浏览器侧 WebSocketResponse 已被 close、
        本次占用的有效 clientId 已释放（下游连不上等失败路径同样释放）。
        下游连不上时在升级浏览器连接之前快速失败，避免接住浏览器连接后静默丢弃。
        """
        effective_client_id = self._acquire_client_id(request)
        try:
            downstream_url = self._build_downstream_url(
                request, client_id=effective_client_id
            )
            async with aiohttp.ClientSession() as session:
                try:
                    ws_client = await session.ws_connect(downstream_url)
                except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                    logger.error(f"WebSocket 下游连接失败: {e}")
                    return web.Response(
                        status=503,
                        text="Service Unavailable: Downstream WS unavailable",
                    )

                ws_server = web.WebSocketResponse()
                await ws_server.prepare(request)
                self._fanout.add_ws_client(ws_server)

                # 连接建立即计一次活动，连接存活期间不重复计数（挂着不等于在用）
                self._app.report_activity()

                try:
                    await self._forward_ws_pair(ws_server, ws_client)
                finally:
                    self._fanout.discard_ws_client(ws_server)
                    await self._close_ws_pair(ws_server, ws_client)
                return ws_server
        finally:
            if effective_client_id is not None:
                self._client_id_registry.release(effective_client_id)

    def _acquire_client_id(self, request: web.Request) -> Optional[str]:
        """为 ws 连接登记有效 clientId；未携带 clientId 时返回 None，由下游自行生成。"""
        requested_client_id = request.query.get("clientId")
        if requested_client_id is None:
            return None
        effective_client_id = self._client_id_registry.acquire(requested_client_id)
        if effective_client_id != requested_client_id:
            logger.warning(
                f"WebSocket clientId 冲突：{requested_client_id} 已被占用，"
                f"本次连接改用 {effective_client_id}"
            )
        return effective_client_id

    async def _forward_ws_pair(
        self,
        ws_server: web.WebSocketResponse,
        ws_client: aiohttp.ClientWebSocketResponse,
    ) -> None:
        """双向转发并收敛：任一方向结束、异常或取消时，取消另一方向并等待其结束。

        这里是唯一的收敛点。转发函数本身不关闭任何连接，关闭统一由
        _handle_ws_proxy 的收尾逻辑完成，保证每侧只被关闭一次。
        """
        forwards = [
            asyncio.create_task(
                self._forward_ws_direction(ws_client, ws_server, rewrite_status=True)
            ),
            asyncio.create_task(
                self._forward_ws_direction(ws_server, ws_client, rewrite_status=False)
            ),
        ]
        try:
            done, _ = await asyncio.wait(forwards, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if task.cancelled():
                    continue
                exc = task.exception()
                if exc is None:
                    continue
                # 任一侧被断开是代理配对正常结束方式，收尾仍由调用方统一执行
                if isinstance(exc, ConnectionResetError):
                    continue
                if isinstance(exc, aiohttp.ClientError):
                    logger.warning(f"WebSocket 代理下游连接中断: {exc}")
                    continue
                raise exc
        finally:
            for task in forwards:
                if not task.done():
                    task.cancel()
            # 等所有转发任务真正结束，避免残留任务继续读写已关闭的连接
            await asyncio.gather(*forwards, return_exceptions=True)

    async def _forward_ws_direction(
        self,
        ws_from: Union[web.WebSocketResponse, aiohttp.ClientWebSocketResponse],
        ws_to: Union[web.WebSocketResponse, aiohttp.ClientWebSocketResponse],
        rewrite_status: bool,
    ) -> None:
        """把 ws_from 的消息转发给 ws_to，来源结束即返回。"""
        async for msg in ws_from:
            if msg.type == aiohttp.WSMsgType.TEXT:
                data_str = msg.data
                if rewrite_status:
                    try:
                        data_json = json.loads(data_str)
                        if isinstance(data_json, dict):
                            data_dict = cast(Dict[str, Any], data_json)
                            if data_dict.get("type") == "status":
                                # 下游 exec_info 可能滞后，必须取改写瞬间的权威实时计数
                                remaining = self._fanout.get_queue_remaining()
                                data_payload = data_dict.get("data")
                                if isinstance(data_payload, dict):
                                    data_payload_dict = cast(
                                        Dict[str, Any], data_payload
                                    )
                                    status_info = data_payload_dict.get("status")
                                    if isinstance(status_info, dict):
                                        status_info_dict = cast(
                                            Dict[str, Any],
                                            status_info,
                                        )
                                        exec_info = status_info_dict.get("exec_info")
                                        if isinstance(exec_info, dict):
                                            exec_info_dict = cast(
                                                Dict[str, Any],
                                                exec_info,
                                            )
                                            exec_info_dict["queue_remaining"] = (
                                                remaining
                                            )
                                            data_str = json.dumps(data_dict)
                    except (json.JSONDecodeError, TypeError):
                        pass
                await ws_to.send_str(data_str)
            elif msg.type == aiohttp.WSMsgType.BINARY:
                await ws_to.send_bytes(msg.data)
            elif msg.type == aiohttp.WSMsgType.PING:
                await ws_to.ping()
            elif msg.type == aiohttp.WSMsgType.PONG:
                await ws_to.pong()
            elif msg.type == aiohttp.WSMsgType.CLOSE:
                break

    async def _close_ws_pair(
        self,
        ws_server: Union[web.WebSocketResponse, aiohttp.ClientWebSocketResponse],
        ws_client: Union[web.WebSocketResponse, aiohttp.ClientWebSocketResponse],
    ) -> None:
        """关闭两侧连接；优先关闭浏览器侧，让前端收到 close 后自行重连。"""
        try:
            await self._close_ws(ws_server)
        finally:
            # 浏览器侧关闭出错也必须继续关闭下游侧，保证整对生命周期收敛
            await self._close_ws(ws_client)

    @staticmethod
    async def _close_ws(
        ws: Union[web.WebSocketResponse, aiohttp.ClientWebSocketResponse],
    ) -> None:
        """幂等关闭单侧连接。"""
        if ws.closed:
            return
        try:
            await ws.close()
        except ConnectionResetError:
            # 对端已消失时 close 帧发送失败，连接本身已经结束，无需额外处理
            pass

    async def _handle_extensions_proxy(self, downstream_url: str) -> web.Response:
        """拦截 /api/extensions 响应，追加我们的扩展 URL。"""
        async with aiohttp.ClientSession() as session:
            async with session.get(downstream_url) as resp:
                if resp.status != 200:
                    return web.Response(status=resp.status, text=await resp.text())
                data = await resp.json()
                data.append(_EXT_JS_URL)
                return web.json_response(data)

    async def _handle_default_proxy(
        self, request: web.Request, method: str, downstream_url: str
    ) -> Union[web.Response, web.StreamResponse]:
        """默认代理转发，将请求原样转发到下游。"""
        headers = dict(request.headers)
        try:
            if request.body_exists:
                body = await request.read()
            else:
                body = None

            async with aiohttp.ClientSession() as session:
                async with session.request(
                    method, downstream_url, headers=headers, data=body
                ) as resp:
                    proxy_resp = web.StreamResponse(
                        status=resp.status, headers=resp.headers
                    )
                    await proxy_resp.prepare(request)
                    async for chunk in resp.content.iter_any():
                        await proxy_resp.write(chunk)
                    await proxy_resp.write_eof()
                    return proxy_resp
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            return web.Response(status=502, text=f"Bad Gateway: {e}")

    def dispose(self) -> None:
        """经 fanout 的释放入口取消订阅与定时器，并收敛其管理的连接。"""
        self._fanout.dispose()
