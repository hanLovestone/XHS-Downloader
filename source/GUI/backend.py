"""PyWebView 静态界面与下载器核心之间的运行时桥接层。"""

import asyncio
import os
import sys
import time
from asyncio import CancelledError
from collections import deque
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from re import search
from subprocess import DEVNULL, Popen
from threading import Event, Thread
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4
from webbrowser import open as open_browser

import webview
from pyperclip import copy, paste

# 远程接收链接服务所需的依赖；缺失时仅禁用该功能，不影响主程序。
try:
    import uvicorn
    from fastapi import FastAPI, Request
    from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse

    REMOTE_RECEIVE_AVAILABLE = True
except ImportError:
    REMOTE_RECEIVE_AVAILABLE = False

from ..application import XHS
from ..module import (
    LICENCE,
    RELEASES,
    REPOSITORY,
    VERSION_BETA,
    VERSION_MAJOR,
    VERSION_MINOR,
    VOLUME,
    Settings,
    compare_versions,
)
from ..translation import _
from .ui_strings import (
    NAME_FORMAT_FIELDS,
    get_ui_translations,
    normalize_name_format_field,
)

# 下载记录固定按每页 100 条返回，前端仅负责渲染当前页。
HISTORY_PAGE_SIZE = 100
ABOUT_URLS = {
    "repository": REPOSITORY,
    "discord": "https://discord.com/invite/ZYtmgKud9Y",
    "tk": "https://github.com/JoeanAmier/TikTokDownloader",
    "ks": "https://github.com/JoeanAmier/KS-Downloader",
}


def now_text() -> str:
    """返回用于界面显示的本地时间。"""

    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def task_display_id(url: str) -> str:
    parts = urlsplit(url)
    return parts.path.rstrip("/").rsplit("/", 1)[-1]


def build_update_result(release_url: str) -> dict[str, Any]:
    """根据 GitHub 重定向后的发布页 URL 构造界面可直接展示的更新结果。"""

    tag = release_url.rstrip("/").split("/")[-1]
    match = search(r"(?<!\d)(\d+)\.(\d+)(?!\d)", tag)
    if not match:
        return {
            "status": "error",
            "message": _("无法解析版本号：{0}").format(tag),
        }

    target = tuple(map(int, match.groups()))
    current = (VERSION_MAJOR, VERSION_MINOR)
    latest_version = f"{target[0]}.{target[1]}"
    current_version = f"{VERSION_MAJOR}.{VERSION_MINOR}"
    if VERSION_BETA:
        current_version += " Beta"

    match compare_versions(
        f"{current[0]}.{current[1]}",
        latest_version,
        VERSION_BETA,
    ):
        case 4:
            kind = "update_available"
            title = _("检测到新版本：{0}.{1}").format(
                target[0],
                target[1],
            )
            message = _("当前版本为 {0}").format(current_version)
        case 3:
            kind = "stable_available"
            title = _("当前版本为开发版, 可更新至正式版")
            message = _("{0} 正式版已发布，当前版本为 {1}").format(
                latest_version, current_version
            )
        case 1:
            kind = "up_to_date"
            title = _("当前已是最新正式版")
            message = _("当前版本为 {0}").format(current_version)
        case 2:
            kind = "development_current"
            title = _("当前已是最新开发版")
            message = _("当前版本为 {0}，最新正式版为 {1}").format(
                current_version, latest_version
            )
        case _:
            return {
                "status": "error",
                "message": _("版本比较结果无效"),
            }

    return {
        "status": "ok",
        "kind": kind,
        "title": title,
        "message": message,
    }


@dataclass
class TaskState:
    """界面任务队列中的单个任务快照。"""

    task_id: str
    url: str
    source: str = "manual"
    state: str = "pending"
    script_data: dict[str, Any] | None = None
    index: list | tuple | None = None
    display_text: str | None = None
    # 失败原因描述（仅失败时有值），用于在界面展示更精确的提示。
    error: str = ""

    def as_dict(self) -> dict[str, Any]:
        """转换为可通过 PyWebView 序列化给 JavaScript 的普通字典。"""

        return {
            "task_id": self.task_id,
            "url": self.url,
            "display_text": self.display_text or self.url,
            "source": self.source,
            "state": self.state,
            "error": self.error,
        }


class GuiLogSink:
    """把核心下载器的 RichLog 写入接口适配到 GUI 日志缓冲区。"""

    def __init__(self, backend: "GuiBackend"):
        self.backend = backend

    def write(self, value: Any, scroll_end: bool = True) -> None:
        # 核心日志包含 Rich 样式；此处仅保留颜色对应的等级，交由前端完成着色。
        text = getattr(value, "plain", str(value))
        style = str(getattr(value, "style", ""))
        if "red" in style:
            level = "error"
        elif "yellow" in style:
            level = "warning"
        elif "green" in style:
            level = "success"
        else:
            level = "info"
        self.backend.add_log(text, level)


class GuiBackend:
    """维护一个下载器实例和一个长期运行的 asyncio 事件循环。"""

    # 状态快照中返回给前端渲染的任务数量上限，任务极多时避免序列化开销过大。
    SNAPSHOT_TASK_LIMIT = 500

    def __init__(self) -> None:
        self.loop: asyncio.AbstractEventLoop | None = None
        self.thread: Thread | None = None
        self.ready = Event()
        self.start_error: BaseException | None = None
        self.closed = False
        self.settings_manager = Settings(VOLUME)
        self.settings: dict[str, Any] = {}
        self.xhs: XHS | None = None
        self.task_queue: asyncio.Queue[str] | None = None
        self.worker: asyncio.Task | None = None
        self.monitor_task: asyncio.Task | None = None
        # 远程接收链接的 HTTP 服务（uvicorn.Server），未启动时为 None。
        self.remote_server: Any = None
        # 队列暂停开关；事件被置位时表示“允许继续”，worker 消费前会先等待它。
        self.resume_event: asyncio.Event | None = None
        self.paused = False
        self.tasks: dict[str, TaskState] = {}
        self.files: dict[str, dict[str, Any]] = {}
        self.history_revision = 0
        # 队列列表当前展示的页码（0 为最新一页），用于分页浏览大量任务。
        self.queue_page = 0
        self.logs: deque[dict[str, str]] = deque(maxlen=300)
        self.monitor: dict[str, Any] = {
            "active": False,
            "state": "stopped",
            "started_at": None,
            "created": 0,
        }

    def start(self, wait: bool = True) -> None:
        # PyWebView 的 JavaScript 调用来自主线程，下载器事件循环运行于后台线程，
        # 以避免网络请求阻塞窗口，并通过 call() 实现跨线程协程调度。
        self.thread = Thread(
            target=self._thread_main,
            name="xhs-gui-backend",
            daemon=True,
        )
        self.thread.start()
        Thread(
            target=self._watchdog_loop,
            name="xhs-watchdog",
            daemon=True,
        ).start()
        if not wait:
            return
        self.wait_until_ready()

    def _watchdog_loop(self) -> None:
        """卡死看门狗：独立线程，不依赖事件循环。

        若日志超过 15 分钟没有更新、且最后记录仍处于下载进行中状态，
        判定事件循环被不可取消的底层调用卡死，就地重启进程恢复服务。
        """

        log_dir = Path(VOLUME).joinpath("Logs")
        stale_limit = 15 * 60
        inflight_markers = (
            "等待信号量", "发起HTTP请求", "收到响应",
            "下载开始", "断点续传", "下载进度",
        )
        time.sleep(120)  # 启动初期日志可能尚未产生，先静默
        while not self.closed:
            try:
                logs = sorted(
                    log_dir.glob("xhs_*.log"),
                    key=lambda p: p.stat().st_mtime,
                )
                if logs:
                    newest = logs[-1]
                    age = time.time() - newest.stat().st_mtime
                    if age >= stale_limit:
                        # 只看最后一行有效日志：处于“已开始未结束”状态才算卡死；
                        # 若最后一行是下载成功/失败/启动横幅，说明队列闲置，不应重启。
                        tail_lines = [
                            l for l in newest.read_text(errors="ignore").splitlines()
                            if l.strip()
                        ]
                        last_line = tail_lines[-1] if tail_lines else ""
                        finished_markers = ("下载成功", "获取数据成功", "[失败]", "跳过", "日志开始", "=")
                        if (
                            any(kw in last_line for kw in inflight_markers)
                            and not any(kw in last_line for kw in finished_markers)
                        ):
                            print(
                                f"[watchdog] 检测到下载卡死（日志 {int(age/60)} 分钟未更新），重启进程",
                                flush=True,
                            )
                            time.sleep(2)
                            os.chdir(str(Path(VOLUME).parent))
                            os.execv(
                                sys.executable,
                                [sys.executable, "main.py"],
                            )
            except Exception:
                pass
            time.sleep(60)

    def wait_until_ready(self, timeout: float | None = None) -> None:
        """等待 GUI 后端线程完成初始化，以便处理接口调用。"""

        if not self.ready.wait(timeout):
            raise RuntimeError("GUI 后端初始化超时")
        if self.start_error:
            raise RuntimeError("GUI 后端初始化失败") from self.start_error

    def _thread_main(self) -> None:
        """创建后台事件循环，并在初始化完成后持续处理异步任务。"""

        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self._initialize())
        except BaseException as error:
            self.start_error = error
            self.ready.set()
            self.loop.close()
            return
        self.ready.set()
        self.loop.run_forever()
        self.loop.close()

    async def _initialize(self) -> None:
        """读取配置；用户已同意免责声明后才创建下载器运行时。"""

        self.settings = self.settings_manager.run()
        if not self.settings["disclaimer_accepted"]:
            return
        await self._start_runtime()

    async def _start_runtime(self) -> None:
        """创建下载器和任务 worker；启动时不自动创建下载任务。"""

        if self.xhs:
            return
        self.task_queue = asyncio.Queue()
        # 默认置位（不暂停）；暂停时调用 clear()，恢复时调用 set()。
        self.resume_event = asyncio.Event()
        self.resume_event.set()
        await self._create_xhs()
        self.worker = asyncio.create_task(self._worker_loop())
        await self._start_remote_server()
        asyncio.create_task(self._restore_pending())

    async def _start_remote_server(self) -> None:
        """在当前事件循环里启动远程接收链接的 HTTP 服务。

        手机/其他设备可通过 HTTP 把小红书链接推送到下载队列；
        端口由设置项 remote_port 控制，设为 0 则不启用。
        """

        if not REMOTE_RECEIVE_AVAILABLE:
            self.add_log(_("缺少 fastapi/uvicorn，远程接收链接功能不可用"), "warning")
            return
        port = int(self.settings.get("remote_port", 5560) or 0)
        if port <= 0:
            return
        try:
            app = self._build_remote_app()
            config = uvicorn.Config(app, host="0.0.0.0", port=port, log_level="warning")
            self.remote_server = uvicorn.Server(config)
            asyncio.create_task(self.remote_server.serve())
            self.add_log(_("远程接收链接服务已启动，端口 {0}").format(port), "success")
        except Exception as error:
            self.add_log(_("远程接收链接服务启动失败：{0}").format(error), "warning")

    def _log_remote(self, msg: str) -> None:
        """远程接收服务的调试日志：同时写入 GUI 日志和文件日志。"""

        self.add_log(msg, "info")
        try:
            if self.xhs:
                self.xhs.manager.logger.info(f"[远程接收] {msg}")
        except Exception:
            pass

    @staticmethod
    def _remote_form_html() -> str:
        """手机端提交链接的网页表单；用 fetch 以纯文本 POST 到 /add。"""

        return """<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="default">
<title>XHS 下载器</title>
<style>
 body{font-family:-apple-system,'PingFang SC',sans-serif;background:#f5f5f7;margin:0;padding:20px;}
 .card{max-width:560px;margin:36px auto;background:#fff;border-radius:16px;padding:24px;box-shadow:0 2px 14px rgba(0,0,0,.08);}
 h1{font-size:20px;margin:0 0 8px;}
 p.tip{color:#6e6e73;font-size:14px;margin:0 0 14px;}
 textarea{width:100%;height:120px;border:1px solid #d2d2d7;border-radius:10px;padding:12px;font-size:16px;box-sizing:border-box;resize:vertical;}
 button{width:100%;padding:14px;background:#ff2442;color:#fff;border:none;border-radius:10px;font-size:17px;margin-top:12px;cursor:pointer;}
 button:active{opacity:.85;}
 #msg{margin-top:14px;font-size:15px;min-height:22px;}
 .ok{color:#248a3d}.err{color:#d70015}
</style>
</head>
<body>
<div class="card">
 <h1>📥 XHS 下载器</h1>
 <p class="tip">粘贴小红书链接或分享文案，支持一次多条（换行分隔）。短链会自动解析。</p>
 <textarea id="links" placeholder="在此粘贴小红书链接 / 分享文案…"></textarea>
 <button onclick="send()">添加到下载队列</button>
 <div id="msg"></div>
</div>
<script>
async function send(){
 var text=document.getElementById('links').value;
 var msg=document.getElementById('msg');
 if(!text.trim()){msg.textContent='请先粘贴链接';msg.className='err';return;}
 msg.textContent='提交中…';msg.className='';
 try{
  var r=await fetch('/add',{method:'POST',headers:{'Content-Type':'text/plain;charset=utf-8'},body:text});
  var j=await r.json();
  if(j.ok){msg.textContent='✅ 已加入 '+j.added+' 个链接';msg.className='ok';document.getElementById('links').value='';}
  else{msg.textContent='❌ '+(j.error||'提交失败');msg.className='err';}
 }catch(e){msg.textContent='❌ 提交失败: '+e;msg.className='err';}
}
</script>
</body>
</html>"""

    def _build_remote_app(self):
        """构建远程接收链接的 FastAPI 应用。"""

        app = FastAPI(title="XHS-Downloader Remote", docs_url=None, redoc_url=None)

        @app.get("/")
        async def index(request: Request):
            client = request.client.host if request.client else "?"
            self._log_remote(f"收到 GET / 请求 | 来自 {client}")
            return HTMLResponse(self._remote_form_html())

        @app.get("/add")
        async def add_get(request: Request, url: str = ""):
            client = request.client.host if request.client else "?"
            self._log_remote(f"收到 GET /add 请求 | 来自 {client} | 内容: {url[:100]}")
            if not url.strip():
                self._log_remote("GET /add 缺少 url 参数，已拒绝")
                return JSONResponse({"ok": False, "error": "缺少 url 参数"}, status_code=400)
            added = await self._enqueue_links(url, "remote")
            self._log_remote(f"GET /add 处理完成 | 入队 {len(added)} 个链接")
            return JSONResponse({"ok": bool(added), "added": len(added)})

        @app.post("/add")
        async def add_post(request: Request):
            client = request.client.host if request.client else "?"
            body = (await request.body()).decode("utf-8", errors="ignore")
            self._log_remote(f"收到 POST /add 请求 | 来自 {client} | 内容: {body[:100]!r}")
            if not body.strip():
                self._log_remote("POST /add 请求体为空，已拒绝")
                return JSONResponse({"ok": False, "error": "请求体为空"}, status_code=400)
            added = await self._enqueue_links(body, "remote")
            self._log_remote(f"POST /add 处理完成 | 入队 {len(added)} 个链接")
            return JSONResponse({"ok": bool(added), "added": len(added)})

        @app.get("/status")
        async def status(request: Request):
            client = request.client.host if request.client else "?"
            self._log_remote(f"收到 GET /status 请求 | 来自 {client}")
            counts = {"pending": 0, "processing": 0, "success": 0, "failed": 0, "skipped": 0}
            for task in self.tasks.values():
                if task.state in counts:
                    counts[task.state] += 1
            return JSONResponse({"ok": True, "paused": self.paused, "tasks": counts})

        return app

    async def _create_xhs(self) -> None:
        """按当前配置创建 XHS 实例，并把核心日志导向 GUI。"""

        self.xhs = XHS(**self.settings, _print=False)
        self.xhs.print.func = GuiLogSink(self)
        self.xhs.script_task_handler = self.create_script_task
        await self.xhs.__aenter__()

    async def _close_xhs(self) -> None:
        """释放下载器的 HTTP 客户端和其他异步资源。"""

        if self.xhs:
            await self.xhs.__aexit__(None, None, None)
            self.xhs = None

    def stop(self) -> None:
        """从主线程请求后台协程停止，然后关闭事件循环线程。"""

        if not self.loop or not self.thread:
            return
        future = asyncio.run_coroutine_threadsafe(self._shutdown(), self.loop)
        with suppress(Exception):
            future.result(timeout=15)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(timeout=15)
        self.closed = True

    async def _shutdown(self) -> None:
        """停止剪贴板监听和任务 worker，再关闭下载器。"""

        if self.remote_server:
            self.remote_server.should_exit = True
            self.remote_server = None
        if self.monitor_task:
            self.monitor_task.cancel()
            with suppress(CancelledError):
                await self.monitor_task
            self.monitor_task = None
        if self.worker:
            self.worker.cancel()
            with suppress(CancelledError):
                await self.worker
            self.worker = None
        await self._close_xhs()

    def call(self, coroutine):
        """把协程提交到后台循环，并同步等待 PyWebView API 的返回值。"""

        try:
            if self.closed:
                raise RuntimeError("GUI 后端未运行")
            self.wait_until_ready(timeout=30)
            if not self.loop:
                raise RuntimeError("GUI 后端未运行")
            return asyncio.run_coroutine_threadsafe(coroutine, self.loop).result(
                timeout=30
            )
        except Exception:
            with suppress(Exception):
                coroutine.close()
            raise

    def add_log(self, message: str, level: str = "info") -> None:
        """追加一条有上限的运行日志，避免长期运行时内存无限增长。"""

        self.logs.append(
            {
                "time": now_text(),
                "level": level,
                "message": str(message),
            }
        )

    # ---- 队列持久化：进程重启/卡死恢复后自动找回未完成任务 ----
    @property
    def _pending_file(self) -> Path:
        return Path(VOLUME).joinpath("queue_pending.jsonl")

    def _persist_pending(self, url: str) -> None:
        try:
            pf = self._pending_file
            existing = set()
            if pf.exists():
                existing = {
                    ln.strip()
                    for ln in pf.read_text(errors="ignore").splitlines()
                    if ln.strip()
                }
            if url not in existing:
                with pf.open("a", encoding="utf-8") as f:
                    f.write(url + "\n")
        except Exception:
            pass

    def _unpersist_pending(self, url: str) -> None:
        try:
            pf = self._pending_file
            if not pf.exists():
                return
            lines = [
                ln
                for ln in pf.read_text(errors="ignore").splitlines()
                if ln.strip() and ln.strip() != url
            ]
            pf.write_text(
                "\n".join(lines) + ("\n" if lines else ""), encoding="utf-8"
            )
        except Exception:
            pass

    async def _restore_pending(self) -> None:
        pf = self._pending_file
        if not pf.exists():
            return
        urls = [
            ln.strip()
            for ln in pf.read_text(errors="ignore").splitlines()
            if ln.strip()
        ]
        if not urls:
            return
        self.add_log(
            f"[队列恢复] 检测到上次未完成的 {len(urls)} 个任务，自动重新入队",
            "warning",
        )
        await self._enqueue_links("\n".join(urls), "restored")

    async def _enqueue_links(
        self,
        content: str,
        source: str,
        index: list | tuple | None = None,
    ) -> list[str]:
        """提取文本中的作品链接，为每个链接建立 pending 任务并放入队列。"""

        if not self.xhs or not self.task_queue:
            return []
        links = await self.xhs.extract_links(content)
        if index:
            links = links[:1]
        ids = []
        for link in links:
            task_id = uuid4().hex
            self.tasks[task_id] = TaskState(
                task_id,
                link,
                source=source,
                index=index,
                display_text=task_display_id(link),
            )
            self.task_queue.put_nowait(task_id)
            self._persist_pending(link)
            ids.append(task_id)
        return ids

    async def create_tasks(
        self,
        content: str,
        index: list | tuple | None = None,
    ) -> list[dict[str, Any]]:
        """创建手动任务并返回本次新建的任务；完整队列由状态快照提供。"""

        ids = await self._enqueue_links(content, "manual", index)
        if not ids:
            self.add_log(_("提取小红书作品链接失败"), "warning")
        return [self.tasks[i].as_dict() for i in ids]

    async def create_script_task(
        self,
        data: dict,
        index: list | tuple | None,
    ) -> dict[str, Any] | None:
        if not self.task_queue:
            return None
        task_id = uuid4().hex
        task = TaskState(
            task_id,
            "",
            script_data=data,
            index=index,
            display_text=data.get("noteId", ""),
        )
        self.tasks[task_id] = task
        self.task_queue.put_nowait(task_id)
        return task.as_dict()

    async def _worker_loop(self) -> None:
        """串行消费任务队列；暂停期间不处理任务，任务进入 processing 后不再允许取消。"""

        while True:
            # 队列暂停时在此阻塞，直到恢复后才继续拉取新任务。
            await self.resume_event.wait()
            task_id = await self.task_queue.get()
            try:
                # 在取到任务之后、处理之前再校验暂停状态：若已暂停则在此阻塞，
                # 确保暂停期间不会处理任务。若把校验放在 get() 之前，worker 可能
                # 先通过校验再阻塞在空队列上，此时暂停并加入任务会被直接消费（竞态）。
                await self.resume_event.wait()
                task = self.tasks.get(task_id)
                if task and task.state != "cancelled":
                    await self._process_task(task)
            finally:
                self.task_queue.task_done()

    async def _process_task(self, task: TaskState) -> None:
        """执行单个作品的跳过判断、提取和下载，并更新最终状态。"""

        if task.state != "pending":
            return
        task.state = "processing"
        try:
            # extract() 通过回调返回汇总统计，GUI 不根据 URL 推断任务结果。
            statistics: dict[str, Any] = {}

            def capture_statistics(value: dict[str, Any]) -> None:
                statistics.update(value)

            if task.script_data is None:
                await self.xhs.extract(
                    task.url,
                    True,
                    index=task.index,
                    check_record=True,
                    progress_callback=self.on_file_progress,
                    task_id=task.task_id,
                    result_callback=capture_statistics,
                )
            else:
                await self.xhs.deal_script_tasks(
                    task.script_data,
                    task.index,
                    progress_callback=self.on_file_progress,
                    task_id=task.task_id,
                    result_callback=capture_statistics,
                )
            if statistics.get("success", 0):
                task.state = "success"
            elif statistics.get("skip", 0):
                task.state = "skipped"
            else:
                task.state = "failed"
                task.error = self._describe_fail_reason(
                    statistics.get("fail_reason", "")
                )
            if self.xhs.manager.download_record:
                self.history_revision += 1
        except CancelledError:
            task.state = "cancelled"
            self.cancel_task_files(task.task_id)
            raise
        except Exception as error:
            task.state = "failed"
            self.add_log(str(error), "error")
        if task.state in ("success", "failed", "skipped"):
            self._unpersist_pending(task.url)

    @staticmethod
    def _describe_fail_reason(reason: str) -> str:
        """把下载器回传的失败原因码转换为界面可读的提示文案。"""

        if reason == "link_invalid":
            return _("链接已失效（xsec_token 过期或作品已删除），请重新复制链接")
        if reason == "login_required":
            return _("该作品仅登录可见，当前 Cookie 为游客态（缺少 web_session），请改用登录态 Cookie")
        if reason == "server_degraded":
            return _("小红书服务端返回降级缓存页（SSR 超时），属瞬时故障，可稍后重试")
        if reason == "empty_page":
            return _("页面内容为空，可能是网络或请求异常，可稍后重试")
        return _("获取作品数据失败")

    def on_file_progress(self, event: dict[str, Any]) -> None:
        """接收下载器的实时文件事件，按“任务 ID + 文件名”更新进度。"""

        task_id = event.get("task_id") or "unknown"
        filename = event.get("filename") or "unknown"
        file_id = f"{task_id}:{filename}"
        item = self.files.setdefault(
            file_id,
            {
                "file_id": file_id,
                "task_id": task_id,
                "filename": filename,
            },
        )
        item.update(
            {
                "completed_bytes": event.get("completed_bytes", 0),
                "total_bytes": event.get("total_bytes"),
                "state": event.get("state", "downloading"),
            }
        )

    def cancel_task_files(self, task_id: str) -> None:
        """任务被取消或终止时，把仍在下载的文件标记为 cancelled。"""

        for item in self.files.values():
            if item.get("task_id") == task_id and item.get("state") == "downloading":
                item["state"] = "cancelled"

    async def cancel_task(self, task_id: str) -> bool:
        """只允许取消尚未开始的 pending 任务，processing 任务不会被中断。"""

        task = self.tasks.get(task_id)
        if not task or task.state != "pending":
            return False
        task.state = "cancelled"
        return True

    async def pause_queue(self) -> bool:
        """暂停任务队列；正在下载的作品会继续完成，仅停止拉取新任务。"""

        if not self.resume_event:
            return False
        self.resume_event.clear()
        self.paused = True
        self.add_log(_("已暂停任务队列，正在下载的作品完成后才会停止"), "info")
        return True

    async def resume_queue(self) -> bool:
        """恢复任务队列，继续按顺序处理待下载任务。"""

        if not self.resume_event:
            return False
        self.resume_event.set()
        self.paused = False
        self.add_log(_("已恢复任务队列"), "success")
        return True

    async def clear_finished(self) -> int:
        """移除已结束任务及其文件快照，并返回移除数量。"""

        finished = {"success", "failed", "skipped", "cancelled"}
        removed = [
            task_id for task_id, task in self.tasks.items() if task.state in finished
        ]
        for task_id in removed:
            self.tasks.pop(task_id, None)
        for file_id, item in list(self.files.items()):
            if item.get("task_id") in removed:
                self.files.pop(file_id, None)
        return len(removed)

    async def clear_pending(self) -> int:
        """一键移除所有尚未开始的待下载任务，返回移除数量。

        被移除的任务仍可能残留在异步队列中，worker 取到后会因任务已不在
        tasks 字典中而自动跳过，不会影响正在处理的任务。
        """

        removed = [
            task_id for task_id, task in self.tasks.items() if task.state == "pending"
        ]
        for task_id in removed:
            self.tasks.pop(task_id, None)
        for file_id, item in list(self.files.items()):
            if item.get("task_id") in removed:
                self.files.pop(file_id, None)
        if removed:
            self.add_log(_("已清除 {0} 个待下载任务").format(len(removed)), "info")
        return len(removed)

    async def reload_cookies(self) -> int:
        """从 settings.json 重新读取 Cookie 并热加载到下载器，无需重启。

        配合本地同步脚本使用：在本地浏览器登录后把新 Cookie 写入 settings.json，
        点“重载 Cookie”即可让下载器立即使用最新的 Cookie 池（严格轮流）。
        返回重载后的 Cookie 总数量。
        """

        if not self.xhs:
            self.add_log(_("下载器尚未初始化，无法重载 Cookie"), "warning")
            return 0
        fresh = self.settings_manager.read()
        cookie_str = fresh.get("cookie", "")
        premium_cookie_str = fresh.get("premium_cookie", "")
        # 同步内存中的设置，保持一致
        self.settings["cookie"] = cookie_str
        self.settings["premium_cookie"] = premium_cookie_str
        count, prem_count = self.xhs.manager.reload_cookies(cookie_str, premium_cookie_str)
        self.add_log(
            _("已重载 Cookie，当前普通 Cookie {0} 个，高级保底 Cookie {1} 个").format(
                count, prem_count
            ),
            "info",
        )
        return count + prem_count

    async def start_monitor(self) -> dict[str, Any]:
        """清空剪贴板后启动监听；监听创建的任务与手动任务共用同一队列。"""

        if self.monitor_task and not self.monitor_task.done():
            return self.monitor
        await asyncio.to_thread(copy, "")
        self.monitor.update(
            {
                "active": True,
                "state": "running",
                "started_at": now_text(),
                "created": 0,
            }
        )
        self.monitor_task = asyncio.create_task(self._monitor_loop())
        self.add_log(_("已启动监听剪贴板模式"), "success")
        return self.monitor

    async def stop_monitor(self) -> dict[str, Any]:
        """停止读取剪贴板，但不影响已经进入任务队列的作品继续处理。"""

        if self.monitor_task:
            self.monitor_task.cancel()
            with suppress(CancelledError):
                await self.monitor_task
            self.monitor_task = None
        self.monitor.update({"active": False, "state": "stopped"})
        self.add_log(_("已停止读取剪贴板，队列中的任务继续处理"), "info")
        return self.monitor

    async def _monitor_loop(self) -> None:
        """每秒读取一次剪贴板，只处理自上次读取后出现的新内容。"""

        clipboard_cache = ""
        while True:
            try:
                content = await asyncio.to_thread(paste)
            except Exception as error:
                self.add_log(f"{_('读取剪贴板失败')}：{error}", "warning")
                await asyncio.sleep(1)
                continue
            if content and content != clipboard_cache:
                clipboard_cache = content
                created = await self._enqueue_links(content, "monitor")
                self.monitor["created"] += len(created)
            await asyncio.sleep(1)

    async def read_clipboard(self) -> str:
        """在线程池中读取系统剪贴板，避免阻塞 asyncio 事件循环。"""

        return await asyncio.to_thread(paste)

    async def copy_task_links(self, state: str) -> int:
        """将指定任务状态下的作品链接复制到系统剪贴板。"""

        if state not in {
            "all",
            "processing",
            "pending",
            "success",
            "failed",
            "skipped",
        }:
            raise ValueError(f"Unsupported task filter: {state}")
        links = [
            task.url
            for task in self.tasks.values()
            if task.url and (state == "all" or task.state == state)
        ]
        await asyncio.to_thread(copy, "\n".join(links))
        return len(links)

    async def get_history_page(self, query: str = "", page: int = 1) -> dict[str, Any]:
        """从数据库查询指定页的作品 ID；搜索在数据库端执行而非前端过滤。"""

        enabled = self.xhs.manager.download_record if self.xhs else False
        query = str(query or "").strip()[:200]
        try:
            requested_page = max(1, int(page))
        except (TypeError, ValueError):
            requested_page = 1
        if not enabled:
            return {
                "enabled": False,
                "items": [],
                "total": 0,
                "page": 0,
                "page_size": HISTORY_PAGE_SIZE,
                "page_count": 0,
                "query": query,
            }

        recorder = self.xhs.id_recorder
        total = await recorder.count(query)
        page_count = (total + HISTORY_PAGE_SIZE - 1) // HISTORY_PAGE_SIZE
        current_page = min(requested_page, page_count) if page_count else 0
        items = await recorder.page(
            query,
            HISTORY_PAGE_SIZE,
            (current_page - 1) * HISTORY_PAGE_SIZE if current_page else 0,
        )
        return {
            "enabled": True,
            "items": items,
            "total": total,
            "page": current_page,
            "page_size": HISTORY_PAGE_SIZE,
            "page_count": page_count,
            "query": query,
        }

    async def delete_history_records(
        self,
        ids: list[str],
        query: str = "",
        page: int = 1,
    ) -> dict[str, Any]:
        """删除界面当前选中的作品 ID 记录，并返回删除后的当前查询页。"""

        if self.xhs and self.xhs.manager.download_record:
            values = list(dict.fromkeys(str(i).strip() for i in ids if str(i).strip()))
            if values:
                await self.xhs.id_recorder.delete(values)
                self.history_revision += 1
                self.add_log(_("删除下载记录成功"), "info")
        return await self.get_history_page(query, page)

    async def get_settings(self) -> dict[str, Any]:
        """返回当前配置及实际生效的保存根路径。"""

        return self._settings_payload()

    async def get_translations(self) -> dict[str, Any]:
        """从 GUI 文案模块获取当前语言的完整语言包。"""

        language = self.settings["language"]
        return {
            "language": language,
            "messages": get_ui_translations(language),
            "name_fields": list(NAME_FORMAT_FIELDS),
        }

    async def get_disclaimer(self) -> dict[str, bool]:
        """返回免责声明确认状态。"""

        return {
            "accepted": self.settings["disclaimer_accepted"],
        }

    async def accept_disclaimer(self) -> dict[str, bool]:
        """记录用户已同意免责声明，并在首次同意后启动下载器运行时。"""

        if not self.settings["disclaimer_accepted"]:
            self.settings["disclaimer_accepted"] = True
            self.settings_manager.update(self.settings)
        await self._start_runtime()
        return {"accepted": True}

    def _settings_payload(self, values: dict[str, Any] | None = None) -> dict[str, Any]:
        """整理配置给前端；命名字段始终使用 Manager 的中文字段值。"""

        payload = dict(self.settings if values is None else values)
        configured_path = str(payload.get("work_path") or "").strip()
        if values is None and self.xhs:
            manager = self.xhs.manager
            # Manager 是运行时配置的唯一归一化入口，界面回显以实际生效值为准。
            payload.update(
                {
                    "work_path": str(manager.path),
                    "folder_name": manager.folder.name,
                    "name_format": manager.name_format,
                    "chunk": manager.chunk,
                    "timeout": manager.timeout,
                    "max_retry": manager.retry,
                    "file_delay": manager.file_delay,
                    "note_interval": manager.note_interval,
                    "avg_delay": manager.avg_delay,
                    "image_format": manager.image_format,
                    "video_preference": manager.video_preference,
                    "proxy": manager.proxy,
                    "proxy_download": manager.proxy_download,
                    "impersonate": manager.impersonate,
                    "record_data": manager.record_data,
                    "folder_mode": manager.folder_mode,
                    "download_record": manager.download_record,
                    "image_download": manager.image_download,
                    "video_download": manager.video_download,
                    "album_download_mode": manager.album_download_mode,
                    "cover_download": manager.cover_download,
                    "live_download": manager.live_download,
                    "author_archive": manager.author_archive,
                    "write_mtime": manager.write_mtime,
                    "script_server": manager.script_server,
                    "note_format": manager.note_format,
                }
            )
            effective_path = manager.path
        else:
            effective_path = Path(configured_path) if configured_path else VOLUME
        payload["effective_work_path"] = str(effective_path.resolve())
        return payload

    async def save_settings(self, data: dict[str, Any]) -> dict[str, Any]:
        """保存配置并重建下载器，使 Manager 处理后的新配置立即生效。"""

        if any(task.state == "processing" for task in self.tasks.values()):
            return {"ok": False, "error": _("请等待正在处理的任务结束后再保存配置")}
        if self.monitor_task and not self.monitor_task.done():
            return {"ok": False, "error": _("请先关闭剪贴板监听再保存配置")}
        # 仅接收 Settings.default 中定义的字段，避免前端额外数据进入配置。
        updated = dict(self.settings)
        updated.update(
            {key: value for key, value in data.items() if key in Settings.default}
        )
        # 英文字段名称可能包含空格，GUI 以数组提交；旧配置字符串仍按项目格式读取。
        configured_name_format = updated.get("name_format") or ""
        fields = (
            configured_name_format
            if isinstance(configured_name_format, list)
            else configured_name_format.split()
        )
        name_fields = [normalize_name_format_field(field) for field in fields]
        updated["name_format"] = " ".join(dict.fromkeys(name_fields))
        self.settings_manager.update(updated)
        await self._close_xhs()
        self.settings = updated
        await self._create_xhs()
        self.history_revision += 1
        self.add_log(_("配置已保存，下载器已重新加载"), "success")
        return {"ok": True, "settings": self._settings_payload()}

    async def check_update(self) -> dict[str, Any]:
        """请求 GitHub 发布页并比较版本，返回成功或可展示的错误结果。"""

        if not self.xhs:
            return {"status": "error", "message": _("下载器尚未初始化")}
        try:
            async with self.xhs.html.client.stream(
                "GET",
                RELEASES,
                timeout=8,
            ) as response:
                response.raise_for_status()
                return build_update_result(str(response.url))
        except Exception as error:
            self.add_log(f"{_('检测新版本失败')}：{error}", "error")
            return {
                "status": "error",
                "message": _("无法获取最新版本，请检查网络连接后重试"),
            }

    async def open_url(self, url: str) -> bool:
        """在线程池中调用系统浏览器打开关于页允许展示的外部链接。"""

        if url not in ABOUT_URLS.values():
            return False

        return await asyncio.to_thread(open_browser, url)

    async def open_download_folder(self) -> bool:
        """打开当前配置实际生效的作品文件储存目录。"""

        if not self.xhs:
            return False

        def open_path(path: Path) -> bool:
            try:
                path.mkdir(parents=True, exist_ok=True)
                if sys.platform == "win32":
                    from os import startfile

                    startfile(str(path))
                else:
                    command = "open" if sys.platform == "darwin" else "xdg-open"
                    Popen([command, str(path)], stdout=DEVNULL, stderr=DEVNULL)
                return True
            except Exception as error:
                self.add_log(f"{_('无法打开下载文件夹')}：{error}", "error")
                return False

        return await asyncio.to_thread(open_path, self.xhs.manager.folder.resolve())

    async def snapshot(self) -> dict[str, Any]:
        """生成前端轮询所需的完整只读状态快照。"""

        all_tasks = list(self.tasks.values())
        # 统计全量任务状态，保证前端指标在任务极多时仍准确。
        task_counts = {
            "processing": 0,
            "pending": 0,
            "success": 0,
            "failed": 0,
            "skipped": 0,
            "cancelled": 0,
        }
        for task in all_tasks:
            if task.state in task_counts:
                task_counts[task.state] += 1
        # 分页返回任务：页码 0 为最新一页。同时返回分页信息供前端渲染分页控件。
        # 保持插入顺序（旧→新），前端自行反转为新→旧。
        visible = [t for t in all_tasks if t.state != "cancelled"]
        total = len(visible)
        page_size = self.SNAPSHOT_TASK_LIMIT
        total_pages = max(1, (total + page_size - 1) // page_size)
        page = min(max(0, self.queue_page), total_pages - 1)
        self.queue_page = page
        # 从最新往前按页切片：page 0 = 最近 page_size 个。
        end = total - page * page_size
        start = max(0, end - page_size)
        tasks = [task.as_dict() for task in visible[start:end]]
        history_enabled = self.xhs.manager.download_record if self.xhs else False
        result = {
            "disclaimer_accepted": self.settings["disclaimer_accepted"],
            "tasks": tasks,
            "task_counts": task_counts,
            "queue_page": page,
            "queue_total_pages": total_pages,
            "queue_total": total,
            "files": list(self.files.values()),
            "paused": self.paused,
            "history_enabled": history_enabled,
            "history_revision": self.history_revision,
            "logs": list(self.logs),
            "monitor": dict(self.monitor),
            "settings": self._settings_payload(),
            "about": {
                "version": f"{VERSION_MAJOR}.{VERSION_MINOR}",
                "release": "Beta" if VERSION_BETA else "Stable",
                "license": LICENCE,
                "repository": REPOSITORY,
                "author": "JoeanAmier",
                "links": dict(ABOUT_URLS),
            },
        }
        return result

    async def set_queue_page(self, page: int) -> int:
        """设置队列列表展示的页码，返回实际生效的页码。"""

        self.queue_page = max(0, int(page))
        return self.queue_page


class GuiApi:
    """PyWebView 暴露的同步 API，内部统一转发到后台 asyncio 循环。"""

    def __init__(self, backend: GuiBackend):
        # PyWebView 会递归暴露 js_api 的公共属性；实现对象保持私有，
        # 避免创建 JavaScript 桥接时遍历到后端内部控制对象。
        self._backend = backend
        self._window: Any | None = None

    def _bind_window(self, window: Any) -> None:
        """保存窗口对象，供目录选择对话框使用。"""

        self._window = window

    def get_state(self) -> dict[str, Any]:
        """获取一次前端状态快照。"""

        return self._backend.call(self._backend.snapshot())

    def paste_content(self) -> str:
        """读取剪贴板文本。"""

        return self._backend.call(self._backend.read_clipboard())

    def copy_task_links(self, state: str) -> int:
        """将指定任务状态下的作品链接复制到剪贴板。"""

        return self._backend.call(self._backend.copy_task_links(state))

    def open_external(self, url: str) -> bool:
        """用系统默认浏览器打开链接。

        PyWebView 窗口会拦截 window.open 新窗口请求，
        因此前端点击失败项 ID 时需通过此原生方法打开外部浏览器。
        """

        import webbrowser

        url = str(url or "")
        if url.startswith(("http://", "https://")):
            webbrowser.open(url)
            return True
        return False

    def browse_directory(self, directory: str = "") -> str:
        """打开系统目录选择器并返回用户选中的路径。"""

        if not self._window:
            raise RuntimeError("GUI 窗口尚未就绪")

        initial = Path(str(directory or ""))
        dialog_directory = str(initial) if initial.is_dir() else ""
        file_dialog = getattr(webview, "FileDialog", None)
        dialog_type = file_dialog.FOLDER if file_dialog else webview.FOLDER_DIALOG
        selected = self._window.create_file_dialog(
            dialog_type,
            directory=dialog_directory,
            allow_multiple=False,
        )
        return str(selected[0]) if selected else ""

    def create_tasks(
        self,
        content: str,
        index: list | tuple | None = None,
    ) -> list[dict[str, Any]]:
        """通过桥接创建任务。"""

        return self._backend.call(self._backend.create_tasks(content, index))

    def cancel_task(self, task_id: str) -> bool:
        """取消一个仍处于 pending 状态的任务。"""

        return self._backend.call(self._backend.cancel_task(task_id))

    def pause_queue(self) -> bool:
        """暂停任务队列，正在下载的作品会继续完成。"""

        return self._backend.call(self._backend.pause_queue())

    def resume_queue(self) -> bool:
        """恢复任务队列，继续处理待下载任务。"""

        return self._backend.call(self._backend.resume_queue())

    def clear_finished(self) -> int:
        """清理已完成、失败、跳过或取消的任务。"""

        return self._backend.call(self._backend.clear_finished())

    def clear_pending(self) -> int:
        """一键清除所有尚未开始的待下载任务。"""

        return self._backend.call(self._backend.clear_pending())

    def set_queue_page(self, page: int) -> int:
        """设置队列列表展示的页码。"""

        return self._backend.call(self._backend.set_queue_page(page))

    def reload_cookies(self) -> int:
        """从 settings.json 热重载 Cookie，无需重启。"""

        return self._backend.call(self._backend.reload_cookies())

    def start_monitor(self) -> dict[str, Any]:
        """启动剪贴板监听模式。"""

        return self._backend.call(self._backend.start_monitor())

    def stop_monitor(self) -> dict[str, Any]:
        """停止剪贴板监听，但保留已创建的队列任务。"""

        return self._backend.call(self._backend.stop_monitor())

    def get_history_page(self, query: str = "", page: int = 1) -> dict[str, Any]:
        """查询下载记录的指定页。"""

        return self._backend.call(self._backend.get_history_page(query, page))

    def delete_history_records(
        self,
        ids: list[str],
        query: str = "",
        page: int = 1,
    ) -> dict[str, Any]:
        """删除界面选中的下载记录。"""

        return self._backend.call(
            self._backend.delete_history_records(ids, query, page)
        )

    def get_settings(self) -> dict[str, Any]:
        """读取当前配置。"""

        return self._backend.call(self._backend.get_settings())

    def get_translations(self) -> dict[str, Any]:
        """读取当前语言的 GUI 文案。"""

        return self._backend.call(self._backend.get_translations())

    def get_disclaimer(self) -> dict[str, bool]:
        """读取免责声明确认状态。"""

        return self._backend.call(self._backend.get_disclaimer())

    def accept_disclaimer(self) -> dict[str, bool]:
        """确认免责声明并初始化 GUI 后端运行时。"""

        return self._backend.call(self._backend.accept_disclaimer())

    def decline_disclaimer(self) -> bool:
        """不同意免责声明时关闭 GUI 窗口。"""

        if not self._window:
            return False
        self._window.destroy()
        return True

    def save_settings(self, data: dict[str, Any]) -> dict[str, Any]:
        """保存 GUI 提交的配置。"""

        return self._backend.call(self._backend.save_settings(data))

    def check_update(self) -> dict[str, Any]:
        """检查远端版本并返回可展示的结果。"""

        return self._backend.call(self._backend.check_update())

    def open_url(self, url: str) -> bool:
        """请求系统浏览器打开关于页允许展示的外部链接。"""

        return self._backend.call(self._backend.open_url(url))

    def open_download_folder(self) -> bool:
        """请求系统文件管理器打开当前下载目录。"""

        return self._backend.call(self._backend.open_download_folder())
