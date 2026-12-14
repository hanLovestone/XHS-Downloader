from asyncio import TimeoutError, wait_for
from re import compile
from typing import TYPE_CHECKING

from curl_cffi.requests.exceptions import RequestException

from ..module import ERROR, get_logger, logging, sleep_time
from ..translation import _

if TYPE_CHECKING:
    from ..module import Manager

__all__ = ["Html"]


class Html:
    # 作品数据请求的看门狗超时(秒)：请求超过此时长仍未返回则判定挂起并中断重试，
    # 避免网络卡顿时 await 永久阻塞导致整个下载器卡死。
    REQUEST_TIMEOUT = 30
    # 小红书前端网关 SSR 超时(实测约 5 秒)后会返回降级缓存页，响应头带 x-fe-status，
    # 页面内容与目标作品完全无关(实测是一个 6930 字节的其它页面)。
    # 这属于瞬时故障，必须重试，不能当成“链接已失效”把作品判死。
    TRANSIENT_FE_STATUS = frozenset({"fallback-cache"})
    # 作品对当前身份不可见时，小红书会 302 跳到 /404 并在 query 里带上 error_code，
    # 例如 error_code=300031 “当前笔记暂时无法浏览”，常见于游客态 Cookie(缺 web_session)
    # 访问仅登录可见的作品；这不是 xsec_token 过期，也不是作品被删除。
    ERROR_CODE_PATTERN = compile(r"[?&]error_code=(\d+)")

    def __init__(
        self,
        manager: "Manager",
    ):
        self.manager = manager
        self.print = manager.print
        self.retry = manager.retry
        self.client = manager.request_client
        self.timeout = manager.timeout
        self.proxy = manager.proxy
        self.impersonate = manager.impersonate

    async def request_url(
        self,
        url: str,
        content=True,
        cookie: str | None = None,
        proxy: str | None = None,
        premium: bool = False,
        meta: dict | None = None,
        **kwargs,
    ) -> str:
        """请求 URL 并返回页面文本(content=False 时返回最终 URL)。

        meta: 调用方传入的字典，用于回传本次响应的元信息(final_url、status_code、
        fe_status、error_code、redirected_404)。必须是调用方的局部字典而不是实例属性，
        避免并发请求互相覆盖。上层据此区分“需要登录态”和“链接真的失效”。
        """

        if not url.startswith("http"):
            url = f"https://{url}"
        headers = self.manager.get_headers(url)
        # 本请求内部记录上一次尝试使用的 Cookie，仅用于本请求重试时排除。
        # 使用局部变量而非实例属性，避免并发请求互相覆盖排除目标，
        # 导致重试误用其他请求的 Cookie 或重复使用已失败的 Cookie。
        last_tried: str | None = None
        for _attempt in range(self.retry + 1):
            # 显式传入的 Cookie 优先且固定；否则从对应 Cookie 池轮流挑选，
            # 并避开本请求上一次尝试失败的那个 Cookie。
            use_cookie = (
                cookie
                if cookie
                else self.manager.pick_cookie(exclude=last_tried, premium=premium)
            )
            if use_cookie:
                # 通过 header 精确指定 Cookie，避免与会话 cookie jar 合并冲突。
                headers["cookie"] = use_cookie
                cookie_count = (
                    self.manager.premium_cookie_count
                    if premium
                    else self.manager.cookie_count
                )
                if cookie_count > 1:
                    tag = "高级Cookie" if premium else "普通Cookie"
                    self.manager.logger.debug(
                        f"[{tag}] 使用第 {self.__cookie_index(use_cookie, premium=premium)} 个 Cookie | {url[:60]}"
                    )
            try:
                response = await self.__request_url_get(
                    url,
                    headers,
                    proxy=proxy,
                    **kwargs,
                )
                await sleep_time(self.manager.avg_delay)
                response.raise_for_status()
                text = response.text
                final_url = str(response.url)
                fe_status = (response.headers.get("x-fe-status") or "").strip().lower()
                if meta is not None:
                    code_match = self.ERROR_CODE_PATTERN.search(final_url)
                    meta.update(
                        {
                            "final_url": final_url,
                            "status_code": response.status_code,
                            "fe_status": fe_status,
                            "error_code": code_match.group(1) if code_match else "",
                            "redirected_404": "/404" in final_url,
                        }
                    )
                # 降级缓存页与目标作品无关，换一次 Cookie 重试；重试次数用尽才放弃。
                if (
                    fe_status in self.TRANSIENT_FE_STATUS
                    and "window.__INITIAL_STATE__" not in text
                ):
                    if _attempt < self.retry:
                        last_tried = use_cookie
                        self.manager.logger.warning(
                            f"[HTTP降级] {url[:80]} | x-fe-status={fe_status} | "
                            f"返回的是服务端降级缓存页(长度 {len(text)})而非作品页，"
                            f"判定为瞬时故障并重试({_attempt + 1}/{self.retry + 1})"
                        )
                        continue
                    # 重试用尽仍是降级页：把页面原样交回上层，由 meta.fe_status 定性，
                    # 避免退化成“页面内容为空”这种无法排查的提示。
                    self.manager.logger.warning(
                        f"[HTTP降级] {url[:80]} | x-fe-status={fe_status} | "
                        f"重试 {self.retry + 1} 次后仍拿到降级缓存页，放弃本次请求"
                    )
                self.manager.logger.debug(f"[HTTP成功] {url[:80]} | 状态码: {response.status_code}")
                return text if content else final_url
            except (RequestException, TimeoutError) as error:
                # 记住本次失败的 Cookie，仅供本请求下一次重试排除。
                last_tried = use_cookie
                logging(
                    self.print,
                    _("网络异常，{0} 请求失败: {1}").format(url, repr(error)),
                    ERROR,
                )
                self.manager.logger.error(f"[HTTP失败] {url[:80]} | 错误: {repr(error)}")
        return ""

    def __cookie_index(self, cookie: str, premium: bool = False) -> int:
        """返回当前 Cookie 在对应池中的序号（从 1 开始），仅用于日志。"""

        pool = self.manager.premium_cookies if premium else self.manager.cookies
        try:
            return pool.index(cookie) + 1
        except ValueError:
            return 0

    @staticmethod
    def format_url(url: str) -> str:
        return bytes(url, "utf-8").decode("unicode_escape")

    async def __request_url_get(
        self,
        url: str,
        headers: dict,
        proxy: str | None = None,
        **kwargs,
    ):
        # 用 wait_for 加看门狗超时，防止请求挂起导致永久卡死；
        # 超时抛出 TimeoutError，由上层重试循环捕获并换 Cookie 重试。
        return await wait_for(
            self.client.get(
                url,
                headers=headers,
                proxy=self.proxy if proxy is None else proxy,
                **kwargs,
            ),
            timeout=self.REQUEST_TIMEOUT,
        )
