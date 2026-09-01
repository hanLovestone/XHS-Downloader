from typing import TYPE_CHECKING

from curl_cffi.requests.exceptions import RequestException

from ..module import ERROR, logging, sleep_time
from ..translation import _

if TYPE_CHECKING:
    from ..module import Manager

__all__ = ["Html"]


class Html:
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
        **kwargs,
    ) -> str:
        if not url.startswith("http"):
            url = f"https://{url}"
        headers = self.manager.get_headers(url)
        # 本请求内部记录上一次尝试使用的 Cookie，仅用于本请求重试时排除。
        # 使用局部变量而非实例属性，避免并发请求互相覆盖排除目标，
        # 导致重试误用其他请求的 Cookie 或重复使用已失败的 Cookie。
        last_tried: str | None = None
        for _attempt in range(self.retry + 1):
            # 显式传入的 Cookie 优先且固定；否则从 Cookie 池轮流选取，
            # 并避开本请求上一次尝试失败的那个 Cookie。
            use_cookie = (
                cookie if cookie else self.manager.pick_cookie(exclude=last_tried)
            )
            if use_cookie:
                # 通过 header 精确指定 Cookie，避免与会话 cookie jar 合并冲突。
                headers["cookie"] = use_cookie
            try:
                response = await self.__request_url_get(
                    url,
                    headers,
                    proxy=proxy,
                    **kwargs,
                )
                await sleep_time()
                response.raise_for_status()
                return response.text if content else str(response.url)
            except RequestException as error:
                # 记住本次失败的 Cookie，仅供本请求下一次重试排除。
                last_tried = use_cookie
                logging(
                    self.print,
                    _("网络异常，{0} 请求失败: {1}").format(url, repr(error)),
                    ERROR,
                )
        return ""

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
        return await self.client.get(
            url,
            headers=headers,
            proxy=self.proxy if proxy is None else proxy,
            **kwargs,
        )
