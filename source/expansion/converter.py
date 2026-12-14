import logging
from json import JSONDecodeError, loads
from typing import Union

from lxml.etree import HTML

__all__ = ["Converter"]

# 使用标准 logging，避免循环导入
_logger = logging.getLogger("xhs_downloader")


class Converter:
    INITIAL_STATE = "//script/text()"
    PC_KEYS_LINK = (
        "note",
        "noteDetailMap",
        "[-1]",
        "note",
    )
    PHONE_KEYS_LINK = (
        "noteData",
        "data",
        "noteData",
    )

    def __init__(self):
        # 最近一次 run() 的失败原因码，供上层给出更精确的提示。
        # ""=未失败；"link_invalid"=页面能打开但拿不到作品数据（多为 xsec_token 失效或作品已删除）；
        # "empty_page"=页面内容为空（多为网络/请求异常）。
        self.failure_reason = ""

    def run(self, content: str) -> dict:
        self.failure_reason = ""
        if not content:
            self.failure_reason = "empty_page"
            _logger.warning("[Converter] 页面内容为空")
            return {}
        
        # 检查是否包含 __INITIAL_STATE__
        if "window.__INITIAL_STATE__" not in content:
            self.failure_reason = "link_invalid"
            _logger.warning(f"[Converter] 页面不包含 __INITIAL_STATE__ | 页面长度: {len(content)}")
            # 记录页面标题或前200字符，帮助诊断
            if "<title>" in content:
                import re
                title_match = re.search(r"<title>(.*?)</title>", content, re.IGNORECASE)
                if title_match:
                    _logger.warning(f"[Converter] 页面标题: {title_match.group(1)}")
            _logger.debug(f"[Converter] 页面前200字符: {content[:200]}")
            return {}
        
        try:
            result = self._filter_object(self._convert_object(self._extract_object(content)))
        except JSONDecodeError as error:
            # 页面数据格式变化会导致解析失败；记录异常而不是向上抛，
            # 避免被 GUI 层吞掉后表现为“无声失败”。
            self.failure_reason = "parse_error"
            _logger.error(f"[Converter] __INITIAL_STATE__ 解析失败: {error}")
            return {}
        if not result:
            self.failure_reason = "link_invalid"
            _logger.warning(f"[Converter] 提取 __INITIAL_STATE__ 后数据为空 | 页面长度: {len(content)}")
        return result

    def _extract_object(self, html: str) -> str:
        if not html:
            return ""
        html_tree = HTML(html)
        scripts = html_tree.xpath(self.INITIAL_STATE)
        return self.get_script(scripts)

    @classmethod
    def _convert_object(cls, text: str) -> dict:
        if not text:
            return {}
        cleaned = text.removeprefix("window.__INITIAL_STATE__=")
        cleaned = (
            cleaned.replace("new Map([])", "[]")
            .replace("new Set([])", "[]")
            .replace(":undefined", ":null")
        )
        return loads(cleaned, strict=False)

    @classmethod
    def _filter_object(cls, data: dict) -> dict:
        if not data:
            _logger.warning("[Converter] __INITIAL_STATE__ 解析后为空")
            return {}
        
        # 记录顶层 keys，帮助诊断
        _logger.debug(f"[Converter] __INITIAL_STATE__ 顶层keys: {list(data.keys())[:20]}")
        
        result = (
            cls.deep_get(data, cls.PHONE_KEYS_LINK)
            or cls.deep_get(data, cls.PC_KEYS_LINK)
            or {}
        )
        
        if not result:
            # 尝试查找可能的 note 相关数据
            _logger.warning(f"[Converter] 无法通过标准路径提取作品数据")
            _logger.warning(f"[Converter] PHONE_KEYS_LINK={cls.PHONE_KEYS_LINK} 提取失败")
            _logger.warning(f"[Converter] PC_KEYS_LINK={cls.PC_KEYS_LINK} 提取失败")
            # 检查是否有 note 相关的 key
            for key in data.keys():
                if 'note' in key.lower():
                    _logger.warning(f"[Converter] 发现可能的note相关key: {key}")
                    # 深入查看 note key 的结构
                    note_data = data.get(key)
                    if isinstance(note_data, dict):
                        _logger.warning(f"[Converter] '{key}' 的子keys: {list(note_data.keys())[:15]}")
                        # 尝试查找 noteDetailMap
                        if 'noteDetailMap' in note_data:
                            ndm = note_data['noteDetailMap']
                            _logger.warning(f"[Converter] noteDetailMap 类型: {type(ndm).__name__}, 长度: {len(ndm) if hasattr(ndm, '__len__') else 'N/A'}")
                            if isinstance(ndm, dict) and ndm:
                                first_key = list(ndm.keys())[0]
                                _logger.warning(f"[Converter] noteDetailMap 第一个key: {first_key}")
                                first_val = ndm[first_key]
                                if isinstance(first_val, dict):
                                    _logger.warning(f"[Converter] noteDetailMap[{first_key}] 的子keys: {list(first_val.keys())[:10]}")
        
        return result

    @classmethod
    def deep_get(cls, data: dict, keys: list | tuple, default=None):
        if not data:
            return default
        try:
            for key in keys:
                if key.startswith("[") and key.endswith("]"):
                    data = cls.safe_get(data, int(key[1:-1]))
                else:
                    data = data[key]
            return data
        except (KeyError, IndexError, ValueError, TypeError):
            return default

    @staticmethod
    def safe_get(data: Union[dict, list, tuple, set], index: int):
        if isinstance(data, dict):
            return list(data.values())[index]
        elif isinstance(data, list | tuple | set):
            return data[index]
        raise TypeError

    @staticmethod
    def get_script(scripts: list) -> str:
        scripts.reverse()
        return next(
            (
                script
                for script in scripts
                if script.startswith("window.__INITIAL_STATE__")
            ),
            "",
        )
