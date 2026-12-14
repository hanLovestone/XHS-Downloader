"""
XHS-Downloader 日志模块
将下载过程中的关键信息写入日志文件，便于排查问题。
"""

import logging
import sys
from datetime import datetime
from pathlib import Path

__all__ = ["setup_logger", "get_logger"]

_LOGGER_NAME = "xhs_downloader"
_logger: logging.Logger | None = None


def setup_logger(log_dir: Path | str, level: int = logging.DEBUG) -> logging.Logger:
    """初始化日志记录器，写入文件 + 控制台输出。"""
    global _logger
    if _logger is not None:
        return _logger

    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"xhs_{datetime.now().strftime('%Y%m%d')}.log"

    _logger = logging.getLogger(_LOGGER_NAME)
    _logger.setLevel(level)
    _logger.handlers.clear()

    # 文件 handler（详细日志）
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    ))
    _logger.addHandler(fh)

    # 控制台 handler（仅 WARNING 以上，避免干扰 TUI）
    if not sys.stdin or not sys.stdin.isatty():
        ch = logging.StreamHandler()
        ch.setLevel(logging.WARNING)
        ch.setFormatter(logging.Formatter("%(levelname)s: %(message)s"))
        _logger.addHandler(ch)

    _logger.info("=" * 60)
    _logger.info("XHS-Downloader 日志开始")
    _logger.info("=" * 60)
    return _logger


def get_logger() -> logging.Logger:
    """获取已初始化的日志记录器，未初始化则返回空操作的 logger。"""
    global _logger
    if _logger is None:
        _logger = logging.getLogger(_LOGGER_NAME)
        _logger.addHandler(logging.NullHandler())
    return _logger
