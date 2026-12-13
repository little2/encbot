"""Visible storyboard diagnostics without changing application-wide logging."""
import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
import logging
from time import perf_counter


_file_unique_id = ContextVar("storyboard_file_unique_id", default="-")
_logger = logging.getLogger("storyboard")
if not _logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    _logger.addHandler(handler)
_logger.setLevel(logging.INFO)
_logger.propagate = False


def get_logger(name):
    return logging.getLogger("storyboard." + name)


def log_telegram_timing(event, **details):
    extra = " ".join(f"{key}={value}" for key, value in details.items())
    # Nested HTTP/gate failures describe the same attempt several times.
    # The enclosing upload stage reports the final result at INFO.
    important = event == "重试"
    _logger.log(logging.INFO if important else logging.DEBUG,
                "[STORYBOARD] 发送明细 %s file_unique_id=%s %s", event, _file_unique_id.get(), extra)


@contextmanager
def stage_timer(stage, *, file_unique_id=None, **details):
    token = _file_unique_id.set(file_unique_id) if file_unique_id is not None else None
    uid = _file_unique_id.get()
    extra = " ".join(f"{key}={value}" for key, value in details.items())
    started = perf_counter()
    outcome = "失败"
    level = logging.INFO if stage in {"等待投稿分镜", "上传投稿预览"} else logging.DEBUG
    _logger.debug("[STORYBOARD] 开始 stage=%s file_unique_id=%s %s", stage, uid, extra)
    try:
        yield
        outcome = "成功"
    except asyncio.CancelledError:
        outcome = "取消"
        raise
    finally:
        # A failed fast extraction may recover through the full-probe fallback.
        # Keep these internal attempts at DEBUG, including failures/cancellation.
        _logger.log(level,
                     "[STORYBOARD] 完成 stage=%s file_unique_id=%s elapsed_s=%.3f outcome=%s %s",
                     stage, uid, perf_counter() - started, outcome, extra)
        if token is not None:
            _file_unique_id.reset(token)
