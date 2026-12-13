"""Task-local aiohttp timings; never log request URLs, headers or bodies."""
from contextlib import contextmanager
import asyncio
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import perf_counter
from types import SimpleNamespace

from aiohttp import TraceConfig
from aiogram.client.session.aiohttp import AiohttpSession

from utils.telegram_gate import _timing_event


_active_trace = ContextVar("telegram_http_trace", default=None)


@dataclass
class HttpTiming:
    label: str
    started: float | None = None
    headers_sent: float | None = None
    last_body_chunk: float | None = None
    response_headers: float | None = None
    response_body: float | None = None
    body_finished: float | None = None
    body_write_s: float = 0.0
    drain_s: float = 0.0
    drain_calls: int = 0
    write_trace_available: bool = False
    body_bytes: int = 0
    reused: bool = False
    phase: str = "准备请求"
    starts: dict = field(default_factory=dict)
    durations: dict = field(default_factory=dict)

    def enter(self, phase):
        self.phase = phase
        _timing_event("HTTP阶段", stage=phase, label=self.label)

    def summary(self, outcome):
        now = perf_counter()
        values = {name + "_s": f"{value:.3f}" for name, value in self.durations.items()}
        # Include unfinished connection/DNS waits when a timeout interrupts them.
        for name, started in self.starts.items():
            values[name + "_s"] = f"{self.durations.get(name, 0) + now - started:.3f}"
        if self.started is not None:
            for name in ("pool_wait", "dns", "connect"):
                values.setdefault(name + "_s", "0.000")
        if self.headers_sent is not None and self.last_body_chunk is not None:
            values['body_emit_s'] = f"{self.last_body_chunk - self.headers_sent:.3f}"
        if self.last_body_chunk is not None and self.response_headers is not None:
            values['after_body_to_headers_s'] = f"{max(0, self.response_headers - self.last_body_chunk):.3f}"
        if self.response_headers is not None and self.response_body is not None:
            values['response_read_s'] = f"{self.response_body - self.response_headers:.3f}"
        if self.write_trace_available:
            values.update(body_write_s=f"{self.body_write_s:.3f}",
                          drain_s=f"{self.drain_s:.3f}", drain_calls=self.drain_calls,
                          body_finished=self.body_finished is not None)
            if self.body_finished is not None and self.response_headers is not None:
                values['response_wait_s'] = f"{max(0, self.response_headers - self.body_finished):.3f}"
        _timing_event("HTTP汇总", stage="HTTP请求", label=self.label, outcome=outcome,
                      phase=self.phase, trace_available=self.started is not None,
                      write_trace_available=self.write_trace_available,
                      elapsed_s=f"{now - self.started:.3f}" if self.started is not None else "unavailable",
                      reused_connection=self.reused, body_bytes=self.body_bytes, **values)


def create_trace_config():
    config = TraceConfig(trace_config_ctx_factory=lambda **kwargs: SimpleNamespace(timing=_active_trace.get()))

    async def start(session, ctx, params):
        if ctx.timing is not None:
            ctx.timing.started = perf_counter()
            ctx.timing.enter("HTTP请求开始")

    config.on_request_start.append(start)

    def pair(name, begin_signal, end_signal, phase):
        async def begin(session, ctx, params):
            if ctx.timing is not None:
                ctx.timing.starts[name] = perf_counter()
                ctx.timing.enter(phase)

        async def end(session, ctx, params):
            if ctx.timing is not None:
                started = ctx.timing.starts.pop(name, None)
                if started is not None:
                    ctx.timing.durations[name] = ctx.timing.durations.get(name, 0) + perf_counter() - started

        begin_signal.append(begin)
        end_signal.append(end)

    pair('pool_wait', config.on_connection_queued_start, config.on_connection_queued_end, '连接池等待')
    pair('dns', config.on_dns_resolvehost_start, config.on_dns_resolvehost_end, 'DNS解析')
    pair('connect', config.on_connection_create_start, config.on_connection_create_end, '建连')

    async def reused(session, ctx, params):
        if ctx.timing is not None:
            ctx.timing.reused = True

    async def headers(session, ctx, params):
        if ctx.timing is not None:
            ctx.timing.headers_sent = perf_counter()
            ctx.timing.enter('发送请求体')

    async def chunk(session, ctx, params):
        if ctx.timing is not None:
            ctx.timing.last_body_chunk = perf_counter()
            ctx.timing.body_bytes += len(params.chunk)

    async def response(session, ctx, params):
        if ctx.timing is not None:
            ctx.timing.response_headers = perf_counter()
            ctx.timing.enter('读取响应体')

    async def body(session, ctx, params):
        if ctx.timing is not None:
            ctx.timing.response_body = perf_counter()

    config.on_connection_reuseconn.append(reused)
    config.on_request_headers_sent.append(headers)
    config.on_request_chunk_sent.append(chunk)
    config.on_request_end.append(response)
    config.on_response_chunk_received.append(body)
    config.freeze()
    return config


def timed_request_class(base):
    """Wrap only this ClientSession's request class, never aiohttp globally.

    aiohttp's trace chunk signal fires before writing. Measuring the actual
    request writer and its drain calls separates backpressure from response wait.
    """
    if getattr(base, '_telegram_write_timing', False):
        return base

    class TimedRequest(base):
        _telegram_write_timing = True

        async def write_bytes(self, writer, conn, *args, **kwargs):
            # aiohttp versions may add arguments to this internal method.
            # Preserve the installed base class's calling convention verbatim.
            timing = _active_trace.get()
            if timing is None:
                return await super().write_bytes(writer, conn, *args, **kwargs)
            started = perf_counter()
            original_drain = writer.drain

            async def measured_drain(*args, **kwargs):
                since = perf_counter()
                timing.drain_calls += 1
                try:
                    return await original_drain(*args, **kwargs)
                finally:
                    timing.drain_s += perf_counter() - since

            writer.drain = measured_drain
            timing.write_trace_available = True
            try:
                return await super().write_bytes(writer, conn, *args, **kwargs)
            finally:
                writer.drain = original_drain
                timing.body_write_s += perf_counter() - started
                if getattr(writer, '_eof', False):
                    timing.body_finished = perf_counter()
                    if timing.response_headers is None:
                        timing.enter('等待响应头')

    return TimedRequest


async def install_http_trace(bot_session):
    if not isinstance(bot_session, AiohttpSession):
        return False
    session = await bot_session.create_session()
    # aiogram has no request_class constructor option. This instance-scoped hook
    # preserves any existing custom request class and is covered by real uploads.
    session._request_class = timed_request_class(session._request_class)
    # Use the existing connector, proxy, TLS and connection pool. Reinstall only
    # if aiogram creates a new ClientSession after close/proxy reconfiguration.
    if not any(getattr(trace, '_telegram_timing', False) for trace in session.trace_configs):
        trace = create_trace_config()
        trace._telegram_timing = True
        session.trace_configs.append(trace)
    return True


@contextmanager
def capture_http_timing(label):
    timing = HttpTiming(label)
    token = _active_trace.set(timing)
    outcome = '失败'
    try:
        yield timing
        outcome = '成功'
    except asyncio.CancelledError:
        outcome = '取消'
        raise
    finally:
        try:
            timing.summary(outcome)
        finally:
            _active_trace.reset(token)
