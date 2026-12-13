import asyncio
from types import SimpleNamespace
import unittest
from time import perf_counter
from unittest.mock import patch

from aiohttp import web
from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.types import BufferedInputFile

from utils.telegram_gate import capture_telegram_timing, TelegramGate, TelegramRateLimitMiddleware
from utils.telegram_http_timing import capture_http_timing, install_http_trace, create_trace_config, timed_request_class


class HttpTimingTests(unittest.IsolatedAsyncioTestCase):
    async def test_extra_writer_arguments_are_forwarded_with_and_without_tracing(self):
        calls = []

        async def drain():
            pass

        class BaseRequest:
            async def write_bytes(self, writer, conn, content_length=None, *, extra=None):
                calls.append((writer, conn, content_length, extra))
                await writer.drain()
                writer._eof = True
                return 'sent'

        request = timed_request_class(BaseRequest)()
        writer = SimpleNamespace(drain=drain, _eof=False)
        conn = object()
        self.assertEqual(await request.write_bytes(writer, conn, 123, extra='untraced'), 'sent')
        with capture_http_timing('SendPhoto') as timing:
            self.assertEqual(await request.write_bytes(writer, conn, 456, extra='traced'), 'sent')
            self.assertTrue(timing.write_trace_available)
        self.assertEqual(calls, [(writer, conn, 123, 'untraced'), (writer, conn, 456, 'traced')])
        self.assertIs(writer.drain, drain)

    async def test_writer_failure_and_cancellation_restore_drain_and_preserve_exception(self):
        async def drain():
            pass

        for error in (RuntimeError('write failed'), asyncio.CancelledError()):
            with self.subTest(error=type(error).__name__):
                class BaseRequest:
                    async def write_bytes(self, writer, conn, content_length):
                        await writer.drain()
                        raise error

                writer = SimpleNamespace(drain=drain, _eof=False)
                with self.assertRaises(type(error)) as raised:
                    with capture_http_timing('SendPhoto'):
                        await timed_request_class(BaseRequest)().write_bytes(writer, None, 123)
                self.assertIs(raised.exception, error)
                self.assertIs(writer.drain, drain)

    async def test_writer_drain_is_measured_and_restored(self):
        async def drain():
            await asyncio.sleep(0.01)

        class BaseRequest:
            async def write_bytes(self, writer, conn):
                await writer.drain()
                writer._eof = True

        writer = SimpleNamespace(drain=drain, _eof=False)
        events = []
        with capture_telegram_timing(lambda event, **details: events.append((event, details))):
            with capture_http_timing('SendPhoto') as timing:
                await timed_request_class(BaseRequest)().write_bytes(writer, None)
                timing.response_headers = perf_counter()
        self.assertIs(writer.drain, drain)
        details = events[-1][1]
        self.assertTrue(details['write_trace_available'])
        self.assertTrue(details['body_finished'])
        self.assertEqual(details['drain_calls'], 1)
        self.assertGreaterEqual(float(details['drain_s']), 0.005)
        self.assertGreaterEqual(float(details['body_write_s']), float(details['drain_s']))

    async def test_phase_durations_and_nested_dns_are_reported_separately(self):
        config = create_trace_config()
        events = []
        clock = [0.0]
        params = SimpleNamespace(chunk=b'body')
        with capture_telegram_timing(lambda event, **details: events.append((event, details))), \
                patch('utils.telegram_http_timing.perf_counter', side_effect=lambda: clock[0]):
            with capture_http_timing('SendPhoto'):
                ctx = config.trace_config_ctx()
                for at, signal in (
                    (0, config.on_request_start),
                    (1, config.on_connection_queued_start),
                    (2, config.on_connection_queued_end),
                    (2, config.on_connection_create_start),
                    (3, config.on_dns_resolvehost_start),
                    (4, config.on_dns_resolvehost_end),
                    (5, config.on_connection_create_end),
                    (5, config.on_request_headers_sent),
                    (6, config.on_request_chunk_sent),
                    (9, config.on_request_end),
                    (9.5, config.on_response_chunk_received),
                ):
                    clock[0] = at
                    await signal.send(None, ctx, params)
        details = events[-1][1]
        self.assertEqual(details['pool_wait_s'], '1.000')
        self.assertEqual(details['dns_s'], '1.000')
        self.assertEqual(details['connect_s'], '3.000')
        self.assertEqual(details['body_emit_s'], '1.000')
        self.assertEqual(details['after_body_to_headers_s'], '3.000')
        self.assertEqual(details['response_read_s'], '0.500')

    async def test_real_multipart_request_reuse_and_untraced_request(self):
        async def respond(request):
            await request.read()
            return web.json_response({'ok': True, 'result': {
                'message_id': 1, 'date': 1700000000, 'chat': {'id': 7, 'type': 'private'},
            }})

        app = web.Application()
        app.router.add_post('/{tail:.*}', respond)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        site = web.TCPSite(runner, '127.0.0.1', 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        session = AiohttpSession(api=TelegramAPIServer.from_base(f'http://127.0.0.1:{port}'))
        bot = Bot('123456:SECRET_TOKEN', session=session)
        self.addAsyncCleanup(bot.session.close)
        session.middleware(TelegramRateLimitMiddleware(TelegramGate(
            send_min_interval=0, global_min_interval=0,
        )))
        events = []
        with capture_telegram_timing(lambda event, **details: events.append((event, details))):
            await bot.send_photo(7, BufferedInputFile(b'photo bytes', filename='frame.jpg'))
            await bot.send_photo(7, BufferedInputFile(b'photo bytes', filename='frame.jpg'))
        summaries = [details for event, details in events if event == 'HTTP汇总']
        self.assertEqual(len(summaries), 2)
        self.assertFalse(summaries[0]['reused_connection'])
        self.assertTrue(summaries[1]['reused_connection'])
        for details in summaries:
            self.assertTrue(details['trace_available'])
            self.assertEqual(details['outcome'], '成功')
            self.assertTrue(details['write_trace_available'])
            self.assertTrue(details['body_finished'])
            self.assertIn('response_wait_s', details)
            self.assertGreater(details['body_bytes'], len(b'photo bytes'))
            for key in ('pool_wait_s', 'dns_s', 'connect_s', 'body_emit_s',
                        'after_body_to_headers_s', 'response_read_s'):
                self.assertGreaterEqual(float(details[key]), 0)
        self.assertNotIn('SECRET_TOKEN', str(events))
        count = len(events)
        await bot.send_photo(7, BufferedInputFile(b'other', filename='frame.jpg'))
        self.assertEqual(len(events), count)
        client = await session.create_session()
        await install_http_trace(session)
        self.assertEqual(sum(getattr(trace, '_telegram_timing', False) for trace in client.trace_configs), 1)

    async def test_cancellation_emits_partial_timing_and_preserves_exception(self):
        events = []
        with capture_telegram_timing(lambda event, **details: events.append((event, details))):
            with self.assertRaises(asyncio.CancelledError):
                with capture_http_timing('SendPhoto') as timing:
                    timing.started = perf_counter()
                    timing.starts['connect'] = perf_counter()
                    timing.phase = '建连'
                    raise asyncio.CancelledError()
        details = events[-1][1]
        self.assertEqual(details['outcome'], '取消')
        self.assertEqual(details['phase'], '建连')
        self.assertGreaterEqual(float(details['connect_s']), 0)

    async def test_unknown_session_reports_unavailable_without_changing_it(self):
        self.assertFalse(await install_http_trace(SimpleNamespace()))
