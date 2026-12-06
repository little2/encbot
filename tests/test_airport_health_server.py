import __future__
import ast
import asyncio
import errno
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch


class AirportHealthServerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        nodes = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in {"_start_health_server", "main"}]
        self.runner = SimpleNamespace(setup=AsyncMock(), cleanup=AsyncMock())
        self.site = SimpleNamespace(start=AsyncMock())
        self.web = SimpleNamespace(
            Application=Mock(), AppRunner=Mock(return_value=self.runner),
            TCPSite=Mock(return_value=self.site),
        )
        self.ns = dict(os=os, errno=errno, web=self.web, asyncio=asyncio)
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec",
                     flags=__future__.annotations.compiler_flag), self.ns)

    async def test_default_port_falls_back_after_address_in_use(self):
        self.site.start.side_effect = [OSError(errno.EADDRINUSE, "in use"), None]
        with patch.dict(os.environ, {}, clear=True):
            runner, address = await self.ns["_start_health_server"]()
        self.assertIs(runner, self.runner)
        self.assertEqual(address, "http://0.0.0.0:10001")
        self.assertEqual([call.kwargs["port"] for call in self.web.TCPSite.call_args_list], [10000, 10001])
        self.runner.cleanup.assert_not_awaited()

    async def test_explicit_port_failure_cleans_runner_and_raises(self):
        self.site.start.side_effect = OSError(errno.EADDRINUSE, "in use")
        with patch.dict(os.environ, {"PORT": "8080"}, clear=True):
            with self.assertRaises(OSError):
                await self.ns["_start_health_server"]()
        self.runner.cleanup.assert_awaited_once()
        self.web.TCPSite.assert_called_once_with(self.runner, host="0.0.0.0", port=8080)

    async def test_all_default_ports_in_use_cleans_runner(self):
        self.site.start.side_effect = OSError(errno.EADDRINUSE, "in use")
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "找不到可用"):
                await self.ns["_start_health_server"]()
        self.assertEqual(self.site.start.await_count, 10)
        self.runner.cleanup.assert_awaited_once()

    def prepare_main(self):
        async def worker(*args):
            await asyncio.Event().wait()

        self.bot = SimpleNamespace(
            get_me=AsyncMock(return_value=SimpleNamespace(username="airport_bot")),
            set_my_commands=AsyncMock(), session=SimpleNamespace(close=AsyncMock()),
        )
        self.ns.update(
            bot=self.bot, SEND_BOT_CACHE=SimpleNamespace(cleanup_worker=worker, close=AsyncMock()),
            _start_health_server=AsyncMock(return_value=(self.runner, "http://0.0.0.0:10000")),
            database_stores=SimpleNamespace(backend="sqlite", close=AsyncMock()),
            _configure_terminal_channel=AsyncMock(), _initialize_database=AsyncMock(),
            say_hello_to_x_man=AsyncMock(), MEDIA_WORKER_COUNT=1,
            _media_worker=worker, _media_forward_worker=worker, _daily_maintenance_worker=worker,
            _daily_hot_worker=worker, BACKUP_BOT_TOKEN="", BotCommand=Mock(),
            BotCommandScopeAllPrivateChats=Mock(), _prepare_airport_groups=AsyncMock(),
            reload_config=AsyncMock(), dp=SimpleNamespace(start_polling=AsyncMock()),
            ENCODED_SEND_TASKS=set(), PENDING_THUMBNAIL_TASKS={},
        )
        async def retry(label, callback):
            return await callback()
        self.ns["_telegram_call_with_retry"] = retry

    async def test_early_startup_failure_cleans_health_server(self):
        self.prepare_main()
        self.bot.get_me.side_effect = RuntimeError("unavailable")
        await self.ns["main"]()
        self.runner.cleanup.assert_awaited_once()
        self.bot.session.close.assert_awaited_once()
        self.ns["dp"].start_polling.assert_not_awaited()

    async def test_normal_polling_exit_cleans_health_server(self):
        self.prepare_main()
        with patch.dict(os.environ, {"USERBOT_ENABLED": "false", "VIDEO_BOT_ENABLED": "false"}):
            await self.ns["main"]()
        self.ns["dp"].start_polling.assert_awaited_once_with(self.bot)
        self.runner.cleanup.assert_awaited_once()

    async def test_bot_session_cleanup_failure_still_cleans_health_server(self):
        self.prepare_main()
        self.bot.get_me.side_effect = RuntimeError("unavailable")
        self.bot.session.close.side_effect = RuntimeError("close failed")
        with self.assertRaisesRegex(RuntimeError, "close failed"):
            await self.ns["main"]()
        self.runner.cleanup.assert_awaited_once()
