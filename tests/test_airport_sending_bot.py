import ast
import asyncio
import __future__
import secrets
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock
from utils.airport_recovery_log import RecoveryLog


class SendingBotTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body
                        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_send_all_media")
        self.bot = SimpleNamespace(token="test-token", get_me=AsyncMock(
            return_value=SimpleNamespace(username="sendingbot")))
        self.client = SimpleNamespace(
            is_connected=Mock(return_value=True),
            is_user_authorized=AsyncMock(return_value=True),
            get_entity=AsyncMock(return_value=SimpleNamespace(deleted=False, restricted=False)),
        )
        self.send = AsyncMock(return_value=(["sent"], []))
        self.conn = SimpleNamespace(execute=AsyncMock())

        @asynccontextmanager
        async def transaction(**kwargs):
            yield self.conn

        self.transaction = Mock(side_effect=transaction)
        self.ns = dict(Bot=object, Message=object, Any=object, asyncio=asyncio, RecoveryLog=RecoveryLog,
                       bot=self.bot, BOT_NAME="", active_userbot=SimpleNamespace(client=self.client),
                       database_stores=SimpleNamespace(_database=SimpleNamespace(transaction=self.transaction)),
                       app_now=lambda: SimpleNamespace(timestamp=lambda: 1234567890),
                       _telegram_call_with_retry=AsyncMock(),
                       _send_all_media_with_bot=self.send)
        error_class = next(node for node in tree.body
                           if isinstance(node, ast.ClassDef) and node.name == "SendingBotUnavailableError")
        exec(compile(ast.Module(body=[error_class], type_ignores=[]), str(source), "exec"), self.ns)
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), self.ns)

    async def deliver(self):
        return await self.ns["_send_all_media"](None, {}, receiver_id=123)

    async def test_get_me_preserves_original_authentication_error(self):
        error = RuntimeError("Unauthorized")
        self.bot.get_me.side_effect = error
        with self.assertRaises(RuntimeError) as raised:
            await self.deliver()
        self.assertIs(raised.exception, error)
        self.client.get_entity.assert_not_awaited()
        self.send.assert_not_awaited()

    async def test_unavailable_bot_stops_media_delivery(self):
        for flag in ("deleted", "restricted"):
            with self.subTest(flag=flag):
                self.conn.execute.reset_mock()
                self.transaction.reset_mock()
                self.client.get_entity.return_value = SimpleNamespace(**{flag: True})
                with self.assertRaisesRegex(self.ns["SendingBotUnavailableError"], "机器人不可用"):
                    await self.deliver()
                self.send.assert_not_awaited()
                self.transaction.assert_called_once_with(write=True)
                self.conn.execute.assert_awaited_once()
                query, timestamp, token = self.conn.execute.await_args.args
                self.assertIn("UPDATE managed_bots SET bot_status = 'frozen', updated_at = $1", query)
                self.assertIn("WHERE bot_token = $2", query)
                self.assertEqual((timestamp, token), (1234567890, self.bot.token))

    async def test_optional_userbot_unavailable_still_sends(self):
        for mode in ("disabled", "disconnected", "unauthorized"):
            with self.subTest(mode=mode):
                self.ns["active_userbot"] = None if mode == "disabled" else SimpleNamespace(client=self.client)
                self.client.is_connected.return_value = mode != "disconnected"
                self.client.is_user_authorized.return_value = mode != "unauthorized"
                self.assertEqual(await self.deliver(), (["sent"], [], "sendingbot"))
                self.client.get_entity.assert_not_awaited()

    async def test_lookup_failure_still_sends(self):
        self.client.get_entity.side_effect = ConnectionError("offline")
        self.assertEqual(await self.deliver(), (["sent"], [], "sendingbot"))
        self.send.assert_awaited_once()
        self.transaction.assert_not_called()

    async def test_lookup_timeout_cancels_query_and_still_sends(self):
        cancelled = asyncio.Event()

        async def stalled_lookup(*args):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        async def short_timeout(coroutine, timeout):
            self.assertEqual(timeout, 10)
            return await asyncio.wait_for(coroutine, timeout=0.01)

        self.client.get_entity.side_effect = stalled_lookup
        self.ns["asyncio"] = SimpleNamespace(wait_for=short_timeout)
        self.assertEqual(await self.deliver(), (["sent"], [], "sendingbot"))
        self.assertTrue(cancelled.is_set())
        self.send.assert_awaited_once()
        self.transaction.assert_not_called()

    async def test_healthy_bot_sends_after_lookup(self):
        self.assertEqual(await self.deliver(), (["sent"], [], "sendingbot"))
        self.client.get_entity.assert_awaited_once_with("@sendingbot")
        self.send.assert_awaited_once_with(None, {}, 123, self.bot)
        self.transaction.assert_not_called()

    async def test_extract_encode_maps_unavailable_and_releases_flash(self):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body
                        if isinstance(node, ast.AsyncFunctionDef) and node.name == "extract_encode")
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec",
                     flags=__future__.annotations.compiler_flag), self.ns)
        self.ns.update(
            UtfConverter=SimpleNamespace(
                unicode_cjk_to_telegram=lambda text: text,
                parse_file_token=lambda token: dict(valid_until="20300101000000", flash_seconds=10, nonce="nonce")),
            ADMIN_USER_IDS=set(), datetime=datetime, APP_TIMEZONE=timezone.utc, secrets=secrets,
            app_now=lambda: datetime(2026, 12, 8, tzinfo=timezone.utc),
            _cleanup_used_flash_nonces=lambda now: None, USED_FLASH_NONCES={},
            _select_tower_bot_token=AsyncMock(return_value=("test-token", "sendingbot")),
        )
        message = SimpleNamespace(from_user=SimpleNamespace(id=123))
        for error in (self.ns["SendingBotUnavailableError"]("unavailable"), RuntimeError("offline")):
            with self.subTest(error=type(error).__name__):
                async def fail_delivery(*args, **kwargs):
                    self.assertIn(("nonce", 123), self.ns["USED_FLASH_NONCES"])
                    raise error

                self.ns["_send_all_media"] = fail_delivery
                if isinstance(error, self.ns["SendingBotUnavailableError"]):
                    result = await self.ns["extract_encode"]("code", message)
                    self.assertEqual(result, {"ok": False, "reason": "no_available_tower"})
                else:
                    with self.assertRaises(RuntimeError) as raised:
                        await self.ns["extract_encode"]("code", message)
                    self.assertIs(raised.exception, error)
                self.assertEqual(self.ns["USED_FLASH_NONCES"], {})
                self.transaction.assert_not_called()


if __name__ == "__main__":
    unittest.main()
