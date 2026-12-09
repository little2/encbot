import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import (
    TelegramForbiddenError, TelegramNetworkError, TelegramNotFound,
    TelegramRetryAfter, TelegramServerError, TelegramUnauthorizedError,
)
from aiogram.methods import GetMe

from shared_config import SharedConfig

with patch.object(SharedConfig, "load"):
    import guider


class TowerValidationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.message = SimpleNamespace(
            from_user=SimpleNamespace(id=456), reply=AsyncMock(),
        )
        self.blacklist = SimpleNamespace(is_blocked=AsyncMock(return_value=False))
        self.batches = SimpleNamespace(count_by_uploader=AsyncMock())
        self.pool = SimpleNamespace(
            execute=AsyncMock(),
            fetchval=AsyncMock(return_value=101),
            fetchrow=AsyncMock(return_value={
                "bot_id": 123456,
                "bot_username": "old_tower", "bot_token": "123456:TEST_TOKEN",
            }),
        )
        self.bot = SimpleNamespace(get_chat_member=AsyncMock(
            return_value=SimpleNamespace(status="member"),
        ))
        self.get_me = AsyncMock(return_value=SimpleNamespace(
            is_bot=True, username="current_tower",
        ))
        get_me_patch = patch.object(Bot, "get_me", self.get_me)
        get_me_patch.start()
        self.addCleanup(get_me_patch.stop)
        self.close = AsyncMock()
        close_patch = patch.object(AiohttpSession, "close", self.close)
        close_patch.start()
        self.addCleanup(close_patch.stop)

    async def send_media(self):
        await guider.on_media(
            self.message, self.blacklist, self.batches, self.pool, self.bot,
        )

    async def test_valid_token_recommends_current_username_and_closes_session(self):
        await self.send_media()
        self.get_me.assert_awaited_once_with(request_timeout=10)
        self.close.assert_awaited_once()
        self.assertIn("@current_tower", self.message.reply.await_args.args[0])
        self.assertTrue(self.message.reply.await_args.kwargs["protect_content"])
        self.pool.execute.assert_not_awaited()

    async def test_invalid_credentials_stop_recommendation(self):
        for error_type in (TelegramUnauthorizedError, TelegramForbiddenError, TelegramNotFound):
            with self.subTest(error_type=error_type):
                self.message.reply.reset_mock()
                self.close.reset_mock()
                self.pool.execute.reset_mock()
                self.get_me.side_effect = error_type(GetMe(), "unavailable")
                with patch.object(guider.time, "time", return_value=1700000000):
                    await self.send_media()
                self.assertIn("机场广播", self.message.reply.await_args.args[0])
                sql, *params = self.pool.execute.await_args.args
                self.assertIn("bot_status = 'ban'", sql)
                self.assertIn("bot_id = $2 AND bot_token = $3 AND bot_status = 'used'", sql)
                self.assertEqual(params, [1700000000, 123456, "123456:TEST_TOKEN"])
                self.pool.execute.assert_awaited_once()
                self.close.assert_awaited_once()

    async def test_transient_errors_ask_to_retry_and_close_session(self):
        for error in (
            TelegramNetworkError(GetMe(), "offline"),
            TelegramServerError(GetMe(), "server error"),
            TelegramRetryAfter(GetMe(), "rate limit", retry_after=30),
            asyncio.TimeoutError(),
        ):
            with self.subTest(error=type(error).__name__):
                self.message.reply.reset_mock()
                self.close.reset_mock()
                self.get_me.side_effect = error
                await self.send_media()
                self.assertIn("请稍后重新发送媒体", self.message.reply.await_args.args[0])
                self.close.assert_awaited_once()
                self.pool.execute.assert_not_awaited()

    async def test_missing_token_does_not_call_telegram(self):
        self.pool.fetchrow.return_value["bot_token"] = ""
        await self.send_media()
        self.get_me.assert_not_awaited()
        self.assertIn("机场广播", self.message.reply.await_args.args[0])
        self.pool.execute.assert_not_awaited()

    async def test_malformed_token_does_not_crash(self):
        self.pool.fetchrow.return_value["bot_token"] = "invalid"
        await self.send_media()
        self.get_me.assert_not_awaited()
        self.assertIn("机场广播", self.message.reply.await_args.args[0])
        self.pool.execute.assert_awaited_once()
        self.assertEqual(self.pool.execute.await_args.args[2:], (123456, "invalid"))

    async def test_missing_username_stops_recommendation(self):
        self.get_me.return_value = SimpleNamespace(is_bot=True, username=None)
        await self.send_media()
        self.assertIn("机场广播", self.message.reply.await_args.args[0])
        self.pool.execute.assert_not_awaited()
        self.close.assert_awaited_once()

    async def test_missing_tower_does_not_call_telegram(self):
        self.pool.fetchrow.return_value = None
        await self.send_media()
        self.get_me.assert_not_awaited()
        self.assertIn("机场广播", self.message.reply.await_args.args[0])
        self.pool.execute.assert_not_awaited()

    async def test_logs_do_not_disclose_token(self):
        token = self.pool.fetchrow.return_value["bot_token"]
        self.get_me.side_effect = TelegramNetworkError(GetMe(), token)
        with self.assertLogs(level="WARNING") as logs:
            await self.send_media()
        self.assertNotIn(token, " ".join(logs.output))
