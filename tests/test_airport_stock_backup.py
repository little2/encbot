import __future__
import ast
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, AsyncMock, patch
from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import SendDocument
from utils.airport_recovery_log import RecoveryLog


class Rejected(Exception):
    pass


class Unauthorized(Exception):
    pass


class AirportStockBackupTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.stock = SimpleNamespace(id=202)
        self.bot = SimpleNamespace(id=101)
        self.job = dict(file_unique_id="unique", file_id="old", file_type="document",
                        userbot_id=55, receipt_tag="tag", first_attempt=0, since=10, retry_at=300)
        self.receipts = {}

        @asynccontextmanager
        async def observe(bot_id, caption, sticker_uid):
            receipt = asyncio.get_running_loop().create_future()
            self.receipts[bot_id] = receipt
            try:
                yield receipt
            finally:
                receipt.cancel()

        @asynccontextmanager
        async def use(token):
            self.assertEqual(token, "202:test")
            yield self.stock

        self.userbot = SimpleNamespace(observe_bot_upload=observe, find_bot_upload=AsyncMock(return_value=None))
        self.store = SimpleNamespace(get_backup_receipt=AsyncMock(return_value=None),
                                     begin_backup_send=AsyncMock(return_value=True),
                                     complete_backup=AsyncMock(), release_rejected_backup=AsyncMock(),
                                     save_backup_file=AsyncMock())
        self.settings = dict(bot_token="202:test", bot_name="stockbot")
        self.send = AsyncMock()
        self.request_x = AsyncMock(return_value="replacement")
        self.ns = dict(asyncio=asyncio, bot=self.bot, bot_name="tower", received_media_store=self.store, RecoveryLog=RecoveryLog,
                       _get_stock_bot_settings=AsyncMock(side_effect=lambda: self.settings),
                       _replace_unavailable_stock_bot=AsyncMock(), TelegramUnauthorizedError=Unauthorized,
                       _telegram_call_with_retry=AsyncMock(),
                       SEND_BOT_CACHE=SimpleNamespace(use=use), _send_media_with_bot=self.send,
                       _extract_media_unique_id=lambda message: message.uid, _request_x_man=self.request_x,
                       BACKUP_MAN_REPLY_TIMEOUT_SECONDS=0.001, TelegramEntityTooLarge=ValueError,
                       TelegramAPIError=Rejected, TelegramNetworkError=ConnectionError, TelegramServerError=ConnectionError)
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        nodes = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in {"_request_stock_backup", "_upload_userbot_backup", "_on_userbot_message"}]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec",
                     flags=__future__.annotations.compiler_flag), self.ns)

    async def test_unauthorized_stock_token_is_banned(self):
        self.send.side_effect = Unauthorized()
        result = await self.ns["_request_stock_backup"](self.userbot, self.job, AsyncMock())
        self.assertIsNone(result)
        self.ns["_replace_unavailable_stock_bot"].assert_awaited_once_with("202:test")

    async def test_other_stock_errors_do_not_ban_token(self):
        self.send.side_effect = TelegramBadRequest(
            method=SendDocument(chat_id=55, document="old"), message="Bad Request: chat not found",
        )
        attempts = RecoveryLog()
        with patch("builtins.print") as output:
            result = await self.ns["_request_stock_backup"](self.userbot, self.job, AsyncMock(), attempts=attempts)
        self.assertIsNone(result)
        self.ns["_replace_unavailable_stock_bot"].assert_not_awaited()
        self.assertIn("TelegramBadRequest (Bad Request: chat not found)", attempts.steps[-1])
        output.assert_called_once_with(f"[STOCK_BACKUP] request failed: {attempts.steps[-1]}", flush=True)

    async def test_replacement_stock_bot_retries_current_backup(self):
        replacement = SimpleNamespace(id=303)

        @asynccontextmanager
        async def use(token):
            yield self.stock if token == "202:test" else replacement

        async def send(active_bot, *args, **kwargs):
            if active_bot is self.stock:
                raise Unauthorized()
            self.receipts[303].set_result((303, 77))
            return SimpleNamespace(uid="unique")

        async def ban(token):
            self.settings = dict(bot_token="303:test", bot_name="replacementbot")

        self.ns["SEND_BOT_CACHE"] = SimpleNamespace(use=use)
        self.ns["_replace_unavailable_stock_bot"].side_effect = ban
        self.send.side_effect = send
        result = await self.ns["_request_stock_backup"](self.userbot, self.job, AsyncMock())
        self.assertEqual(result, (303, 77))
        self.ns["_replace_unavailable_stock_bot"].assert_awaited_once_with("202:test")
        self.assertEqual(self.send.await_count, 2)

    async def test_tower_success_does_not_request_stock_or_x_man(self):
        async def send(*args, **kwargs):
            self.receipts[101].set_result((101, 66))
            return SimpleNamespace(uid="unique")

        self.send.side_effect = send
        request_stock = AsyncMock()
        self.ns["_request_stock_backup"] = request_stock
        result = await self.ns["_upload_userbot_backup"](self.userbot, self.job, AsyncMock())
        self.assertEqual(result, (101, 66))
        request_stock.assert_not_awaited()
        self.request_x.assert_not_awaited()

    async def test_stock_success_skips_x_man_and_saves_stock_location(self):
        async def send(active_bot, *args, **kwargs):
            if active_bot is self.bot:
                raise Rejected("invalid file reference")
            self.receipts[202].set_result((202, 77))
            return SimpleNamespace(uid="unique")

        self.send.side_effect = send
        result = await self.ns["_upload_userbot_backup"](self.userbot, self.job, AsyncMock())
        self.assertEqual(result, (202, 77))
        self.request_x.assert_not_awaited()
        self.store.complete_backup.assert_awaited_once_with(self.job, 202, 77)
        stock_call = self.send.await_args_list[1]
        self.assertEqual(stock_call.args[:4], (self.stock, "document", "old", 55))
        self.assertEqual(stock_call.kwargs, {"caption": "tag"})

    async def test_stock_failure_or_missing_config_falls_back_to_x_man(self):
        for mode in ("rejected", "timeout", "wrong_media", "empty_config", "empty_token"):
            with self.subTest(mode=mode):
                self.store.complete_backup.reset_mock()
                self.request_x.reset_mock()
                self.settings = {} if mode == "empty_config" else dict(
                    bot_token="" if mode == "empty_token" else "202:test", bot_name="stockbot")

                async def send(active_bot, file_type, file_id, *args, **kwargs):
                    if active_bot is self.stock:
                        if mode == "rejected":
                            raise Rejected("stock cannot send")
                        return SimpleNamespace(uid="other" if mode == "wrong_media" else "unique")
                    if file_id == "old":
                        raise Rejected("tower cannot send")
                    self.receipts[101].set_result((101, 88))
                    return SimpleNamespace(uid="unique")

                self.send.side_effect = send
                result = await self.ns["_upload_userbot_backup"](self.userbot, self.job, AsyncMock())
                self.assertEqual(result, (101, 88))
                self.request_x.assert_awaited_once_with("unique", self.bot, report_progress=ANY, attempts=ANY, recovery=None, deadline=ANY)
                self.store.complete_backup.assert_awaited_once_with(self.job, 101, 88)

    async def test_stock_timeout_uses_history_receipt(self):
        self.send.return_value = SimpleNamespace(uid="unique")
        self.userbot.find_bot_upload.return_value = (202, 91)
        result = await self.ns["_request_stock_backup"](self.userbot, self.job, AsyncMock())
        self.assertEqual(result, (202, 91))
        self.userbot.find_bot_upload.assert_awaited_once_with(202, "stockbot", "tag", None, 10)

    async def test_late_stock_receipt_completes_original_tower_job(self):
        self.store.find_backup_receipt = AsyncMock(return_value=self.job)
        self.ns.update(userbot_stock_forward_queue=None,
                       active_userbot=SimpleNamespace(user_id=55, get_media_identity=lambda event: ("document", 1)))
        event = SimpleNamespace(is_private=True, sender_id=202, chat_id=202, id=99,
                                message=SimpleNamespace(media=object(), raw_text="tag", sticker=None))
        await self.ns["_on_userbot_message"](event)
        self.store.find_backup_receipt.assert_awaited_once_with(101, 55, "tag", "")
        self.store.complete_backup.assert_awaited_once_with(self.job, 202, 99)


if __name__ == "__main__":
    unittest.main()
