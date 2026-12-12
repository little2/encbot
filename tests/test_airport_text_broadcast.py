import ast
import asyncio
import __future__
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter


class TextBroadcastTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                        and node.name == "_forward_encoded_if_whitelisted")
        self.channels = {
            "a": {"title": 26, "chat_id": -100},
            "b": {"title": 36, "chat_id": -200},
            "invalid": None,
            "c": {"title": 35, "chat_id": -300},
        }
        self.send = AsyncMock(side_effect=self.send_message)

        async def telegram_call(label, operation):
            return await operation()

        self.ns = {
            "asyncio": asyncio,
            "TelegramBadRequest": TelegramBadRequest,
            "TelegramForbiddenError": TelegramForbiddenError,
            "TelegramRetryAfter": TelegramRetryAfter,
            "TERMINAL_CHANNEL_ID": -100, "TERMINAL_CHANNEL_THREAD_ID": 0,
            "SharedConfig": SimpleNamespace(get=lambda key: {
                "id": 26, "terminal_channels": self.channels,
            }.get(key)),
            "UtfConverter": SimpleNamespace(
                unicode_cjk_to_telegram=lambda encoded: encoded,
                parse_file_token=lambda token: {"items": [{"file_type": "document"}]},
            ),
            "_ordered_tags": lambda tags: tags,
            "_normalize_tag_list": lambda tags: tags,
            "_build_display": AsyncMock(return_value="document description"),
            "_build_keyboard": lambda **kwargs: "keyboard",
            "bot": SimpleNamespace(send_message=self.send),
            "_telegram_call_with_retry": telegram_call,
        }
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec",
                     flags=__future__.annotations.compiler_flag), self.ns)

    async def send_message(self, **kwargs):
        return SimpleNamespace(chat=SimpleNamespace(id=kwargs["chat_id"]), message_id=123)

    async def broadcast(self):
        return await self.ns["_forward_encoded_if_whitelisted"](456, "batch", "encoded", [])

    async def test_documents_send_text_to_all_channels_and_return_current_location(self):
        result = await self.broadcast()
        self.assertTrue(result["ok"])
        self.assertEqual(result["mode"], "text_fallback")
        self.assertEqual(result["channel_chat_id"], -100)
        self.assertEqual([call.kwargs["chat_id"] for call in self.send.await_args_list],
                         [-100, -200, -300])
        for call in self.send.await_args_list:
            self.assertEqual(call.kwargs["text"], "document description")
            self.assertEqual(call.kwargs["reply_markup"], "keyboard")

    async def test_secondary_failure_does_not_stop_other_channels(self):
        async def send(**kwargs):
            if kwargs["chat_id"] == -200:
                raise RuntimeError("channel unavailable")
            return await self.send_message(**kwargs)
        self.send.side_effect = send
        result = await self.broadcast()
        self.assertTrue(result["ok"])
        self.assertEqual(result["channel_chat_id"], -100)
        self.assertEqual(self.send.await_count, 3)

    async def test_current_channel_failure_does_not_record_secondary_location(self):
        async def send(**kwargs):
            if kwargs["chat_id"] == -100:
                raise RuntimeError("current channel unavailable")
            return await self.send_message(**kwargs)
        self.send.side_effect = send
        result = await self.broadcast()
        self.assertFalse(result["ok"])
        self.assertEqual([call.kwargs["chat_id"] for call in self.send.await_args_list[:3]],
                         [-100, -200, -300])
