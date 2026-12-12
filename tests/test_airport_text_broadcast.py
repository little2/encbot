import ast
import asyncio
import __future__
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.types import BufferedInputFile
from aiogram.methods import SendMessage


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

    def configure_default_cover(self, cached=None):
        self.ns["DEFAULT_COVER_FILE_ID"] = cached
        self.ns["BufferedInputFile"] = BufferedInputFile
        self.ns["_get_seline_image_bytes"] = lambda: b"cover image"
        self.ns["UtfConverter"].parse_file_token = lambda token: {
            "items": [{"file_type": "document"}], "flash_seconds": 10,
        }
        async def send_photo(**kwargs):
            return SimpleNamespace(chat=SimpleNamespace(id=kwargs["chat_id"]),
                                   message_id=99, photo=[SimpleNamespace(file_id="cached-cover")])
        self.photo = AsyncMock(side_effect=send_photo)
        self.ns["bot"].send_photo = self.photo

    def configure_failure_mode(self, mode):
        self.send.reset_mock()
        self.send.side_effect = self.send_message
        if mode == "cover":
            self.configure_default_cover(cached="cached-cover")
            return self.photo
        self.ns["UtfConverter"].parse_file_token = lambda token: {
            "items": [{"file_type": "photo" if mode == "preview" else "document"}],
        }
        if mode == "text":
            return self.send
        self.ns.update({
            "PREVIEW_STYLE_ORIGINAL": "original",
            "_preview_cache_get": lambda key: None,
            "_preview_cache_set": lambda key, content: None,
            "_process_preview_batch": lambda jobs: {
                key: (b"preview", False) for key, *_ in jobs
            },
        })
        sender = AsyncMock()
        self.ns["_send_encoded_preview_message"] = sender
        return sender

    async def test_current_restricted_error_is_preserved_in_all_branches(self):
        for mode in ("text", "cover", "preview"):
            with self.subTest(mode=mode):
                sender = self.configure_failure_mode(mode)
                error = TelegramBadRequest(SendMessage(chat_id=-100, text="test"), "CHAT_RESTRICTED")
                async def send(*args, **kwargs):
                    chat_id = args[0]["chat_id"] if args else kwargs["chat_id"]
                    if chat_id == -100:
                        raise error
                    return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=99,
                                           photo=[SimpleNamespace(file_id="cached-cover")])
                sender.side_effect = send
                result = await self.broadcast()
                self.assertEqual(result, {"ok": False, "reason": "chat_restricted", "failed_stage": "media"})
                self.assertEqual(sender.await_count, 3)
                if mode != "text":
                    self.send.assert_not_awaited()

    async def test_exhausted_rate_limit_stops_broadcast_without_text_fallback(self):
        for mode in ("text", "cover", "preview"):
            for failed_chat in (-100, -200):
                with self.subTest(mode=mode, failed_chat=failed_chat):
                    sender = self.configure_failure_mode(mode)
                    error = TelegramRetryAfter(SendMessage(chat_id=failed_chat, text="test"), "flood", retry_after=60)
                    async def send(*args, **kwargs):
                        chat_id = args[0]["chat_id"] if args else kwargs["chat_id"]
                        if chat_id == failed_chat:
                            raise error
                        return SimpleNamespace(chat=SimpleNamespace(id=chat_id), message_id=99,
                                               photo=[SimpleNamespace(file_id="cached-cover")])
                    sender.side_effect = send
                    result = await self.broadcast()
                    self.assertEqual(result, {"ok": False, "reason": "rate_limited", "retry_after": 60})
                    self.assertEqual(sender.await_count, 1 if failed_chat == -100 else 2)
                    if mode != "text":
                        self.send.assert_not_awaited()

    async def test_secondary_restriction_does_not_mark_current_channel_restricted(self):
        self.configure_default_cover(cached="cached-cover")
        send_photo = self.photo.side_effect
        async def send(**kwargs):
            if kwargs["chat_id"] == -200:
                raise TelegramBadRequest(SendMessage(chat_id=-200, text="test"), "CHAT_RESTRICTED")
            return await send_photo(**kwargs)
        self.photo.side_effect = send
        result = await self.broadcast()
        self.assertTrue(result["ok"])
        self.assertEqual(result["channel_chat_id"], -100)
        self.assertEqual(self.photo.await_count, 3)

    async def test_default_cover_uploads_once_and_sends_to_all_channels(self):
        self.configure_default_cover()
        result = await self.broadcast()
        self.assertEqual(result["mode"], "default_cover")
        self.assertEqual(result["channel_chat_id"], -100)
        calls = self.photo.await_args_list
        self.assertEqual([call.kwargs["chat_id"] for call in calls], [-100, -200, -300])
        self.assertIsInstance(calls[0].kwargs["photo"], BufferedInputFile)
        self.assertEqual(calls[1].kwargs["photo"], "cached-cover")
        self.assertEqual(calls[2].kwargs["photo"], "cached-cover")
        self.send.assert_not_awaited()

    async def test_cached_cover_and_long_text_are_sent_to_each_channel(self):
        self.configure_default_cover(cached="cached-cover")
        self.ns["_build_display"].return_value = "x" * 1025
        result = await self.broadcast()
        self.assertEqual(result["channel_message_id"], 123)
        self.assertEqual(result["channel_chat_id"], -100)
        self.assertEqual([call.kwargs["chat_id"] for call in self.send.await_args_list],
                         [-100, -200, -300])
        for call in self.photo.await_args_list:
            self.assertEqual(call.kwargs["photo"], "cached-cover")
            self.assertIsNone(call.kwargs["caption"])

    async def test_cover_failure_in_one_channel_continues_to_next(self):
        self.configure_default_cover(cached="cached-cover")
        send_photo = self.photo.side_effect
        async def send(**kwargs):
            if kwargs["chat_id"] == -200:
                raise RuntimeError("channel unavailable")
            return await send_photo(**kwargs)
        self.photo.side_effect = send
        result = await self.broadcast()
        self.assertTrue(result["ok"])
        self.assertEqual(result["channel_chat_id"], -100)
        self.assertEqual(self.photo.await_count, 3)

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
