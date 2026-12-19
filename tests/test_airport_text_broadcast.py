import ast
import asyncio
import __future__
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock
from io import BytesIO
import imagehash
from PIL import Image, ImageOps, ImageDraw, ImageFont
from media_storyboard.service import SUPPORTED_VIDEO_EXTENSIONS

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

        async def telegram_call(label, operation, **kwargs):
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

    async def test_retry_skips_successful_destination_checkpoints(self):
        self.channels = {'b': {'title': 36, 'chat_id': -200}, 'a': {'title': 26, 'chat_id': -100}}
        self.ns['SharedConfig'] = SimpleNamespace(get=lambda key: {'id': 26, 'terminal_channels': self.channels}.get(key))
        self.ns.update(SimpleNamespace=SimpleNamespace,
                       received_media_store=SimpleNamespace(save_submission=AsyncMock()))
        async def reject_current(**kwargs):
            if kwargs['chat_id'] == -100:
                raise TelegramRetryAfter(SendMessage(chat_id=-100, text='test'), 'retry', retry_after=1)
            return await self.send_message(**kwargs)
        self.send.side_effect = reject_current
        state = {}
        forward = self.ns['_forward_encoded_if_whitelisted']
        result = await forward(456, 'batch', 'encoded', [], submission_state=state)
        self.assertFalse(result['ok'])
        self.send.side_effect = self.send_message
        result = await forward(456, 'batch', 'encoded', [], submission_state=state)
        self.assertTrue(result['ok'])
        self.assertEqual([call.kwargs['chat_id'] for call in self.send.await_args_list], [-200, -100, -100])

    async def test_uncertain_destination_is_not_retried_or_sent_as_fallback(self):
        self.ns.update(SimpleNamespace=SimpleNamespace,
                       received_media_store=SimpleNamespace(save_submission=AsyncMock()))
        self.send.side_effect = RuntimeError('connection lost after send')
        state = {}
        forward = self.ns['_forward_encoded_if_whitelisted']
        result = await forward(456, 'batch', 'encoded', [], submission_state=state)
        self.assertEqual(result['reason'], 'publication_uncertain')
        count = self.send.await_count
        await forward(456, 'batch', 'encoded', [], submission_state=state)
        self.assertEqual(self.send.await_count, count)

    async def send_message(self, **kwargs):
        return SimpleNamespace(chat=SimpleNamespace(id=kwargs["chat_id"]), message_id=123)

    async def broadcast(self):
        return await self.ns["_forward_encoded_if_whitelisted"](456, "batch", "encoded", [])

    def configure_document_preview(self, *, has_thumbnail=True, download_fails=False):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        nodes = [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                 and node.name in {"_prepare_batch_preview_payloads", "_process_preview_batch",
                                   "_extract_preview_info", "_process_thumbnail", "_is_video_preview_item"}]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), "exec",
                     flags=__future__.annotations.compiler_flag), self.ns)
        self.ns.update({
            "PREVIEW_STYLE_ORIGINAL": "original", "FALLBACK_PREVIEW_BYTES": b"placeholder",
            "PREVIEW_STYLE_IMAGE_DOCUMENT": "image-document-v1",
            "PREVIEW_STYLE_VIDEO": "video-play-duration-v2",
            "Path": Path, "SUPPORTED_VIDEO_EXTENSIONS": SUPPORTED_VIDEO_EXTENSIONS,
            "Image": Image, "ImageOps": ImageOps, "BytesIO": BytesIO, "imagehash": imagehash,
            "_preview_cache_get": lambda key: None,
            "_preview_cache_set": lambda key, value: None,
        })
        async def download(key, item, **kwargs):
            return key, None if download_fails else b"document-thumbnail"
        self.download = AsyncMock(side_effect=download)
        self.ns["_download_preview"] = self.download
        self.preview_sender = AsyncMock(return_value=SimpleNamespace(chat=SimpleNamespace(id=-100), message_id=99))
        self.ns["_send_encoded_preview_message"] = self.preview_sender
        self.ns["UtfConverter"].parse_file_token = lambda token: {
            "items": [{"file_type": "document", "file_id": "doc-id"}],
        }
        return [{"file_type": "document", "file_id": "doc-id",
                 "thumb_file_id": "thumb-id" if has_thumbnail else "",
                 "thumb_file_unique_id": "thumb-unique"}]

    async def test_video_documents_use_play_icon_and_duration_in_both_preview_paths(self):
        for metadata in ({'mime_type': 'video/mp4'}, {'file_name': 'CLIP.MKV'}, {'is_video': True}, {}):
            with self.subTest(metadata=metadata):
                items = self.configure_document_preview()
                items[0].update(metadata, duration=125)
                decorate = Mock(return_value=b'video-with-play-and-duration')
                self.ns['_decorate_video_preview'] = decorate
                payloads = await self.ns['_prepare_batch_preview_payloads'](items)
                self.assertEqual(payloads, [(b'video-with-play-and-duration', 'preview_1.jpg')])
                decorate.assert_called_once_with(b'document-thumbnail', 125)
                decorate.reset_mock()
                result = await self.ns['_forward_encoded_if_whitelisted'](456, 'batch', 'encoded', items)
                self.assertEqual(result['mode'], 'preview')
                decorate.assert_called_once_with(b'document-thumbnail', 125)

    def test_video_detection_does_not_decorate_photos_or_other_documents(self):
        self.configure_document_preview()
        detect = self.ns['_is_video_preview_item']
        for item in ({'file_type': 'photo'}, {'file_type': 'audio', 'duration': 120},
                     {'file_type': 'document', 'file_name': 'image.png'},
                     {'file_type': 'document', 'mime_type': 'application/pdf'},
                     {'file_type': 'document'}):
            with self.subTest(item=item):
                self.assertFalse(detect(item))
        self.assertTrue(detect({'file_type': 'video'}))

    async def test_generated_video_without_duration_still_gets_video_decoration(self):
        items = self.configure_document_preview()
        items[0].update(is_video=True, duration=0)
        decorate = Mock(return_value=b'video-with-unknown-duration')
        self.ns['_decorate_video_preview'] = decorate
        await self.ns['_prepare_batch_preview_payloads'](items)
        decorate.assert_called_once_with(b'document-thumbnail', 0)

    def test_real_video_decoration_draws_icon_and_duration_badge_even_when_unknown(self):
        source = Path(__file__).resolve().parents[1] / 'main_airport.py'
        nodes = [node for node in ast.parse(source.read_text()).body
                 if isinstance(node, ast.FunctionDef) and node.name in {'_decorate_video_preview', '_format_preview_duration'}]
        icon = Mock(return_value=Image.new('RGBA', (24, 24), 'red'))
        namespace = dict(Image=Image, ImageOps=ImageOps, ImageDraw=ImageDraw, ImageFont=ImageFont,
                         BytesIO=BytesIO, _get_play_icon=icon)
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(source), 'exec'), namespace)
        buffer = BytesIO()
        Image.new('RGB', (320, 180), 'white').save(buffer, 'PNG')
        results = []
        for duration in (125, 0):
            result = namespace['_decorate_video_preview'](buffer.getvalue(), duration)
            results.append(result)
            with Image.open(BytesIO(result)) as image:
                red, green, blue = image.getpixel((160, 90))
                self.assertGreater(red, 200)
                self.assertLess(green, 50)
                self.assertLess(blue, 50)
                self.assertLess(image.crop((200, 145, 315, 175)).convert('L').getextrema()[0], 150)
        self.assertEqual(icon.call_count, 2)
        self.assertNotEqual(results[0], results[1])

    def image_document_items(self, *, mime_type="image/png", thumbnail=None):
        document = SimpleNamespace(file_id="doc-id", file_unique_id="image-uid",
                                   mime_type=mime_type, thumbnail=thumbnail)
        info = self.ns["_extract_preview_info"](SimpleNamespace(document=document), "document", "doc-id")
        return [{"file_type": "document", "file_id": "doc-id", **info}]

    async def test_image_document_without_thumbnail_generates_jpeg_preview_for_all_airports(self):
        self.configure_document_preview(has_thumbnail=False)
        items = self.image_document_items()
        self.assertEqual(items[0]["preview_file_id"], "doc-id")
        buffer = BytesIO()
        Image.new("RGBA", (1200, 800), (10, 20, 30, 100)).save(buffer, "PNG")
        async def download(key, item, **kwargs):
            self.assertEqual(item["file_id"], "doc-id")
            return key, buffer.getvalue()
        self.download.side_effect = download
        result = await self.ns["_forward_encoded_if_whitelisted"](456, "batch", "encoded", items)
        self.assertEqual(result["mode"], "preview")
        self.assertEqual(self.preview_sender.await_count, 3)
        payload = self.preview_sender.await_args.args[0]["preview_payloads"][0][0]
        with Image.open(BytesIO(payload)) as image:
            self.assertEqual(image.format, "JPEG")
            self.assertEqual(image.mode, "RGB")
            self.assertLessEqual(max(image.size), 480)

    async def test_batch_helper_generates_image_document_preview(self):
        self.configure_document_preview(has_thumbnail=False)
        items = self.image_document_items()
        buffer = BytesIO()
        Image.new("RGB", (800, 600)).save(buffer, "PNG")
        async def download(key, item, **kwargs):
            return key, buffer.getvalue()
        self.download.side_effect = download
        result = await self.ns["_prepare_batch_preview_payloads"](items)
        self.assertEqual(len(result), 1)
        with Image.open(BytesIO(result[0][0])) as image:
            self.assertEqual(image.format, "JPEG")
            self.assertLessEqual(max(image.size), 480)

    async def test_image_document_prefers_telegram_thumbnail(self):
        self.configure_document_preview()
        thumb = SimpleNamespace(file_id="thumb-id", file_unique_id="thumb-uid")
        item = self.image_document_items(thumbnail=thumb)[0]
        self.assertEqual(item["preview_file_id"], "thumb-id")
        self.assertEqual(item["thumb_file_unique_id"], "thumb-uid")

    async def test_non_image_document_does_not_use_original_file_for_preview(self):
        self.configure_document_preview(has_thumbnail=False)
        item = self.image_document_items(mime_type="application/pdf")[0]
        self.assertEqual(item["preview_file_id"], "")

    async def test_corrupt_image_document_falls_back_to_text(self):
        self.configure_document_preview(has_thumbnail=False)
        items = self.image_document_items()
        async def download(key, item, **kwargs):
            return key, b"not an image"
        self.download.side_effect = download
        result = await self.ns["_forward_encoded_if_whitelisted"](456, "batch", "encoded", items)
        self.assertEqual(result["mode"], "text_fallback")
        self.preview_sender.assert_not_awaited()

    async def test_document_thumbnail_is_published_to_all_airports(self):
        items = self.configure_document_preview()
        result = await self.ns["_forward_encoded_if_whitelisted"](456, "batch", "encoded", items)
        self.assertEqual(result["mode"], "preview")
        self.assertEqual(self.preview_sender.await_count, 3)
        self.send.assert_not_awaited()
        for call in self.preview_sender.await_args_list:
            self.assertEqual(call.args[0]["preview_payloads"], [(b"document-thumbnail", "preview_1.jpg")])

    async def test_document_without_thumbnail_uses_text_fallback(self):
        items = self.configure_document_preview(has_thumbnail=False)
        result = await self.ns["_forward_encoded_if_whitelisted"](456, "batch", "encoded", items)
        self.assertEqual(result["mode"], "text_fallback")
        self.preview_sender.assert_not_awaited()
        self.download.assert_not_awaited()
        self.assertEqual(self.send.await_count, 3)

    async def test_failed_document_thumbnail_uses_text_instead_of_placeholder(self):
        items = self.configure_document_preview(download_fails=True)
        result = await self.ns["_forward_encoded_if_whitelisted"](456, "batch", "encoded", items)
        self.assertEqual(result["mode"], "text_fallback")
        self.preview_sender.assert_not_awaited()
        self.assertEqual(self.send.await_count, 3)

    async def test_batch_preview_helper_includes_document_thumbnail(self):
        items = self.configure_document_preview()
        payloads = await self.ns["_prepare_batch_preview_payloads"](items)
        self.assertEqual(payloads, [(b"document-thumbnail", "preview_1.jpg")])

    async def test_batch_preview_helper_skips_missing_or_failed_document_thumbnail(self):
        for has_thumbnail, download_fails in ((False, False), (True, True)):
            with self.subTest(has_thumbnail=has_thumbnail, download_fails=download_fails):
                items = self.configure_document_preview(has_thumbnail=has_thumbnail, download_fails=download_fails)
                self.assertEqual(await self.ns["_prepare_batch_preview_payloads"](items), [])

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
