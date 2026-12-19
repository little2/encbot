import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock
from io import BytesIO
from aiogram.types import BufferedInputFile, FSInputFile, ReplyKeyboardRemove, Message
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError, TelegramRetryAfter


class StopAfterBackgroundScheduling(Exception):
    pass


class TaohuaStoryboardTests(unittest.IsolatedAsyncioTestCase):
    def load_handler(self, *, blocked=False, accepted=True):
        path = Path(__file__).resolve().parents[1] / "main_taohua.py"
        function = next(node for node in ast.parse(path.read_text()).body
                        if isinstance(node, ast.AsyncFunctionDef) and node.name == "on_media")
        function.decorator_list = []
        self.integration = SimpleNamespace(enqueue_video=Mock())
        self.store = SimpleNamespace(is_accepted=AsyncMock(return_value=accepted))
        self.info = Mock(return_value={"file_unique_id": "video-uid"})
        namespace = {
            "Message": object, "FSMContext": object,
            "blacklist_store": SimpleNamespace(is_blocked=AsyncMock(return_value=blocked)),
            "received_media_store": self.store,
            "_extract_media_dict": self.info,
            "_parse_autopost_caption": Mock(return_value=None),
            "storyboard_integration": self.integration,
            "bot": object(), "_telegram_call_with_retry": AsyncMock(),
            "_send_media_to_backup_bot": AsyncMock(side_effect=StopAfterBackgroundScheduling),
        }
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(path), "exec"), namespace)
        return namespace["on_media"]

    def message(self):
        return SimpleNamespace(from_user=SimpleNamespace(id=7), video=object(),
                               document=None, caption=None, reply=AsyncMock())

    async def test_new_video_starts_background_generation_without_sending_or_waiting(self):
        handler = self.load_handler(accepted=False)
        message = self.message()
        pending = asyncio.get_running_loop().create_future()
        self.integration.enqueue_video.return_value = pending
        try:
            with self.assertRaises(StopAfterBackgroundScheduling):
                await asyncio.wait_for(handler(message, None), timeout=1)
            self.assertFalse(pending.done())
            self.integration.enqueue_video.assert_called_once()
            args = self.integration.enqueue_video.call_args
            self.assertIs(args.args[0], message)
            self.assertFalse(args.kwargs["send_preview"])
            self.assertEqual(args.kwargs["file_unique_id"], "video-uid")
            message.reply.assert_not_awaited()
        finally:
            pending.cancel()

    async def test_duplicate_upload_is_rejected_without_starting_a_new_job(self):
        handler = self.load_handler()
        message = self.message()
        await handler(message, None)
        self.integration.enqueue_video.assert_not_called()
        message.reply.assert_awaited_once_with("此媒体已经收过，请勿重复上传。")

    async def test_blacklisted_sender_does_not_queue_or_inspect_media(self):
        handler = self.load_handler(blocked=True)
        await handler(self.message(), None)
        self.integration.enqueue_video.assert_not_called()
        self.info.assert_not_called()

    async def test_non_video_message_keeps_existing_rejection(self):
        handler = self.load_handler()
        message = self.message()
        message.video = None
        await handler(message, None)
        self.integration.enqueue_video.assert_not_called()
        message.reply.assert_awaited_once_with("只接受视频或文件消息")


class IntroFeedbackTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.events = []

        async def delete(**kwargs):
            self.events.append('delete')

        async def answer(*args, **kwargs):
            self.events.append('feedback')

        async def call(label, operation, **kwargs):
            return await operation()

        self.bot = SimpleNamespace(delete_message=AsyncMock(side_effect=delete))
        self.message = SimpleNamespace(chat=SimpleNamespace(id=7),
                                       answer=AsyncMock(side_effect=answer))
        self.namespace = dict(Message=Message, bot=self.bot, asyncio=asyncio,
                              TelegramRetryAfter=TelegramRetryAfter, TelegramBadRequest=TelegramBadRequest,
                              ReplyKeyboardRemove=ReplyKeyboardRemove,
                              _telegram_call_with_retry=call)
        path = Path(__file__).resolve().parents[1] / 'main_taohua.py'
        tree = ast.parse(path.read_text())
        nodes = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in {'_acknowledge_intro', '_update_intro_progress'}]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), 'exec'), self.namespace)
        self.acknowledge = self.namespace['_acknowledge_intro']

    async def test_prompt_is_deleted_before_feedback(self):
        await self.acknowledge(self.message, dict(prompt_message_id=42))
        self.assertEqual(self.events, ['delete', 'feedback'])
        self.bot.delete_message.assert_awaited_once_with(chat_id=7, message_id=42)
        self.assertIsInstance(self.message.answer.await_args.kwargs['reply_markup'], ReplyKeyboardRemove)

    async def test_missing_or_undeletable_prompt_still_gets_feedback(self):
        await self.acknowledge(self.message, {})
        self.bot.delete_message.assert_not_awaited()
        self.bot.delete_message.side_effect = TelegramBadRequest(method=Mock(), message='not found')
        await self.acknowledge(self.message, dict(prompt_message_id=42))
        self.assertEqual(self.message.answer.await_count, 2)

    async def test_feedback_failure_does_not_abort_submission(self):
        self.message.answer.side_effect = RuntimeError('network unavailable')
        await self.acknowledge(self.message, dict(prompt_message_id=42))
        self.bot.delete_message.assert_awaited_once()

    async def test_feedback_precedes_storyboard_wait_and_invalid_intro_keeps_prompt(self):
        from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton, CopyTextButton
        import html

        async def prepare(*args):
            self.events.append('storyboard')
            raise StopAfterBackgroundScheduling()

        self.namespace.update(
            FSMContext=object, blacklist_store=SimpleNamespace(is_blocked=AsyncMock(return_value=False)),
            INTRO_MIN_LEN=2, INTRO_MAX_LEN=100, censor=SimpleNamespace(check_content=lambda text: 'allowed'),
            html=html, InlineKeyboardMarkup=InlineKeyboardMarkup, InlineKeyboardButton=InlineKeyboardButton,
            CopyTextButton=CopyTextButton, _prepare_intro_thumbnail=prepare, _ask_intro=AsyncMock(),
        )
        path = Path(__file__).resolve().parents[1] / 'main_taohua.py'
        nodes = [node for node in ast.parse(path.read_text()).body
                 if isinstance(node, ast.AsyncFunctionDef) and node.name in {'on_intro_text', '_run_intro_publish', '_publish_intro'}]
        for node in nodes:
            node.decorator_list = []
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), 'exec'), self.namespace)
        data = dict(prompt_message_id=42, file_type='video', file_id='video-id')
        state = SimpleNamespace(get_data=AsyncMock(return_value=data))
        self.message.from_user = SimpleNamespace(id=8)
        self.message.reply_to_message = SimpleNamespace(message_id=42)
        self.message.text = '介绍内容'
        with self.assertRaises(StopAfterBackgroundScheduling):
            await self.namespace['on_intro_text'](self.message, state)
        self.assertEqual(self.events, ['delete', 'feedback', 'storyboard'])
        self.events.clear()
        self.message.text = '短'
        await self.namespace['on_intro_text'](self.message, state)
        self.assertEqual(self.events, [])
        self.namespace['_ask_intro'].assert_awaited_once()

    async def test_progress_changes_every_three_seconds_until_cancelled(self):
        progress = SimpleNamespace(edit_text=AsyncMock())
        sleeps = asyncio.Queue()
        ticks = asyncio.Queue()

        async def sleep(seconds):
            await sleeps.put(seconds)
            await ticks.get()

        self.namespace['asyncio'] = SimpleNamespace(
            sleep=sleep, get_running_loop=asyncio.get_running_loop)
        task = asyncio.create_task(self.namespace['_update_intro_progress'](progress))
        try:
            self.assertEqual(await asyncio.wait_for(sleeps.get(), 1), 3)
            for count in (1, 2):
                ticks.put_nowait(None)
                # The next sleep means the preceding edit has completed.
                self.assertEqual(await asyncio.wait_for(sleeps.get(), 1), 3)
                self.assertEqual(progress.edit_text.await_count, count)
            texts = [call.args[0] for call in progress.edit_text.await_args_list]
            self.assertNotEqual(texts[0], texts[1])
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(progress.edit_text.await_count, 2)

    async def test_handler_stops_progress_on_success_failure_and_cancellation(self):
        path = Path(__file__).resolve().parents[1] / 'main_taohua.py'
        nodes = [node for node in ast.parse(path.read_text()).body
                 if isinstance(node, ast.AsyncFunctionDef) and node.name in {'on_intro_text', '_run_intro_publish'}]
        for node in nodes:
            node.decorator_list = []
        self.namespace.update(
            FSMContext=object, blacklist_store=SimpleNamespace(is_blocked=AsyncMock(return_value=False)),
            INTRO_MIN_LEN=2, INTRO_MAX_LEN=100, censor=SimpleNamespace(check_content=lambda text: 'allowed'),
        )
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), 'exec'), self.namespace)
        self.message.from_user = SimpleNamespace(id=8)
        self.message.reply_to_message = SimpleNamespace(message_id=42)
        self.message.text = '介绍内容'
        state = SimpleNamespace(get_data=AsyncMock(return_value=dict(prompt_message_id=42)))
        for error in (None, RuntimeError('publish failed'), asyncio.CancelledError()):
            with self.subTest(error=error):
                progress = SimpleNamespace(edit_text=AsyncMock())
                self.message.answer = AsyncMock(return_value=progress)
                started, stopped = asyncio.Event(), asyncio.Event()

                async def update(message):
                    started.set()
                    try:
                        await asyncio.Future()
                    finally:
                        stopped.set()

                async def publish(*args):
                    await started.wait()
                    if error is not None:
                        raise error
                    return '✅ 投稿已发布，感谢分享！'

                self.namespace.update(_update_intro_progress=update, _publish_intro=publish)
                if error is None:
                    await self.namespace['on_intro_text'](self.message, state)
                    self.assertIn('已发布', progress.edit_text.await_args.args[0])
                else:
                    with self.assertRaises(type(error)):
                        await self.namespace['on_intro_text'](self.message, state)
                    self.assertIn('已中断', progress.edit_text.await_args.args[0])
                self.assertTrue(stopped.is_set())


class IntroStoryboardTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.integration = SimpleNamespace(wait_for_video_preview=AsyncMock(
            return_value=SimpleNamespace(path=Path('/tmp/storyboard.jpg'))))
        self.large = SimpleNamespace(file_id='large-id', file_unique_id='large-uid',
                                     width=1280, height=720, file_size=100)
        small = SimpleNamespace(file_id='small-id', file_unique_id='small-uid',
                                width=160, height=90, file_size=20)
        self.result = SimpleNamespace(photo=[self.large, small])

        async def download(file_id, destination):
            destination.write(b'original thumbnail')

        self.bot = SimpleNamespace(id=99, send_photo=AsyncMock(return_value=self.result),
                                   download=AsyncMock(side_effect=download))

        async def call(label, operation, **kwargs):
            return await operation()

        namespace = dict(globals(), Message=object, InlineKeyboardMarkup=object,
                         storyboard_integration=self.integration, bot=self.bot,
                         INTRO_STORYBOARD_WAIT_SECONDS=60, _telegram_call_with_retry=call,
                         SUBSRCIBE_PREVIEW_CHANNEL_ID=1, X_MAN_BOT_ID=2, CHAT_PUBLIC_GROUP_ID=3)
        path = Path(__file__).resolve().parents[1] / 'main_taohua.py'
        nodes = [node for node in ast.parse(path.read_text()).body
                 if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in {'_prepare_intro_thumbnail', '_upload_intro_thumbnail'}]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), 'exec'), namespace)
        self.prepare = namespace['_prepare_intro_thumbnail']
        self.data = dict(file_unique_id='video-uid', file_id='video-id', source_chat_id=7,
                         thumb_file_id='original-id', thumb_file_unique_id='original-uid')
        self.message = SimpleNamespace(chat=SimpleNamespace(id=7), from_user=SimpleNamespace(id=8))

    async def test_ready_storyboard_uses_largest_photo_and_does_not_download_original(self):
        await self.prepare(self.message, self.data, 'caption', None)
        self.integration.wait_for_video_preview.assert_awaited_once_with(
            bot_id=99, chat_id=7, file_unique_id='video-uid', timeout=60)
        self.assertEqual(self.data['thumb_file_id'], 'large-id')
        self.assertEqual(self.data['thumb_file_unique_id'], 'large-uid')
        self.assertIsInstance(self.bot.send_photo.await_args.kwargs['photo'], FSInputFile)
        self.bot.download.assert_not_awaited()

    async def test_storyboard_is_used_even_when_video_had_no_original_thumbnail(self):
        self.data.pop('thumb_file_id')
        await self.prepare(self.message, self.data, 'caption', None)
        self.assertEqual(self.data['thumb_file_id'], 'large-id')
        self.bot.download.assert_not_awaited()

    async def test_missing_or_timed_out_storyboard_falls_back_to_original_thumbnail(self):
        self.integration.wait_for_video_preview.return_value = None
        await self.prepare(self.message, self.data, 'caption', None)
        self.bot.download.assert_awaited_once()
        self.assertIsInstance(self.bot.send_photo.await_args.kwargs['photo'], BufferedInputFile)
        self.assertEqual(self.data['thumb_file_id'], 'large-id')

    async def test_storyboard_upload_failure_falls_back_and_keeps_submission_data(self):
        self.bot.send_photo.side_effect = [SimpleNamespace(photo=[]), self.result]
        await self.prepare(self.message, self.data, 'caption', None)
        self.bot.download.assert_awaited_once()
        self.assertEqual(self.data['file_id'], 'video-id')
        self.assertEqual(self.data['thumb_file_unique_id'], 'large-uid')

    async def test_fallback_failure_preserves_original_data(self):
        self.integration.wait_for_video_preview.return_value = None
        self.bot.download.side_effect = RuntimeError('download failed')
        before = dict(self.data)
        await self.prepare(self.message, self.data, 'caption', None)
        self.assertEqual(self.data, before)

    async def test_cancellation_is_not_converted_into_fallback(self):
        self.integration.wait_for_video_preview.side_effect = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.prepare(self.message, self.data, 'caption', None)
        self.bot.download.assert_not_awaited()
