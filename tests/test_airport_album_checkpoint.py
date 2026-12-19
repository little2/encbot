"""Exercise the real preview sender through the real publication checkpoint code."""
import ast
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import SendMessage
from aiogram.types import BufferedInputFile, InputMediaPhoto
from utils.async_locks import TaskReentrantLock


class AlbumCheckpointTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[1] / 'main_airport.py'
        tree = ast.parse(source.read_text())
        outer = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                     and node.name == '_forward_encoded_if_whitelisted')
        checkpoint = next(node for node in outer.body if isinstance(node, ast.AsyncFunctionDef)
                          and node.name == 'publish_step')
        preview = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                       and node.name == '_send_encoded_preview_message')
        retry = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                     and node.name == '_telegram_call_with_retry')
        self.album = [self.message(11), self.message(12)]
        self.bot = SimpleNamespace(
            send_media_group=AsyncMock(return_value=self.album),
            send_photo=AsyncMock(return_value=self.message(11)),
            send_message=AsyncMock(return_value=self.message(13)),
        )
        self.ns = dict(
            Message=object, Any=object, SimpleNamespace=SimpleNamespace,
            asyncio=asyncio, ENCODED_FORWARD_SEND_LOCK=TaskReentrantLock(),
            TelegramNetworkError=TelegramNetworkError,
            TelegramBadRequest=TelegramBadRequest, TelegramForbiddenError=TelegramForbiddenError,
            TelegramRetryAfter=TelegramRetryAfter, BufferedInputFile=BufferedInputFile,
            InputMediaPhoto=InputMediaPhoto, bot=self.bot, TERMINAL_CHANNEL_ID=-100,
            batch_view_store=SimpleNamespace(record=AsyncMock()),
            submission_state={}, batch_id='batch',
            received_media_store=SimpleNamespace(save_submission=AsyncMock()),
        )
        exec(compile(ast.Module(body=[checkpoint, preview, retry], type_ignores=[]), str(source), 'exec'), self.ns)

        async def publish_call(label, operation):
            return await self.ns['publish_step'](f'{label}:-100',
                lambda: self.ns['_telegram_call_with_retry'](
                    label, operation, max_attempts=1, retry_network=False))

        self.publish_call = publish_call
        self.settings = dict(
            preview_payloads=[(b'preview-1', '1.jpg'), (b'preview-2', '2.jpg')],
            batch_id='batch', user_id=7, chat_id=-100,
            display_text='resource description', display_keyboard='keyboard',
        )

    @staticmethod
    def message(mid):
        return SimpleNamespace(message_id=mid, chat=SimpleNamespace(id=-100),
                               photo=[SimpleNamespace(file_id=f'photo-{mid}')])

    async def send(self):
        return await self.ns['_send_encoded_preview_message'](
            self.settings, publish_call=self.publish_call)

    async def test_album_continues_to_text_and_buttons(self):
        sent = await self.send()
        self.assertEqual(sent.message_id, 13)
        self.bot.send_media_group.assert_awaited_once()
        self.ns['batch_view_store'].record.assert_awaited_once_with('batch', 7)
        self.bot.send_message.assert_awaited_once_with(
            chat_id=-100, message_thread_id=None, text='resource description',
            reply_markup='keyboard', parse_mode='HTML', reply_to_message_id=12)
        saved = self.ns['submission_state']['publish_steps']['1:send preview album:-100']
        self.assertEqual([m['message_id'] for m in saved['messages']], [11, 12])

    async def test_text_failure_retry_restores_album_list_without_resending(self):
        self.bot.send_message.side_effect = TelegramRetryAfter(
            SendMessage(chat_id=-100, text='test'), 'rate limit', retry_after=1)
        with self.assertRaises(TelegramRetryAfter):
            await self.send()
        # Simulate reloading the persisted JSON in a fresh retry.
        self.ns['submission_state'] = json.loads(json.dumps(self.ns['submission_state']))
        self.bot.send_message.side_effect = None
        await self.send()
        self.bot.send_media_group.assert_awaited_once()
        self.assertEqual(self.bot.send_message.await_count, 2)
        self.assertEqual(self.bot.send_message.await_args.kwargs['reply_to_message_id'], 12)

    async def test_completed_album_and_text_are_not_sent_again(self):
        await self.send()
        self.ns['submission_state'] = json.loads(json.dumps(self.ns['submission_state']))
        sent = await self.send()
        self.assertEqual(sent.message_id, 13)
        self.bot.send_media_group.assert_awaited_once()
        self.bot.send_message.assert_awaited_once()

    async def test_legacy_single_message_checkpoint_remains_supported(self):
        self.settings['preview_payloads'] = [(b'preview', '1.jpg')]
        self.ns['submission_state'] = {'publish_steps': {
            '1:send preview photo:-100': {'message_id': 11, 'chat_id': -100, 'photos': ['cached-photo']},
        }}
        sent = await self.send()
        self.assertEqual(sent.message_id, 11)
        self.assertEqual(sent.photo[0].file_id, 'cached-photo')
        self.bot.send_photo.assert_not_awaited()
        self.bot.send_message.assert_not_awaited()

    async def test_competing_send_waits_until_album_and_text_finish(self):
        events = []
        album_started, release_album = asyncio.Event(), asyncio.Event()

        async def send_album(**kwargs):
            events.append('album')
            album_started.set()
            await release_album.wait()
            return self.album

        async def send_text(**kwargs):
            events.append('text')
            return self.message(13)

        async def send_other():
            events.append('other')

        self.bot.send_media_group.side_effect = send_album
        self.bot.send_message.side_effect = send_text
        publishing = asyncio.create_task(self.send())
        await asyncio.wait_for(album_started.wait(), timeout=1)
        competing = asyncio.create_task(self.ns['_telegram_call_with_retry']('other', send_other))
        await asyncio.sleep(0)
        self.assertFalse(competing.done())
        release_album.set()
        await asyncio.wait_for(asyncio.gather(publishing, competing), timeout=1)
        self.assertEqual(events, ['album', 'text', 'other'])

    async def test_cancelled_album_sequence_releases_lock(self):
        recording = asyncio.Event()

        async def block_record(*args):
            recording.set()
            await asyncio.Event().wait()

        self.ns['batch_view_store'].record.side_effect = block_record
        publishing = asyncio.create_task(self.send())
        await asyncio.wait_for(recording.wait(), timeout=1)
        publishing.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await publishing
        self.bot.send_message.assert_not_awaited()
        other = AsyncMock(return_value='sent')
        result = await asyncio.wait_for(self.ns['_telegram_call_with_retry']('other', other), timeout=1)
        self.assertEqual(result, 'sent')
