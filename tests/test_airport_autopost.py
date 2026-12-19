"""Autopost routing and retry contracts with real SQLite stores and fake Telegram I/O."""
from contextlib import contextmanager
import asyncio
import hashlib
import json
import secrets
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from aiogram.types import Message
from config import MAX_HP_CAPACITY_MINUTES
from tests import test_airport_database as database_tests


class AutopostTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await database_tests.AirportDatabaseTests.asyncSetUp(self)
        self.ns.update(
            json=json, hashlib=hashlib, secrets=secrets, Message=Message,
            TelegramBadRequest=database_tests.TelegramBadRequest,
            TelegramForbiddenError=database_tests.TelegramForbiddenError,
            TelegramRetryAfter=database_tests.TelegramRetryAfter,
            MAX_HP_CAPACITY_MINUTES=MAX_HP_CAPACITY_MINUTES,
            PHOTO_UPLOAD_EXTEND_MINUTES=10, VIDEO_UPLOAD_EXTEND_MINUTES=20,
            OTHERS_UPLOAD_EXTEND_MINUTES=30, MAX_BATCH_MEDIA=10,
            UPLOAD_SESSIONS={}, ENCODER_UI_STATE={}, AUTOPOST_ALBUMS={},
            USER_MEDIA_LOCKS={}, SUBMISSION_LOCKS={}, SUBMISSION_TASKS={},
            PENDING_THUMBNAIL_TASKS={}, ENCODED_SEND_TASKS=set(),
            DEFAULT_TAG_CHOICES=[], PENDING_AIRPORT_JOIN_INVITES={},
            _on_manual_media=AsyncMock(), _notify_duty_free_new_batch=AsyncMock(),
            _record_batch_channel_location=AsyncMock(),
            _forward_encoded_if_whitelisted=AsyncMock(return_value={
                'ok': True, 'channel_chat_id': -100, 'channel_message_id': 12,
            }),
            _build_token_and_encoded=lambda state: ('token', json.dumps([i['file_id'] for i in state['items']]), {}),
            _extract_media_info=lambda m: ('video', str(m.message_id)),
            _extract_media_unique_id=lambda m: str(m.message_id),
            _extract_preview_info=lambda *args: {},
            _extract_media_metadata=lambda *args: {'duration': 60},
            _prepare_queued_media_thumbnail=AsyncMock(),
            MediaForwardTask=lambda **kw: SimpleNamespace(**kw),
        )
        database_tests.load_functions({
            '_parse_autopost_caption', '_autopost_batch_id', '_run_autopost',
            '_flush_autopost_album', '_collect_autopost_media', 'cmd_autopost_retry',
            '_build_batch_state', '_normalize_tag_list', '_ordered_tags',
            '_process_queued_media', '_wait_for_pending_thumbnails', '_submit_encoded',
            '_send_encoded_snapshot', 'on_media',
        }, self.ns)
        self.env = patch.dict('os.environ', USERBOT_ENABLED='false')
        self.env.start()
        self.addCleanup(self.env.stop)

    def message(self, mid=1, caption='{"action":"autopost"}', group=None):
        return SimpleNamespace(
            message_id=mid, chat=SimpleNamespace(id=7), from_user=SimpleNamespace(id=7),
            caption=caption, media_group_id=group, has_protected_content=False,
            reply=AsyncMock(),
            model_dump=lambda **kwargs: {
                'message_id': mid, 'date': 0, 'chat': {'id': 7, 'type': 'private'},
                'from': {'id': 7, 'is_bot': False, 'first_name': 'user'},
                'caption': caption, 'media_group_id': group,
                'video': {'file_id': str(mid), 'file_unique_id': str(mid), 'width': 10, 'height': 10, 'duration': 60},
            },
        )

    @contextmanager
    def album_clock(self):
        self.album_release = asyncio.Event()

        async def wait_for_collection(_delay):
            await self.album_release.wait()

        with patch('asyncio.sleep', new=AsyncMock(side_effect=wait_for_collection)) as sleep:
            yield sleep
        self.album_release = None

    async def settle(self):
        if getattr(self, 'album_release', None) is not None:
            self.album_release.set()
        while self.ns['ENCODED_SEND_TASKS']:
            results = await asyncio.gather(*list(self.ns['ENCODED_SEND_TASKS']), return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    raise result

    async def upload(self, message):
        await self.ns['on_media'](message)
        await self.settle()
        return await self.stores.received_media.get_submission(self.ns['_autopost_batch_id'](message))

    async def retry(self, message, batch_id):
        message.text = '/autopost_retry ' + batch_id
        await self.ns['cmd_autopost_retry'](message)
        await self.settle()

    def test_parser_defaults_and_strict_types(self):
        parse = self.ns['_parse_autopost_caption']
        self.assertEqual(parse('{"action":"autopost"}'), {'batch_content': '', 'tag_dic': []})
        for text in ('', '{', '[]', '{"description":1}', '{"action":"other"}'):
            self.assertIsNone(parse(text))
        for field in ({'description': None}, {'tag': 'movie'}, {'tag': [1]}, {'tag': None}):
            with self.subTest(field=field), self.assertRaises(ValueError):
                parse(json.dumps({'action': 'autopost', **field}))
        result = parse('{"action":"autopost","tag":[" 剧情 ","剧情","电影"],"anonymous":false}')
        self.assertEqual(result['tag_dic'], ['剧情', '电影'])
        self.assertNotIn('anonymous', result)

    async def test_single_defaults_no_manual_session_or_buttons(self):
        message = self.message()
        state = await self.upload(message)
        self.assertTrue(state['anonymous'])
        for key in ('no_forward', 'if_spoiler', 'flash_seconds'):
            self.assertFalse(state[key])
        self.assertEqual(state['valid_mode'], 'perm')
        self.assertEqual(state['batch_content'], '')
        self.assertEqual(state['selected_tags'], [])
        self.assertTrue(state['accepted'])
        self.assertTrue(state['reward_done'])
        self.assertEqual(self.ns['UPLOAD_SESSIONS'], {})
        self.assertEqual(self.ns['ENCODER_UI_STATE'], {})
        self.assertEqual(self.bot.send_message.await_count, 1)
        notification = self.bot.send_message.await_args.kwargs
        self.assertIn(state['batch_id'], notification['text'])
        self.assertNotIn('reply_markup', notification)

    async def test_description_for_ordinary_user_and_separate_single_batches(self):
        first = await self.upload(self.message(caption=json.dumps({'action': 'autopost', 'description': 'x' * 21})))
        second = await self.upload(self.message(2))
        self.assertEqual(first['batch_content'], 'x' * 21)
        self.assertNotEqual(first['batch_id'], second['batch_id'])
        user = await self.stores.users.get(7)
        self.assertEqual(user.expire_timestamp, database_tests.NOW + 60 * 60)

    async def test_album_out_of_order_uses_first_valid_config_without_merging(self):
        messages = [self.message(30, '{"action":"autopost","description":"later","tag":["later"]}', 'album'),
                    self.message(10, None, 'album'),
                    self.message(20, '{"action":"autopost"}', 'album')]
        with self.album_clock() as sleep:
            for member in messages:
                await self.ns['on_media'](member)
            self.ns['_on_manual_media'].assert_not_awaited()
            await self.settle()
            self.assertTrue(sleep.await_args_list)
            self.assertTrue(all(call.args == (2,) for call in sleep.await_args_list))
        state = await self.stores.received_media.get_submission(self.ns['_autopost_batch_id'](messages[0]))
        self.assertEqual([i['source_message_id'] for i in state['items']], [10, 20, 30])
        self.assertEqual(state['batch_content'], '')
        self.assertEqual(state['selected_tags'], [])
        self.assertEqual(self.ns['_forward_encoded_if_whitelisted'].await_count, 1)

    async def test_album_only_middle_caption_triggers_all_members(self):
        messages = [self.message(1, None, 'a'), self.message(2, '{"action":"autopost"}', 'a'),
                    self.message(3, None, 'a')]
        with self.album_clock():
            for member in messages:
                await self.ns['on_media'](member)
            await self.settle()
        state = await self.stores.received_media.get_submission(self.ns['_autopost_batch_id'](messages[0]))
        self.assertEqual(len(state['items']), 3)

    async def test_manual_album_and_invalid_auto_album_are_buffered(self):
        for caption, manual in ((None, True), ('{"action":"autopost","tag":1}', False)):
            self.ns['_on_manual_media'].reset_mock()
            messages = [self.message(1, caption, str(manual)), self.message(2, None, str(manual))]
            with self.album_clock():
                for member in messages:
                    await self.ns['on_media'](member)
                self.ns['_on_manual_media'].assert_not_awaited()
                await self.settle()
            self.assertEqual(self.ns['_on_manual_media'].await_count, 2 if manual else 0)
            if not manual:
                messages[0].reply.assert_awaited_once()

    async def test_invalid_config_never_uses_manual_upload(self):
        message = self.message(caption='{"action":"autopost","description":42}')
        self.assertIsNone(await self.upload(message))
        message.reply.assert_awaited_once()
        self.ns['_on_manual_media'].assert_not_awaited()
        for caption in ('invalid json', '{"action":"manual"}'):
            await self.ns['on_media'](self.message(caption=caption))
        self.assertEqual(self.ns['_on_manual_media'].await_count, 2)

    async def test_dedup_partial_all_and_redelivery(self):
        message = self.message()
        state = await self.upload(message)
        await self.upload(message)
        self.ns['_forward_encoded_if_whitelisted'].assert_awaited_once()
        await self.ns['_run_autopost']([self.message(), self.message(2)], {})
        await self.settle()
        # Same message identity is a redelivery. Use a new album for a partial duplicate.
        members = [self.message(1, group='new'), self.message(2, group='new')]
        await self.ns['_run_autopost'](members, {})
        await self.settle()
        last_items = self.ns['_forward_encoded_if_whitelisted'].await_args.args[3]
        self.assertEqual([i['file_unique_id'] for i in last_items], ['2'])
        duplicate = self.message(2, group='all')
        await self.ns['_run_autopost']([duplicate], {})
        duplicate.reply.assert_awaited_once()
        self.assertIn('全部重复', duplicate.reply.await_args.args[0])
        self.assertTrue(state['reward_done'])

    async def test_registration_failure_retry_does_not_republish_or_reward_early(self):
        self.ns['_record_batch_channel_location'].side_effect = RuntimeError('database unavailable')
        message = self.message()
        state = await self.upload(message)
        self.assertFalse(state.get('accepted', False))
        self.assertIsNone(await self.stores.users.get(7))
        self.ns['_record_batch_channel_location'].side_effect = None
        await self.retry(message, state['batch_id'])
        self.ns['_forward_encoded_if_whitelisted'].assert_awaited_once()
        state = await self.stores.received_media.get_submission(state['batch_id'])
        self.assertTrue(state['reward_done'])
        self.assertEqual(state['send_status'], 'idle')

    async def test_reward_failure_retry_only_retries_reward(self):
        message = self.message()
        original = self.stores.users.extend_minutes
        with patch.object(self.stores.users, 'extend_minutes', new=AsyncMock(side_effect=RuntimeError('offline'))):
            state = await self.upload(message)
        self.assertTrue(state['accepted'])
        self.assertFalse(state.get('reward_done', False))
        await self.retry(message, state['batch_id'])
        expiration = (await self.stores.users.get(7)).expire_timestamp
        await self.retry(message, state['batch_id'])
        self.assertEqual((await self.stores.users.get(7)).expire_timestamp, expiration)
        self.ns['_forward_encoded_if_whitelisted'].assert_awaited_once()
        self.assertEqual(original.__self__, self.stores.users)

    async def test_reward_key_is_atomic_under_concurrent_retries(self):
        await asyncio.gather(*(self.stores.users.extend_minutes(7, 20, reward_key='same') for _ in range(5)))
        self.assertEqual((await self.stores.users.get(7)).expire_timestamp, database_tests.NOW + 1200)

    async def test_limit_and_duplicate_submit(self):
        message = self.message(group='limit')
        await self.ns['_run_autopost']([self.message(i, group='limit') for i in range(1, 13)], {})
        state = await self.stores.received_media.get_submission(self.ns['_autopost_batch_id'](message))
        with self.assertRaisesRegex(ValueError, '正在送出'):
            await self.ns['_submit_encoded'](None, dict(state))
        await self.settle()
        self.assertEqual(len(self.ns['_forward_encoded_if_whitelisted'].await_args.args[3]), 10)

    async def test_failed_publish_is_not_accepted_and_retries_same_batch(self):
        self.ns['_forward_encoded_if_whitelisted'].return_value = {'ok': False, 'reason': 'rate_limited'}
        message = self.message()
        state = await self.upload(message)
        self.assertFalse(await self.stores.received_media.is_accepted('1'))
        self.assertIsNone(await self.stores.users.get(7))
        self.ns['_forward_encoded_if_whitelisted'].return_value = {'ok': True, 'channel_chat_id': -100, 'channel_message_id': 12}
        await self.retry(message, state['batch_id'])
        self.assertEqual(self.ns['_forward_encoded_if_whitelisted'].await_args.args[1], state['batch_id'])
        self.assertTrue(await self.stores.received_media.is_accepted('1'))

    async def test_reward_commit_survives_checkpoint_loss(self):
        message = self.message()
        state = await self.upload(message)
        expiration = (await self.stores.users.get(7)).expire_timestamp
        state.pop('reward_done')
        state.pop('reward_result')
        state['send_status'] = 'failed'
        await self.stores.received_media.save_submission(state['batch_id'], state)
        await self.retry(message, state['batch_id'])
        self.assertEqual((await self.stores.users.get(7)).expire_timestamp, expiration)
        saved = await self.stores.received_media.get_submission(state['batch_id'])
        self.assertTrue(saved['reward_done'])
        self.assertIn('20', saved['reward_result'])

    async def test_first_invalid_album_config_does_not_hide_first_valid_config(self):
        messages = [self.message(1, '{"action":"autopost","tag":null}', 'a'),
                    self.message(2, '{"action":"autopost","description":"first"}', 'a'),
                    self.message(3, '{"action":"autopost","description":"later"}', 'a')]
        with self.album_clock():
            for message in reversed(messages):
                await self.ns['on_media'](message)
            await self.settle()
        state = await self.stores.received_media.get_submission(self.ns['_autopost_batch_id'](messages[0]))
        self.assertEqual(state['batch_content'], 'first')

    async def test_uncertain_publish_requires_reconciliation(self):
        message = self.message()
        state = self.ns['_build_batch_state'](7, {'items': [{'file_id': 'x', 'file_type': 'video'}]})
        state.update(autopost=True, batch_id='uncertain', publication_started=True)
        await self.stores.received_media.save_submission('uncertain', state)
        await self.retry(message, 'uncertain')
        self.ns['_forward_encoded_if_whitelisted'].assert_not_awaited()
        self.assertIn('管理员核查', message.reply.await_args.args[0])

    async def test_preparation_failure_retries_original_messages_and_batch(self):
        message = self.message()
        self.ns['_prepare_queued_media_thumbnail'].side_effect = RuntimeError('thumbnail unavailable')
        state = await self.upload(message)
        self.assertEqual(state['stage'], 'preparing')
        self.ns['_forward_encoded_if_whitelisted'].assert_not_awaited()
        self.ns['_prepare_queued_media_thumbnail'].side_effect = None
        await self.retry(message, state['batch_id'])
        saved = await self.stores.received_media.get_submission(state['batch_id'])
        self.assertEqual(saved['stage'], 'ready')
        self.assertTrue(saved['reward_done'])
        self.assertEqual(self.ns['_forward_encoded_if_whitelisted'].await_args.args[1], state['batch_id'])
