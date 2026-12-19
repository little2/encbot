import ast
import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from utils.airport_async_stores import create_airport_stores
from utils.backup_scheduler import BackupScheduler

SOURCE = Path(__file__).resolve().parents[1] / 'main_airport.py'


def load(name, namespace):
    node = next(n for n in ast.parse(SOURCE.read_text()).body
                if isinstance(n, ast.AsyncFunctionDef) and n.name == name)
    node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), 'exec'), namespace)
    return namespace[name]


class RecoveryProgressTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / 'progress.sqlite3'
        self.stores = await create_airport_stores(backend='sqlite', sqlite_path=self.path)
        self.addAsyncCleanup(self.stores.close)
        self.bot = SimpleNamespace(id=33, send_message=AsyncMock(), edit_message_text=AsyncMock())
        self.ns = dict(asyncio=asyncio, received_media_store=self.stores.received_media,
                       RECOVERY_NOTICE_LOCK=asyncio.Lock(), bot=self.bot,
                       app_now=lambda: datetime.now(timezone.utc),
                       _forward_userbot_media=AsyncMock(return_value='file'),
                       _send_media_with_bot=AsyncMock(return_value=SimpleNamespace()))
        load('_update_recovery_notice_from_store', self.ns)

    async def test_background_outcomes_refresh_original_notice_once(self):
        store = self.stores.received_media
        for index, outcome in enumerate(('failed', 'uncertain', 'sent'), 1):
            with self.subTest(outcome=outcome):
                request = f'request-{index}'
                key = request + '.2'
                await store.record_recovery_progress(request + '.1', 7, 99, 2, 'sent')
                await store.record_recovery_progress(key, 7, 99, 2, 'waiting')
                item = dict(file_unique_id=f'uid-{index}', file_id='file', file_type='video',
                            _delivery=dict(id=key, runway_id=33, receiver_id=7, minutes=5,
                                           deadline=253402214400))
                await store.reserve_backup(33, 44, item)
                if outcome == 'uncertain':
                    self.assertTrue(await store.claim_delivery(key))
                async with self.stores._database.transaction() as conn:
                    row = dict(await conn.fetchrow('SELECT * FROM userbot_delivery WHERE delivery_id=$1', key))
                row.update(chat_id=None if outcome == 'failed' else 55, message_id=100)
                resume = load('_resume_userbot_delivery', self.ns)
                self.bot.edit_message_text.reset_mock()
                self.bot.send_message.reset_mock()
                await resume(SimpleNamespace(), row)
                expected = '已恢复并送达：2 班；暂未恢复：0 班' if outcome == 'sent' else '已恢复并送达：1 班；暂未恢复：1 班'
                edit = self.bot.edit_message_text.await_args.kwargs
                self.assertEqual((edit['chat_id'], edit['message_id']), (7, 99))
                self.assertIn(expected, edit['text'])
                notification = self.bot.send_message.await_args.args[1]
                self.assertIn('已退回本项飞行期限' if outcome != 'sent' else '已送达', notification)
                await resume(SimpleNamespace(), row)
                self.assertEqual(self.bot.edit_message_text.await_count, 1)
                self.assertEqual(self.bot.send_message.await_count, 1)

    async def test_foreground_refund_counts_failure_and_waiting_is_not_final_success(self):
        notice = SimpleNamespace(chat=SimpleNamespace(id=7), message_id=99, edit_text=AsyncMock())
        self.bot.send_message.return_value = notice
        self.ns.update(
            Message=object, Any=object, Bot=object, os=os,
            TelegramFileId=SimpleNamespace(sending_type=lambda kind, file_id: kind),
            _normalize_receiver_chat_id=lambda receiver, **kwargs: receiver,
            _album_kind=lambda kind: None, BACKUP_JOB_SCHEDULER=BackupScheduler(),
            MEDIA_VIEW_CONSUMPTION_MINUTES=5,
        )
        send_all = load('_send_all_media_with_bot', self.ns)
        for refunded in (False, True):
            async def recover(item, *args, **kwargs):
                item['_delivery_waiting'] = True
                item['_delivery_refunded'] = refunded
            self.ns['_request_backup_man'] = recover
            data = dict(items=[dict(file_type='video', file_unique_id='uid')],
                        _request_id=f'foreground-{refunded}', _deadline=253402214400)
            with patch.dict(os.environ, USERBOT_ENABLED='true'):
                await send_all(SimpleNamespace(from_user=None), data, 7, self.bot)
            text = self.bot.edit_message_text.await_args.kwargs['text']
            self.assertIn(f'暂未恢复：{int(refunded)} 班', text)
            if not refunded:
                self.assertIn('等待送达确认', text)
                self.assertNotIn('✅ 班机调度结束', text)

    async def test_progress_survives_database_reopen(self):
        await self.stores.received_media.record_recovery_progress('restart.1', 7, 99, 1, 'uncertain')
        await self.stores.close()
        self.stores = await create_airport_stores(backend='sqlite', sqlite_path=self.path)
        self.addAsyncCleanup(self.stores.close)
        self.ns['received_media_store'] = self.stores.received_media
        await self.ns['_update_recovery_notice_from_store']('restart.1', '已退回本项飞行期限')
        self.assertIn('暂未恢复：1 班', self.bot.edit_message_text.await_args.kwargs['text'])
