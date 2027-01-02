"""Concurrency contracts for airport recovery without running the Telegram entrypoint."""
import ast
import asyncio
from contextlib import nullcontext
from pathlib import Path
import secrets
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from utils.backup_scheduler import BackupScheduler
from utils.airport_recovery_log import RecoveryLog
from utils.airport_factory import factory_targets

SOURCE = Path(__file__).resolve().parents[1] / 'main_airport.py'
TREE = ast.parse(SOURCE.read_text())


def load(names, namespace):
    namespace.setdefault("RecoveryLog", RecoveryLog)
    namespace.setdefault("factory_targets", factory_targets)
    nodes = [node for node in TREE.body
             if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), 'exec'), namespace)


class BackupScopeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.bot = SimpleNamespace(id=101, get_me=AsyncMock(return_value=SimpleNamespace(id=101, username='main')))
        self.ns = dict(asyncio=asyncio, Bot=object, secrets=secrets, nullcontext=nullcontext,
                       BACKUP_FORWARD_SEND_LOCK=asyncio.Lock(), RUNWAY_POLL_LOCKS={},
                       BACKUP_MAN_REPLY_TIMEOUT_SECONDS=1, bot=self.bot, BOT_NAME='main')
        load({'_forward_userbot_media', '_runway_poll_lock'}, self.ns)

    async def test_main_bot_waiter_cannot_be_overwritten_by_another_forward(self):
        first_started, release_first = asyncio.Event(), asyncio.Event()
        calls = []

        async def forward(chat_id, mid, destination, **kwargs):
            calls.append(mid)
            if mid == 1:
                first_started.set()
                await release_first.wait()
            self.ns['BACKUP_MAN_PENDING_REPLY'].set_result(f'file-{mid}')

        userbot = SimpleNamespace(user_id=55, forward_stored_message=forward)
        send = self.ns['_forward_userbot_media']
        first = asyncio.create_task(send(userbot, self.bot, 'a', 101, 1))
        await asyncio.wait_for(first_started.wait(), 1)
        waiter = self.ns['BACKUP_MAN_PENDING_REPLY']
        second = asyncio.create_task(send(userbot, self.bot, 'b', 101, 2))
        await asyncio.sleep(0)
        self.assertIs(self.ns['BACKUP_MAN_PENDING_REPLY'], waiter)
        self.assertEqual(calls, [1])
        release_first.set()
        self.assertEqual(await asyncio.wait_for(asyncio.gather(first, second), 1), ['file-1', 'file-2'])
        self.assertFalse(self.ns['BACKUP_FORWARD_SEND_LOCK'].locked())
        self.assertIsNone(self.ns['BACKUP_MAN_PENDING_REPLY'])

    async def test_cancellation_cleans_up_main_bot_waiter_and_lock(self):
        started = asyncio.Event()

        async def forward(*args, **kwargs):
            started.set()
            await asyncio.Event().wait()

        userbot = SimpleNamespace(user_id=55, forward_stored_message=forward)
        task = asyncio.create_task(self.ns['_forward_userbot_media'](userbot, self.bot, 'a', 101, 1))
        await asyncio.wait_for(started.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.ns['BACKUP_FORWARD_SEND_LOCK'].locked())
        self.assertIsNone(self.ns['BACKUP_MAN_PENDING_REPLY'])

    async def test_dynamic_bot_exchange_waits_for_its_shared_poll_lock(self):
        dynamic = SimpleNamespace(id=202, get_me=AsyncMock(return_value=SimpleNamespace(id=202, username='dynamic')))
        userbot = SimpleNamespace(user_id=55, forward_stored_message=AsyncMock())
        self.ns['_wait_for_userbot_media_with_bot'] = AsyncMock(return_value='file')
        lock = self.ns['_runway_poll_lock'](dynamic)
        async with lock:
            task = asyncio.create_task(self.ns['_forward_userbot_media'](userbot, dynamic, 'a', 101, 1))
            await asyncio.sleep(0)
            userbot.forward_stored_message.assert_not_awaited()
        self.assertEqual(await asyncio.wait_for(task, 1), 'file')

    async def test_background_upload_does_not_block_ready_delivery_or_foreground(self):
        started, delivered, stopped = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def upload(*args):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        async def next_delivery(*args):
            await started.wait()
            return None if delivered.is_set() else {'delivery_id': 'waiting'}

        async def resume(*args):
            self.assertFalse(self.ns['BACKUP_FORWARD_SEND_LOCK'].locked())
            delivered.set()

        async def timed_upload(coro, timeout):
            self.assertEqual(timeout, 240)
            return await asyncio.wait_for(coro, timeout)

        self.ns['asyncio'] = SimpleNamespace(
            TaskGroup=asyncio.TaskGroup, sleep=asyncio.sleep, wait_for=timed_upload)
        self.ns.update(
            BACKUP_JOB_SCHEDULER=BackupScheduler(), MEDIA_FORWARD_INTERVAL_SECONDS=1,
            received_media_store=SimpleNamespace(
                next_delivery=next_delivery, reserve_backup=AsyncMock(return_value={'job': 1})),
            _upload_userbot_backup=upload, _resume_userbot_delivery=resume)
        load({'_userbot_backup_worker', '_userbot_backup_upload_worker', '_userbot_delivery_worker'}, self.ns)
        worker = asyncio.create_task(self.ns['_userbot_backup_worker'](SimpleNamespace(user_id=55)))
        try:
            await asyncio.wait_for(started.wait(), 1)
            await asyncio.wait_for(delivered.wait(), 1)
            self.assertFalse(self.ns['BACKUP_FORWARD_SEND_LOCK'].locked())
            async with self.ns['BACKUP_JOB_SCHEDULER'].foreground():
                self.assertFalse(worker.done())
        finally:
            worker.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await worker
        self.assertTrue(stopped.is_set())

    async def test_x_man_uses_the_same_dynamic_bot_poll_lock(self):
        dynamic = SimpleNamespace(id=202, send_message=AsyncMock(return_value=SimpleNamespace(message_id=1)))
        self.ns.update(
            X_MAN_REQUEST_LOCK=asyncio.Lock(), X_MAN_REPLY_TIMEOUT_SECONDS=1,
            SharedConfig={'x_man_bot_id': 11},
            _wait_for_x_man_reply_with_bot=AsyncMock(return_value='file'))
        load({'_request_x_man'}, self.ns)
        async with self.ns['_runway_poll_lock'](dynamic):
            task = asyncio.create_task(self.ns['_request_x_man']('uid', dynamic))
            await asyncio.sleep(0)
            dynamic.send_message.assert_not_awaited()
        self.assertEqual(await asyncio.wait_for(task, 1), 'file')
        self.ns['_wait_for_x_man_reply_with_bot'].assert_awaited_once()

    async def test_tagged_upload_observers_do_not_consume_each_others_receipts(self):
        from telethon_userbot import TelethonUserbot
        handlers = []
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        userbot.client = SimpleNamespace(
            add_event_handler=lambda handler, event: handlers.append(handler),
            remove_event_handler=lambda handler: handlers.remove(handler))
        async with userbot.observe_bot_upload(101, 'tag-one', None) as first:
            async with userbot.observe_bot_upload(101, 'tag-two', None) as second:
                event = SimpleNamespace(is_private=True, sender_id=101, chat_id=101, id=11,
                                        input_chat=None, message=SimpleNamespace(media=object(), raw_text='tag-one'))
                for handler in handlers:
                    await handler(event)
                self.assertEqual(first.result(), (101, 11))
                self.assertFalse(second.done())
                event.id, event.message.raw_text = 12, 'tag-two'
                for handler in handlers:
                    await handler(event)
                self.assertEqual(second.result(), (101, 12))
        self.assertEqual(handlers, [])

    async def test_backup_uploader_yields_to_ordinary_jobs_after_five_user_jobs(self):
        jobs = [{'has_waiting_delivery': True}] * 5 + [{'has_waiting_delivery': False}]

        async def reserve(*args, **kwargs):
            if not jobs:
                raise asyncio.CancelledError
            return jobs.pop(0)

        self.ns.update(
            asyncio=SimpleNamespace(wait_for=asyncio.wait_for, sleep=AsyncMock()),
            BACKUP_JOB_SCHEDULER=BackupScheduler(), MEDIA_FORWARD_INTERVAL_SECONDS=1,
            received_media_store=SimpleNamespace(reserve_backup=AsyncMock(side_effect=reserve)),
            _upload_userbot_backup=AsyncMock())
        load({'_userbot_backup_upload_worker'}, self.ns)
        with self.assertRaises(asyncio.CancelledError):
            await self.ns['_userbot_backup_upload_worker'](SimpleNamespace(user_id=55))
        calls = self.ns['received_media_store'].reserve_backup.await_args_list
        self.assertEqual([call.kwargs['prefer_user_deliveries'] for call in calls[:6]], [True] * 5 + [False])
