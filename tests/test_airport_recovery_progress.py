import ast
import asyncio
from contextlib import asynccontextmanager, nullcontext, redirect_stdout
from datetime import datetime, timezone
from io import StringIO
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
from typing import Awaitable, Callable
import unittest
from unittest.mock import AsyncMock, patch

from utils.airport_async_stores import create_airport_stores
from utils.backup_scheduler import BackupScheduler
from utils.airport_recovery_log import RecoveryLog

SOURCE = Path(__file__).resolve().parents[1] / 'main_airport.py'


def load(name, namespace):
    namespace.setdefault("RecoveryLog", RecoveryLog)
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

    async def test_background_delivery_uses_the_original_managed_runway(self):
        store = self.stores.received_media
        opened = []

        @asynccontextmanager
        async def use(token):
            opened.append(token)
            yield SimpleNamespace(id=int(token.partition(":")[0]))

        self.ns.update(database_stores=self.stores, SEND_BOT_CACHE=SimpleNamespace(use=use))
        resume = load("_resume_userbot_delivery", self.ns)
        for runway_id, category, status, token, expected in (
            (201, "runway", "used", "201:rotated", "sent"),
            (202, "vip_runway", "used", "202:current", "sent"),
            (203, "runway", "frozen", "203:old", "failed"),
            (204, "stock", "used", "204:stock", "failed"),
            (205, "runway", "used", "201:other-runway", "failed"),
            (206, "runway", "used", "", "failed"),
            (207, None, None, None, "failed"),
        ):
            with self.subTest(runway_id=runway_id):
                key = f"flight-{runway_id}.1"
                job = await store.reserve_backup(33, 44, dict(
                    file_unique_id=key, file_id="file", file_type="video",
                    _delivery=dict(id=key, runway_id=runway_id, receiver_id=7, minutes=5, deadline=253402214400),
                ))
                await store.complete_backup(job, 55, runway_id)
                if category is not None:
                    async with self.stores._database.transaction(write=True) as conn:
                        await conn.execute("""INSERT INTO managed_bots
                            (bot_id, bot_token, bot_username, bot_category, bot_status, created_at, updated_at)
                            VALUES ($1,$2,'testbot',$3,$4,1,1)""", runway_id, token, category, status)
                opened.clear()
                self.ns["_send_media_with_bot"].reset_mock()
                await resume(SimpleNamespace(), await store.next_delivery(33, 44))
                async with self.stores._database.transaction() as conn:
                    result = await conn.fetchrow("SELECT status FROM userbot_delivery WHERE delivery_id=$1", key)
                self.assertEqual(result["status"], expected)
                self.assertEqual(opened, [token] if expected == "sent" else [])
                if expected == "sent":
                    self.ns["_send_media_with_bot"].assert_awaited_once_with(
                        SimpleNamespace(id=runway_id), "video", "file", 7, False, False)
                else:
                    self.ns["_send_media_with_bot"].assert_not_awaited()

    async def test_progress_survives_database_reopen(self):
        await self.stores.received_media.record_recovery_progress('restart.1', 7, 99, 1, 'uncertain')
        await self.stores.close()
        self.stores = await create_airport_stores(backend='sqlite', sqlite_path=self.path)
        self.addAsyncCleanup(self.stores.close)
        self.ns['received_media_store'] = self.stores.received_media
        await self.ns['_update_recovery_notice_from_store']('restart.1', '已退回本项飞行期限')
        self.assertIn('暂未恢复：1 班', self.bot.edit_message_text.await_args.kwargs['text'])

    async def test_failure_prints_only_attempted_methods_for_the_failed_item(self):
        for use_backup in (False, True):
            with self.subTest(use_backup=use_backup):
                await self.check_failed_item(use_backup)

    async def test_partial_album_receipt_identifies_only_the_unconfirmed_item(self):
        self.bot.send_media_group = AsyncMock(return_value=["first"])
        self.ns.update(
            Any=object, Message=object, Bot=object, ENCODED_FORWARD_SEND_LOCK=asyncio.Lock(),
            TelegramFileId=SimpleNamespace(sending_type=lambda kind, file_id: kind),
            _build_input_media=lambda item, **kwargs: item, _album_kind=lambda kind: kind,
            _normalize_receiver_chat_id=lambda receiver, **kwargs: receiver,
        )
        send = load("_send_all_media_with_bot", self.ns)
        data = dict(_request_id="album", items=[dict(file_id=i, file_type="photo") for i in ("a", "b")])
        output = StringIO()
        with redirect_stdout(output):
            sent, skipped = await send(SimpleNamespace(from_user=None), data, 7, self.bot)
        self.assertEqual(sent, ["first"])
        self.assertEqual([item["_item_index"] for item in skipped], [2])
        self.assertIn("送達未確認 album.2 跑道=33\n已嘗試：跑道以相簿傳送\n最後原因：相簿只收到 1/2 項回執", output.getvalue())
        self.assertNotIn("album.1", output.getvalue())

    async def check_failed_item(self, use_backup):
        class Rejected(Exception):
            pass

        @asynccontextmanager
        async def observe(*args):
            yield asyncio.get_running_loop().create_future()

        async def send_media(runway, kind, file_id, *args, **kwargs):
            if file_id == "valid":
                return "delivered"
            raise Rejected("file reference expired")

        notice = SimpleNamespace(chat=SimpleNamespace(id=7), message_id=99, edit_text=AsyncMock())

        async def send_message(chat_id, *args, **kwargs):
            if chat_id in (11, 22):
                self.ns["X_MAN_PENDING_REPLY"].set_result("na")
            return notice

        self.bot.send_message.side_effect = send_message
        self.ns.update(
            Message=object, Any=object, Bot=object, os=os, Callable=Callable, Awaitable=Awaitable,
            TelegramFileId=SimpleNamespace(sending_type=lambda kind, file_id: kind),
            _normalize_receiver_chat_id=lambda receiver, **kwargs: receiver, _album_kind=lambda kind: None,
            _is_invalid_media_reference_error=lambda exc: True, _send_media_with_bot=send_media,
            active_userbot=SimpleNamespace(user_id=44, observe_bot_upload=observe),
            BACKUP_JOB_SCHEDULER=BackupScheduler(), MEDIA_VIEW_CONSUMPTION_MINUTES=5,
            TelegramAPIError=Rejected, TelegramBadRequest=Rejected, TelegramEntityTooLarge=OverflowError,
            TelegramNetworkError=ConnectionError, TelegramServerError=OSError,
            SharedConfig={"x_man_bot_id": 11, "x_man_bot_id2": 22}, _get_stock_bot_settings=AsyncMock(return_value={}),
            nullcontext=nullcontext, X_MAN_REQUEST_LOCK=asyncio.Lock(), X_MAN_REPLY_TIMEOUT_SECONDS=1,
        )
        for name in ("_request_x_man", "_request_stock_backup", "_upload_userbot_backup",
                     "_request_backup_man", "_send_all_media_with_bot", "_resume_userbot_delivery"):
            load(name, self.ns)
        key = f"test-{use_backup}"
        data = dict(_request_id=key, _deadline=253402214400, items=[
            dict(file_type="video", file_id=file_id, file_unique_id=file_id) for file_id in ("valid", "expired")
        ])
        output = StringIO()
        with redirect_stdout(output), patch.dict(os.environ, USERBOT_ENABLED=str(use_backup)):
            sent, skipped = await self.ns["_send_all_media_with_bot"](SimpleNamespace(from_user=None), data, 7, self.bot)
            self.assertEqual(sent, ["delivered"])
            self.assertEqual([item["_item_index"] for item in skipped], [2])
            if use_backup:
                self.assertEqual(skipped[0]["_delivery_state"], "waiting")
                self.assertNotIn("資源取得失敗", output.getvalue())
                await self.stores.close()
                self.stores = await create_airport_stores(backend="sqlite", sqlite_path=self.path)
                self.addAsyncCleanup(self.stores.close)
                self.ns["received_media_store"] = self.stores.received_media
                row = await self.stores.received_media.next_delivery(33, 44)
                await self.ns["_resume_userbot_delivery"](self.ns["active_userbot"], row)
        log = output.getvalue()
        self.assertEqual(log.count("[TAKEOFF] 資源取得失敗"), 1)
        self.assertIn(f"資源取得失敗 {key}.2", log)
        expected = ["跑道使用原始 file_id 傳送", "file reference expired"]
        if use_backup:
            expected += ["停機坪查無備份位置", "塔台上傳遭拒", "沒有配置可用的機庫機器人"]
        else:
            self.assertNotIn("停機坪", log)
            self.assertNotIn("機庫", log)
        expected += ["第二制造厂回覆查無媒體", "原制造厂回覆查無媒體"]
        history = log.split("已嘗試：")[1].splitlines()[0]
        positions = [history.index(step) for step in expected]
        self.assertEqual(positions, sorted(positions))
        self.assertIn("原制造厂回覆查無媒體", log.split("最後原因：")[1])
