import unittest
import tempfile
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from aiogram import Bot
from aiogram.exceptions import TelegramForbiddenError
from aiogram.methods import GetChatMember
from aiogram.types import Update

from shared_config import SharedConfig
from utils.airport_async_stores import batch_store_from_pool, create_airport_stores
from utils.async_stores import blacklist_store_from_pool, create_stores

with patch.object(SharedConfig, "load"):
    import guider


class GuiderMessageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.bot = Bot(token="123456:TEST_TOKEN")
        self.blacklist = SimpleNamespace(is_blocked=AsyncMock(return_value=False))
        self.batches = SimpleNamespace(count_by_uploader=AsyncMock(return_value=7))
        self.database = SimpleNamespace(fetchval=AsyncMock(return_value=False))
        async def fetchval(sql, *params):
            if 'SELECT group_id FROM users' in sql:
                return None
            if 'INSERT INTO users' in sql:
                return params[1]
            if 'SELECT bot_username' in sql:
                return {101: 'zttatai5bot', 104: 'zttower14bot', 109: 'ztrunway2bot'}[params[0]]
            return False
        self.database.fetchval.side_effect = fetchval
        self.request = AsyncMock(return_value=True)
        self.request_patch = patch.object(self.bot.session, "make_request", self.request)
        self.request_patch.start()
        self.membership = AsyncMock(return_value=SimpleNamespace(status='member'))
        self.member_patch = patch.object(Bot, 'get_chat_member', new=self.membership)
        self.member_patch.start()

    async def asyncTearDown(self):
        self.member_patch.stop()
        self.request_patch.stop()
        await self.bot.session.close()

    async def feed_message(self, content, *, sender=True):
        update = Update.model_validate({
            "update_id": 1,
            "message": {
                "message_id": 10,
                "date": 1700000000,
                "chat": {"id": 123, "type": "private"},
                **({"from": {"id": 456, "is_bot": False, "first_name": "Test"}} if sender else {}),
                **content,
            },
        }, context={"bot": self.bot})
        await guider.dp.feed_update(
            self.bot, update, blacklist_store=self.blacklist, batch_store=self.batches,
            database_pool=self.database,
        )

    async def test_newbot_requires_subscription_before_querying_database(self):
        self.membership.return_value = SimpleNamespace(status='left')
        for text in ('/newbot', '/start newbot'):
            with self.subTest(text=text):
                await self.feed_message({'text': text})
                reply = self.request.await_args.args[1]
                self.assertIn('请先关注频道', reply.text)
                self.assertEqual(reply.reply_markup.inline_keyboard[0][0].url,
                                 'https://t.me/+OIGMLJeWcpg4Mjll')
        self.database.fetchval.assert_not_awaited()
        self.membership.assert_awaited_with(chat_id=-1004416276422, user_id=456)

    async def test_newbot_subscription_check_failure_stops_service(self):
        self.membership.side_effect = TelegramForbiddenError(GetChatMember(chat_id=-1004416276422, user_id=456), 'forbidden')
        await self.feed_message({'text': '/newbot'})
        self.assertIn('暂时无法检查', self.request.await_args.args[1].text)
        self.database.fetchval.assert_not_awaited()

    async def test_subscription_statuses(self):
        for status, is_member, expected in (
            ('member', None, True), ('administrator', None, True), ('creator', None, True),
            ('restricted', True, True), ('restricted', False, False),
            ('left', None, False), ('kicked', None, False),
        ):
            with self.subTest(status=status, is_member=is_member):
                self.membership.return_value = SimpleNamespace(status=status, is_member=is_member)
                message = SimpleNamespace(from_user=SimpleNamespace(id=456), reply=AsyncMock())
                self.assertEqual(await guider.require_channel_subscription(message, self.bot), expected)

    async def test_managed_bot_completion_also_requires_subscription(self):
        self.membership.return_value = SimpleNamespace(status='left')
        message = SimpleNamespace(
            from_user=SimpleNamespace(id=456), chat=SimpleNamespace(id=456),
            managed_bot_created=SimpleNamespace(bot_user=SimpleNamespace(id=789)), reply=AsyncMock(),
        )
        with patch.object(Bot, 'get_managed_bot_token', new=AsyncMock()) as token:
            await guider.on_managed_bot_created(message, self.bot, self.blacklist, self.database)
        token.assert_not_awaited()
        self.database.fetchval.assert_not_awaited()
        self.assertIn('请先关注频道', message.reply.await_args.args[0])

    async def test_newbot_existing_used_bot_stops_setup(self):
        self.database.fetchval.side_effect = None
        self.database.fetchval.return_value = 'private_tower_bot'
        with patch.object(Bot, 'get_me', new=AsyncMock(return_value=SimpleNamespace(username='main_bot'))):
            await self.feed_message({"text": "/newbot"})
        self.database.fetchval.assert_awaited_once_with(
            "SELECT bot_username FROM managed_bots WHERE user_id = $1 AND bot_status = 'used' "
            "ORDER BY created_at ASC, bot_id ASC LIMIT 1",
            456,
        )
        self.assertEqual(self.request.await_count, 1)
        self.assertEqual(self.request.await_args.args[1].text, "你已有专属机器人")
        button = self.request.await_args.args[1].reply_markup.inline_keyboard[0][0]
        self.assertEqual(button.text, '🛫 申请入群')
        self.assertEqual(button.url, 'https://t.me/main_bot?start=request')

    async def test_newbot_without_used_bot_shows_setup_keyboard(self):
        with patch.object(Bot, 'get_me', new=AsyncMock(return_value=SimpleNamespace(can_manage_bots=True))):
            await self.feed_message({"text": "/newbot"})
        self.database.fetchval.assert_awaited_once()
        reply = self.request.await_args.args[1]
        self.assertIsNotNone(reply.reply_markup.keyboard[0][0].request_managed_bot)

    async def test_start_newbot_uses_newbot_handler(self):
        self.database.fetchval.side_effect = None
        self.database.fetchval.return_value = 'private_tower_bot'
        with patch.object(Bot, 'get_me', new=AsyncMock(return_value=SimpleNamespace(username='main_bot'))):
            await self.feed_message({"text": "/start newbot"})
        self.database.fetchval.assert_awaited_once_with(
            "SELECT bot_username FROM managed_bots WHERE user_id = $1 AND bot_status = 'used' "
            "ORDER BY created_at ASC, bot_id ASC LIMIT 1",
            456,
        )
        self.assertEqual(self.request.await_args.args[1].text, "你已有专属机器人")

    async def test_start_with_other_argument_does_not_start_newbot(self):
        for text in ("/start", "/start other"):
            with self.subTest(text=text):
                await self.feed_message({"text": text})
        self.database.fetchval.assert_not_awaited()

    async def test_newbot_blocked_user_does_not_query_managed_bots(self):
        self.blacklist.is_blocked.return_value = True
        await self.feed_message({"text": "/newbot"})
        self.database.fetchval.assert_not_awaited()
        self.request.assert_not_awaited()

    async def test_service_command_replies_with_service_station(self):
        for text in ("/service", "/service 连络地勤大叔"):
            with self.subTest(text=text):
                self.request.reset_mock()
                await self.feed_message({"text": text})
                self.assertEqual(self.request.await_count, 1)
                self.assertEqual(
                    self.request.await_args.args[1].text, "服务站: @ztTowerServiceBOT",
                )
        self.batches.count_by_uploader.assert_not_awaited()

    async def test_blocked_service_command_gets_no_reply(self):
        self.blacklist.is_blocked.return_value = True
        await self.feed_message({"text": "/service"})
        self.blacklist.is_blocked.assert_awaited_once_with(456)
        self.request.assert_not_awaited()

    async def test_text_gets_text_reply(self):
        await self.feed_message({"text": "你好"})
        self.blacklist.is_blocked.assert_awaited_once_with(456)
        self.batches.count_by_uploader.assert_not_awaited()
        self.assertEqual(self.request.await_count, 1)
        text = self.request.await_args.args[1].text
        self.assertIn("请先提供一份资源", text)

    async def test_text_does_not_depend_on_upload_count(self):
        self.batches.count_by_uploader.return_value = 0
        await self.feed_message({"text": "你好"})
        self.batches.count_by_uploader.assert_not_awaited()
        self.assertIn("请先提供一份资源", self.request.await_args.args[1].text)

    async def test_blocked_text_gets_no_reply(self):
        self.blacklist.is_blocked.return_value = True
        await self.feed_message({"text": "你好"})
        self.blacklist.is_blocked.assert_awaited_once_with(456)
        self.request.assert_not_awaited()
        self.batches.count_by_uploader.assert_not_awaited()

    async def test_text_without_sender_is_not_processed(self):
        with self.assertLogs(level="WARNING"):
            await self.feed_message({"text": "你好"}, sender=False)
        self.blacklist.is_blocked.assert_not_awaited()
        self.request.assert_not_awaited()

    async def test_database_failure_does_not_reply(self):
        self.blacklist.is_blocked.side_effect = RuntimeError("database offline")
        with self.assertRaisesRegex(RuntimeError, "database offline"):
            await self.feed_message({"text": "你好"})
        self.request.assert_not_awaited()

    async def test_blacklist_expiration_boundaries(self):
        with tempfile.TemporaryDirectory() as directory:
            stores = await create_stores(backend="sqlite", sqlite_path=Path(directory) / "test.sqlite3")
            try:
                self.blacklist = stores.blacklist
                with patch("utils.async_stores.time.time", return_value=100):
                    for expires_at, should_reply in ((0, False), (101, False), (100, True), (99, True)):
                        with self.subTest(expires_at=expires_at):
                            await self.blacklist.ban(456, "", 1, expires_at=expires_at)
                            self.request.reset_mock()
                            await self.feed_message({"text": "你好"})
                            self.assertEqual(self.request.await_count, int(should_reply))
            finally:
                await stores.close()

    async def test_media_non_subscriber_gets_channel_link_without_database_access(self):
        self.membership.return_value = SimpleNamespace(status='left')
        await self.feed_message({
            "photo": [{"file_id": "id", "file_unique_id": "unique", "width": 1, "height": 1}],
        })
        reply = self.request.await_args.args[1]
        self.assertIn('关注后请重新发送媒体', reply.text)
        self.assertEqual(reply.reply_markup.inline_keyboard[0][0].url, 'https://t.me/+OIGMLJeWcpg4Mjll')
        self.database.fetchval.assert_not_awaited()
        self.batches.count_by_uploader.assert_not_awaited()
        self.membership.assert_awaited_once_with(chat_id=-1004416276422, user_id=456)

    async def test_media_with_caption_gets_media_reply(self):
        await self.feed_message({
            "photo": [{"file_id": "id", "file_unique_id": "unique", "width": 1, "height": 1}],
            "caption": "说明文字",
        })
        self.assertEqual(self.request.await_count, 1)
        self.assertIn("@zttatai5bot", self.request.await_args.args[1].text)
        self.assertTrue(self.request.await_args.args[1].protect_content)
        self.blacklist.is_blocked.assert_awaited_once_with(456)
        self.batches.count_by_uploader.assert_awaited_once_with(456)

    async def test_blocked_media_does_not_query_upload_count(self):
        self.blacklist.is_blocked.return_value = True
        await self.feed_message({
            "photo": [{"file_id": "id", "file_unique_id": "unique", "width": 1, "height": 1}],
        })
        self.batches.count_by_uploader.assert_not_awaited()
        self.database.fetchval.assert_not_awaited()
        self.request.assert_not_awaited()

    async def test_known_user_uses_group_109_without_counting_uploads(self):
        self.database.fetchval.side_effect = [None, True, 109, 'group109bot']
        await self.feed_message({
            "photo": [{"file_id": "id", "file_unique_id": "unique", "width": 1, "height": 1}],
        })
        self.assertIn("@group109bot", self.request.await_args.args[1].text)
        self.batches.count_by_uploader.assert_not_awaited()
        self.assertEqual(self.database.fetchval.await_args_list[1].args,
                         ("SELECT EXISTS(SELECT 1 FROM user_info WHERE user_id = $1)", 456))

    async def test_unknown_user_upload_threshold(self):
        for count, tower in ((49, "zttatai5bot"), (50, "zttower14bot"), (51, "zttower14bot")):
            with self.subTest(count=count):
                self.batches.count_by_uploader.return_value = count
                await self.feed_message({
                    "photo": [{"file_id": "id", "file_unique_id": "unique", "width": 1, "height": 1}],
                })
                self.assertIn(f"@{tower}", self.request.await_args.args[1].text)

    async def test_user_info_failure_does_not_choose_fallback_tower(self):
        self.database.fetchval.side_effect = RuntimeError("user_info unavailable")
        with self.assertRaisesRegex(RuntimeError, "user_info unavailable"):
            await self.feed_message({
                "photo": [{"file_id": "id", "file_unique_id": "unique", "width": 1, "height": 1}],
            })
        self.batches.count_by_uploader.assert_not_awaited()
        self.request.assert_not_awaited()

    async def test_video_note_gets_media_reply(self):
        await self.feed_message({
            "video_note": {
                "file_id": "id", "file_unique_id": "unique", "length": 1, "duration": 1,
            },
        })
        self.assertEqual(self.request.await_count, 1)
        self.assertIn("@zttatai5bot", self.request.await_args.args[1].text)


class GuiderStartupTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        config_patch = patch.object(guider.SharedConfig, "get", return_value="")
        config_patch.start()
        self.addCleanup(config_patch.stop)

    async def test_connects_passes_and_closes_database(self):
        db = SimpleNamespace(fetchval=AsyncMock(return_value=1), close=AsyncMock())
        bot = SimpleNamespace(set_my_commands=AsyncMock(), session=SimpleNamespace(close=AsyncMock()), delete_webhook=AsyncMock())
        blacklist = SimpleNamespace(is_blocked=AsyncMock())
        batches = SimpleNamespace(count_by_uploader=AsyncMock())
        with (
            patch.dict("os.environ", {"GUIDER_BOT_TOKEN": "token", "DATABASE_URL": "postgresql://test"}, clear=True),
            patch.object(guider, "Bot", return_value=bot),
            patch.object(guider.asyncpg, "create_pool", new=AsyncMock(return_value=db)) as create_pool,
            patch.object(guider, "blacklist_store_from_pool", return_value=blacklist) as make_blacklist,
            patch.object(guider, "batch_store_from_pool", return_value=batches) as make_batches,
            patch.object(guider.dp, "start_polling", new=AsyncMock()) as poll,
        ):
            await guider.main()
        create_pool.assert_awaited_once_with(dsn="postgresql://test", min_size=1, max_size=5)
        db.fetchval.assert_awaited_once_with("SELECT 1")
        bot.delete_webhook.assert_awaited_once_with(drop_pending_updates=False)
        make_blacklist.assert_called_once_with(db)
        make_batches.assert_called_once_with(db)
        poll.assert_awaited_once_with(
            bot, blacklist_store=blacklist, batch_store=batches, database_pool=db, close_bot_session=False,
        )
        db.close.assert_awaited_once()
        bot.session.close.assert_awaited_once()

    async def test_database_failure_closes_resources_without_polling(self):
        db = SimpleNamespace(fetchval=AsyncMock(side_effect=RuntimeError("database offline")), close=AsyncMock())
        bot = SimpleNamespace(set_my_commands=AsyncMock(), session=SimpleNamespace(close=AsyncMock()))
        with (
            patch.dict("os.environ", {"GUIDER_BOT_TOKEN": "token", "DATABASE_URL": "postgresql://test"}, clear=True),
            patch.object(guider, "Bot", return_value=bot),
            patch.object(guider.asyncpg, "create_pool", new=AsyncMock(return_value=db)),
            patch.object(guider.dp, "start_polling", new=AsyncMock()) as poll,
            self.assertRaisesRegex(RuntimeError, "database offline"),
        ):
            await guider.main()
        poll.assert_not_awaited()
        db.close.assert_awaited_once()
        bot.session.close.assert_awaited_once()

    async def test_missing_configuration_fails_explicitly(self):
        with (
            patch.object(guider.SharedConfig, "get", return_value=""),
            patch.dict("os.environ", {}, clear=True),
            self.assertRaisesRegex(RuntimeError, "GUIDER_BOT_TOKEN"),
        ):
            await guider.main()
        with (
            patch.dict("os.environ", {"GUIDER_BOT_TOKEN": "token"}, clear=True),
            self.assertRaisesRegex(RuntimeError, "DATABASE_URL"),
        ):
            await guider.main()


class ManagedBotPersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_media_assigns_groups_and_selects_oldest_used_bot(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'routing.sqlite3'
            async with await create_airport_stores(backend='sqlite', sqlite_path=path):
                pass
            conn = sqlite3.connect(path)
            self.addCleanup(conn.close)
            conn.execute('INSERT INTO user_info (user_id) VALUES (1)')
            conn.execute('INSERT INTO users VALUES (4, 7, 104, 1, 1)')
            conn.execute('INSERT INTO users VALUES (5, 8, 0, 1, 1)')
            for group in (101, 104, 109):
                for offset, status, created in ((0, 'free', 1), (1, 'used', 3), (2, 'used', 2)):
                    conn.execute('''INSERT INTO managed_bots
                        (bot_id, bot_token, bot_username, bot_status, bot_group_id, created_at, updated_at)
                        VALUES (?, 'test', ?, ?, ?, ?, 1)''',
                        (group * 10 + offset, f'group{group}bot{offset}', status, group, created))

            async def fetchval(sql, *params):
                row = conn.execute(sql, {str(i): v for i, v in enumerate(params, 1)}).fetchone()
                return row[0] if row else None

            pool = SimpleNamespace(fetchval=fetchval)
            blacklist = SimpleNamespace(is_blocked=AsyncMock(return_value=False))
            batches = SimpleNamespace(count_by_uploader=AsyncMock())
            for user_id, count, group in ((1, 0, 109), (2, 50, 104), (3, 49, 101), (4, 0, 104), (5, 1, 101)):
                with self.subTest(user_id=user_id):
                    batches.count_by_uploader.reset_mock()
                    batches.count_by_uploader.return_value = count
                    message = SimpleNamespace(from_user=SimpleNamespace(id=user_id), reply=AsyncMock())
                    membership_bot = SimpleNamespace(get_chat_member=AsyncMock(return_value=SimpleNamespace(status='member')))
                    await guider.on_media(message, blacklist, batches, pool, membership_bot)
                    self.assertIn(f'@group{group}bot2', message.reply.await_args.args[0])
                    self.assertEqual(conn.execute('SELECT group_id FROM users WHERE user_id=?', (user_id,)).fetchone(), (group,))
                    if user_id in (1, 4):
                        batches.count_by_uploader.assert_not_awaited()
            self.assertEqual(conn.execute('SELECT credit, created_at FROM users WHERE user_id=5').fetchone(), (8, 1))
            conn.execute('DELETE FROM managed_bots')
            await guider.on_media(message, blacklist, batches, pool, membership_bot)
            self.assertEqual(message.reply.await_args.args[0], '塔台暂不可用，请向群里反馈')

    async def test_insert_and_update_preserves_credit_group_and_created_at(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'test.sqlite3'
            async with await create_airport_stores(backend='sqlite', sqlite_path=path):
                pass
            conn = sqlite3.connect(path)
            self.addCleanup(conn.close)
            conn.execute('PRAGMA foreign_keys=ON')
            adapter = MagicMock()
            adapter.execute = AsyncMock(side_effect=lambda sql, *params: conn.execute(
                sql, {str(i): value for i, value in enumerate(params, start=1)}))
            pool = MagicMock()
            pool.acquire.return_value.__aenter__.return_value = adapter
            with patch.object(guider.time, 'time', return_value=100):
                await guider.save_managed_bot(pool, owner_id=1, bot_id=2, token='first', username='first_bot')
            self.assertEqual(conn.execute('SELECT * FROM users').fetchone(), (1, 10, 0, 100, 100))
            self.assertEqual(conn.execute('SELECT * FROM managed_bots').fetchone(),
                             (2, 1, 'first', 'first_bot', 'used', 'runway', 100, 100, 1))
            conn.execute('UPDATE users SET credit=7, group_id=9')
            with patch.object(guider.time, 'time', return_value=200):
                await guider.save_managed_bot(pool, owner_id=1, bot_id=2, token='second', username='renamed_bot')
            self.assertEqual(conn.execute('SELECT * FROM users').fetchone(), (1, 7, 9, 100, 200))
            self.assertEqual(conn.execute('SELECT * FROM managed_bots').fetchone(),
                             (2, 1, 'second', 'renamed_bot', 'used', 'runway', 100, 200, 1))
            with patch.object(guider.time, 'time', return_value=300):
                await guider.save_managed_bot(pool, owner_id=3, bot_id=2, token='third', username='renamed_bot')
            self.assertEqual(conn.execute('SELECT user_id, created_at, updated_at, bot_group_id FROM managed_bots').fetchone(), (3, 100, 300, 3))
            with patch.object(guider.time, 'time', return_value=400):
                await guider.save_managed_bot(pool, owner_id=120, bot_id=2, token='fourth', username='renamed_bot')
            self.assertEqual(conn.execute('SELECT bot_group_id FROM managed_bots').fetchone(), (0,))
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM managed_bots').fetchone(), (1,))
            self.assertEqual(adapter.transaction.call_count, 4)


class BorrowedBlacklistStoreTests(unittest.IsolatedAsyncioTestCase):
    async def test_uses_existing_pool_and_does_not_close_it(self):
        conn = MagicMock()
        conn.fetchrow = AsyncMock(return_value={
            "user_id": 456, "reason": "", "created_by": 1,
            "created_at": 1, "expires_at": 0,
        })
        pool = MagicMock()
        pool.acquire.return_value.__aenter__.return_value = conn
        store = blacklist_store_from_pool(pool)

        with patch("utils.async_stores.time.time", return_value=100):
            self.assertTrue(await store.is_blocked(456))

        args = conn.fetchrow.await_args
        assert args is not None
        self.assertEqual(args.args[1:], (456, 100))
        conn.transaction.assert_called_once()
        pool.acquire.assert_called_once()
        pool.close.assert_not_called()


class BorrowedBatchStoreTests(unittest.IsolatedAsyncioTestCase):
    async def test_counts_uploads_for_sender_using_existing_pool(self):
        conn = MagicMock()
        conn.fetchrow = AsyncMock(return_value={"total": 7})
        pool = MagicMock()
        pool.acquire.return_value.__aenter__.return_value = conn
        store = batch_store_from_pool(pool)

        self.assertEqual(await store.count_by_uploader(456), 7)
        conn.fetchrow.assert_awaited_once_with(
            "SELECT COUNT(*) AS total FROM batch WHERE uploader_user_id = $1", 456,
        )
        pool.close.assert_not_called()


if __name__ == "__main__":
    unittest.main()
