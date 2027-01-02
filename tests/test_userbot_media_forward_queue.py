import ast
import asyncio
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, call, patch

from telethon import types
from telethon.errors import FloodWaitError

from telethon_userbot import TelethonUserbot
from tgfileid import TelegramFileId
from utils.airport_async_stores import create_airport_stores
from utils.userbot_media_forward import PrivateMediaForwardQueue


class PrivateMediaForwardQueueTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.peer = SimpleNamespace(user_id=99)
        self.client = SimpleNamespace(
            get_input_entity=AsyncMock(return_value=self.peer),
            forward_messages=AsyncMock(return_value=SimpleNamespace(id=500)),
        )
        self.forwarder = PrivateMediaForwardQueue(self.client, destination="@stock3548bot")

    async def test_empty_destination_disables_queue(self):
        for destination in ("", "  ", None):
            with self.subTest(destination=destination):
                forwarder = PrivateMediaForwardQueue(self.client, destination=destination)
                forwarder.enqueue(self.event())
                await asyncio.wait_for(forwarder.run(), timeout=1)
                self.assertTrue(forwarder.queue.empty())
                self.client.get_input_entity.assert_not_awaited()
                self.client.forward_messages.assert_not_awaited()

    def event(self, message_id=1, chat_id=10, private=True, media=True, outgoing=False):
        return SimpleNamespace(
            is_private=private, chat_id=chat_id, id=message_id, input_chat=f"peer-{chat_id}",
            message=SimpleNamespace(media=object() if media else None, out=outgoing),
        )

    async def drain(self):
        worker = asyncio.create_task(self.forwarder.run())
        try:
            await asyncio.wait_for(self.forwarder.queue.join(), timeout=1)
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    async def test_fifo_and_three_second_spacing(self):
        actions = []
        real_sleep = asyncio.sleep

        async def send(**kwargs):
            actions.append(("send", kwargs["messages"]))

        async def sleep(seconds):
            actions.append(("sleep", seconds))
            await real_sleep(0)

        self.client.forward_messages.side_effect = send
        for number in (1, 2, 3):
            self.forwarder.enqueue(self.event(number))
        with patch("utils.userbot_media_forward.asyncio.sleep", side_effect=sleep):
            await self.drain()
        self.assertEqual(actions[:5], [
            ("send", 1), ("sleep", 3.0), ("send", 2), ("sleep", 3.0), ("send", 3),
        ])
        self.client.get_input_entity.assert_awaited_once_with("@stock3548bot")
        self.assertEqual([call.kwargs["from_peer"] for call in self.client.forward_messages.await_args_list],
                         ["peer-10"] * 3)

    def test_only_incoming_private_media_is_queued(self):
        for event in (self.event(private=False), self.event(media=False),
                      self.event(chat_id=None), self.event(outgoing=True)):
            self.forwarder.enqueue(event)
        self.assertTrue(self.forwarder.queue.empty())
        self.forwarder.enqueue(self.event())
        self.assertEqual(self.forwarder.queue.qsize(), 1)

    async def test_destination_media_is_not_echoed(self):
        self.forwarder.enqueue(self.event(chat_id=99))
        with patch("utils.userbot_media_forward.asyncio.sleep", new=AsyncMock()):
            await self.drain()
        self.client.forward_messages.assert_not_awaited()

    async def test_failed_item_does_not_stop_following_items(self):
        self.client.forward_messages.side_effect = [RuntimeError("cannot forward"), SimpleNamespace(id=2)]
        self.forwarder.enqueue(self.event(1))
        self.forwarder.enqueue(self.event(2))
        with (patch("utils.userbot_media_forward.asyncio.sleep", new=AsyncMock()),
              self.assertLogs("utils.userbot_media_forward", level="ERROR")):
            await self.drain()
        self.assertEqual([call.kwargs["messages"] for call in self.client.forward_messages.await_args_list], [1, 2])

    async def test_flood_wait_retries_same_item_before_next(self):
        self.client.forward_messages.side_effect = [FloodWaitError(None, capture=7),
                                                   SimpleNamespace(id=1), SimpleNamespace(id=2)]
        self.forwarder.enqueue(self.event(1))
        self.forwarder.enqueue(self.event(2))
        with patch("utils.userbot_media_forward.asyncio.sleep", new=AsyncMock()) as sleep:
            await self.drain()
        self.assertEqual([call.kwargs["messages"] for call in self.client.forward_messages.await_args_list], [1, 1, 2])
        self.assertEqual([call.args[0] for call in sleep.await_args_list], [7, 3.0, 3.0])

    async def test_receipt_handler_enqueues_and_still_completes_backup(self):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                        and node.name == "_on_userbot_message")
        job = {"receipt_tag": "receipt"}
        store = SimpleNamespace(find_backup_receipt=AsyncMock(return_value=job), complete_backup=AsyncMock())
        namespace = dict(userbot_stock_forward_queue=self.forwarder,
                         active_userbot=SimpleNamespace(user_id=55, get_media_identity=Mock(return_value=("photo", 1))),
                         bot=SimpleNamespace(id=10), received_media_store=store)
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
        event = self.event()
        event.sender_id = 10
        event.message.raw_text = "receipt"
        event.message.sticker = None
        await namespace["_on_userbot_message"](event)
        self.assertEqual(self.forwarder.queue.qsize(), 1)
        store.complete_backup.assert_awaited_once_with(job, 10, 1)


class PrivateMediaRequestTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text(encoding="utf-8"))
        handler = next(node for node in tree.body if getattr(node, "name", None) == "_on_userbot_message")
        cls.handler_code = compile(ast.Module(body=[handler], type_ignores=[]), str(source), "exec")

    def setUp(self):
        self.uid = TelegramFileId.document_unique_id(987654321)
        self.store = SimpleNamespace(get_backup_locations=AsyncMock(return_value=[]))
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        userbot.user_id = 55
        self.client = userbot.client = SimpleNamespace(
            get_input_entity=AsyncMock(side_effect=lambda chat_id: chat_id),
            get_messages=AsyncMock(), forward_messages=AsyncMock(return_value=SimpleNamespace(id=80)),
            send_message=AsyncMock(return_value=SimpleNamespace(id=80)),
        )
        ns = dict(TelegramFileId=TelegramFileId, bot=SimpleNamespace(id=10), BOT_NAME="tower",
                  active_userbot=userbot, received_media_store=self.store)
        exec(self.handler_code, ns)
        self.handle = ns["_on_userbot_message"]
        self.event = SimpleNamespace(id=1, is_private=True, sender_id=22, input_chat=types.InputPeerUser(22, 500),
                                     message=SimpleNamespace(media=None, raw_text=f" {self.uid}\n"), reply=AsyncMock())

    async def test_private_request_forwards_first_available_copy_to_sender(self):
        self.store.get_backup_locations.return_value = [(10, 40), (12, 41), (13, 42), (14, 43)]
        document = types.Document(id=987654321, access_hash=1, file_reference=b"", date=None,
                                  mime_type="video/mp4", size=50, dc_id=1, attributes=[])
        self.client.get_messages.side_effect = [
            None, SimpleNamespace(media=None),
            SimpleNamespace(id=42, media=types.MessageMediaDocument(document=document)),
        ]
        await self.handle(self.event)
        self.store.get_backup_locations.assert_awaited_once_with(self.uid, 55)
        self.assertEqual(self.client.get_messages.await_args_list, [call(10, ids=40), call(12, ids=41), call(13, ids=42)])
        self.client.send_message.assert_awaited_once()
        send_args = self.client.send_message.await_args
        self.assertEqual(send_args.args[0], self.event.input_chat)
        self.assertEqual(send_args.kwargs["reply_to"], self.event.id)
        self.assertEqual(send_args.kwargs["file"].id, 42)
        self.client.forward_messages.assert_not_awaited()
        self.event.reply.assert_not_awaited()

    async def test_missing_id_or_deleted_media_replies_to_request(self):
        for locations in ([], [(10, 40)]):
            with self.subTest(locations=locations):
                self.store.get_backup_locations.return_value = locations
                self.client.get_messages.return_value = None
                await self.handle(self.event)
                self.event.reply.assert_awaited_once_with("不存在")
                self.event.reply.reset_mock()
        self.client.forward_messages.assert_not_awaited()

    async def test_network_error_does_not_report_missing_media(self):
        self.store.get_backup_locations.return_value = [(10, 40)]
        self.client.get_messages.side_effect = ConnectionError("offline")
        with self.assertLogs("utils.userbot_media_forward", level="ERROR"):
            await self.handle(self.event)
        self.event.reply.assert_awaited_once_with("暫時無法取得媒體，請稍後再試")

    async def test_group_text_commands_and_ordinary_private_text_are_ignored(self):
        for private, text in ((False, self.uid), (True, "/start"), (True, "Hello"), (True, "請傳 " + self.uid)):
            self.event.is_private = private
            self.event.message.raw_text = text
            await self.handle(self.event)
        self.store.get_backup_locations.assert_not_awaited()
        self.event.reply.assert_not_awaited()


class StockDestinationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.stores = await create_airport_stores(
            backend="sqlite", sqlite_path=Path(directory.name) / "airport.sqlite3")
        self.addAsyncCleanup(self.stores.close)
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        functions = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                     and node.name in {"_get_stock_bot_settings", "_get_stock_forward_destination", "_replace_unavailable_stock_bot"}]
        self.clock = Mock(return_value=100.0)
        self.namespace = {"database_stores": self.stores, "Any": object,
                          "app_now": lambda: datetime.fromtimestamp(1700000000, timezone.utc),
                          "monotonic": self.clock, "STOCK_BOT_SETTINGS_CACHE": None,
                          "STOCK_BOT_SETTINGS_CACHE_EXPIRES_AT": 0.0,
                          "STOCK_BOT_SETTINGS_CACHE_TTL_SECONDS": 60.0,
                          "STOCK_BOT_SETTINGS_CACHE_LOCK": asyncio.Lock()}
        exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), self.namespace)

    async def insert_bot(self, bot_id, username, status="used", category="stock", created_at=1):
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("""
                INSERT INTO managed_bots
                    (bot_id, bot_token, bot_username, bot_status, bot_category, created_at, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $6)
            """, bot_id, f"{bot_id}:test", username, status, category, created_at)

    async def test_missing_or_empty_stock_disables_forwarding(self):
        await self.insert_bot(1, "freebot", status="free")
        await self.insert_bot(2, "towerbot", category="tower")
        self.assertEqual(await self.namespace["_get_stock_bot_settings"](), {})
        self.assertEqual(await self.namespace["_get_stock_forward_destination"](), "")
        await self.insert_bot(3, "  ")
        self.assertEqual(await self.namespace["_get_stock_forward_destination"](), "")

    async def test_uses_latest_used_stock_and_normalizes_username(self):
        await self.insert_bot(1, "olderbot", created_at=1)
        await self.insert_bot(2, " @stock3548bot ", created_at=2)
        await self.insert_bot(3, "freebot", status="free", created_at=3)
        await self.insert_bot(4, "towerbot", category="tower", created_at=4)
        settings = await self.namespace["_get_stock_bot_settings"]()
        self.assertEqual(settings, {"bot_name": " @stock3548bot ", "bot_token": "2:test"})
        self.assertEqual(await self.namespace["_get_stock_forward_destination"](), "@stock3548bot")

    async def test_cache_refreshes_after_expiry_and_returns_independent_settings(self):
        await self.insert_bot(1, "firstbot", created_at=1)
        get_settings = self.namespace["_get_stock_bot_settings"]
        with patch.object(self.stores._database, "transaction",
                          wraps=self.stores._database.transaction) as transaction:
            settings = await get_settings()
            settings["bot_name"] = "changed"
            self.clock.return_value = 159.0
            self.assertEqual((await get_settings())["bot_name"], "firstbot")
            self.assertEqual(transaction.call_count, 1)
        await self.insert_bot(2, "secondbot", created_at=2)
        self.clock.return_value = 160.0
        self.assertEqual((await get_settings())["bot_name"], "secondbot")

    async def test_concurrent_reads_share_one_query_including_empty_result(self):
        get_settings = self.namespace["_get_stock_bot_settings"]
        with patch.object(self.stores._database, "transaction",
                          wraps=self.stores._database.transaction) as transaction:
            results = await asyncio.gather(*(get_settings() for _ in range(10)))
            self.assertEqual(results, [{}] * 10)
            self.assertEqual(await get_settings(), {})
            self.assertEqual(transaction.call_count, 1)
        await self.insert_bot(1, "newbot")
        self.clock.return_value = 160.0
        self.assertEqual((await get_settings())["bot_name"], "newbot")

    async def test_ban_updates_only_matching_token_and_refreshes_cache(self):
        await self.insert_bot(1, "olderbot", created_at=1)
        await self.insert_bot(2, "latestbot", created_at=2)
        get_settings = self.namespace["_get_stock_bot_settings"]
        self.assertEqual((await get_settings())["bot_token"], "2:test")
        await self.namespace["_replace_unavailable_stock_bot"]("2:test")
        async with self.stores._database.transaction() as conn:
            rows = await conn.fetch("SELECT bot_id, bot_status, updated_at FROM managed_bots ORDER BY bot_id")
        self.assertEqual(rows[0]["bot_status"], "used")
        self.assertEqual(rows[1]["bot_status"], "ban")
        self.assertEqual(rows[1]["updated_at"], 1700000000)
        self.assertEqual((await get_settings())["bot_token"], "1:test")

    async def test_ban_promotes_one_used_runway_and_caches_selected_bot(self):
        await self.insert_bot(1, "stockbot", created_at=10)
        await self.insert_bot(2, "olderrunway", category="runway", created_at=1)
        await self.insert_bot(3, "selectedrunway", category="runway", created_at=2)
        await self.insert_bot(4, "freerunway", status="free", category="runway", created_at=20)
        await self.insert_bot(5, "otherstock", created_at=5)
        get_settings = self.namespace["_get_stock_bot_settings"]
        await get_settings()
        await self.namespace["_replace_unavailable_stock_bot"]("1:test")
        with patch.object(self.stores._database, "transaction",
                          wraps=self.stores._database.transaction) as transaction:
            self.assertEqual(await get_settings(), {"bot_name": "selectedrunway", "bot_token": "3:test"})
            transaction.assert_not_called()
        # Repeated failures from the old token must not promote another runway.
        await self.namespace["_replace_unavailable_stock_bot"]("1:test")
        async with self.stores._database.transaction() as conn:
            rows = await conn.fetch("SELECT bot_id, bot_category, bot_status FROM managed_bots ORDER BY bot_id")
        self.assertEqual(rows[0]["bot_status"], "ban")
        self.assertEqual(rows[1]["bot_category"], "runway")
        self.assertEqual(rows[2]["bot_category"], "stock")
        self.assertEqual(rows[2]["bot_status"], "used")
        self.assertEqual(rows[3]["bot_category"], "runway")


if __name__ == "__main__":
    unittest.main()
