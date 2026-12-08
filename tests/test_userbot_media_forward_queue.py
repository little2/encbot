import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from telethon.errors import FloodWaitError

from shared_config import SharedConfig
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


class StockDestinationTests(unittest.TestCase):
    def setUp(self):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        functions = [node for node in tree.body if isinstance(node, ast.FunctionDef)
                     and node.name in {"_get_stock_bot_settings", "_get_stock_forward_destination"}]
        self.namespace = {"SharedConfig": SharedConfig, "Any": object}
        exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), self.namespace)

    def destination(self, data):
        with patch.object(SharedConfig, "_loaded", True), patch.object(SharedConfig, "_data", data):
            return self.namespace["_get_stock_forward_destination"]()

    def test_missing_or_empty_stock_disables_forwarding(self):
        for data in ({}, {"bot": {}}, {"bot": {"stock": {}}}, {"bot": {"stock": None}},
                     {"bot": {"stock": {"first": {}}}},
                     {"bot": {"stock": {"first": {"bot_name": "  "}}}},
                     {"bot": {"stock": {"first": {"bot_name": None}}}}):
            with self.subTest(data=data):
                self.assertEqual(self.destination(data), "")

    def test_uses_first_entry_and_normalizes_username(self):
        for name in ("stock3548bot", " @stock3548bot "):
            with self.subTest(name=name):
                data = {"bot": {"stock": {"first": {"bot_name": name},
                                          "second": {"bot_name": "otherbot"}}}}
                self.assertEqual(self.destination(data), "@stock3548bot")


if __name__ == "__main__":
    unittest.main()
