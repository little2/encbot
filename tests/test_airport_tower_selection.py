import __future__
import ast
import asyncio
import secrets
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock

from utils.airport_async_stores import create_airport_stores


class TowerSelectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.stores = await create_airport_stores(
            backend="sqlite", sqlite_path=Path(directory.name) / "airport.sqlite3")
        self.addAsyncCleanup(self.stores.close)
        self.now = datetime(2026, 12, 5, tzinfo=timezone.utc)
        self.ns = {
            "database_stores": self.stores, "batch_store": self.stores.batches,
            "app_now": lambda: self.now,
        }
        tree = ast.parse((Path(__file__).resolve().parents[1] / "main_airport.py").read_text())
        nodes = [node for node in tree.body if isinstance(node, (ast.AsyncFunctionDef, ast.ClassDef))
                 and node.name in {"SendingBotUnavailableError", "_select_tower_bot_token", "extract_encode"}]
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "main_airport.py", "exec",
                     flags=__future__.annotations.compiler_flag), self.ns)

    async def add_bot(self, bot_id, group, category, status="used", created=1):
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("""INSERT INTO managed_bots
                (bot_id, bot_token, bot_username, bot_group_id, bot_category,
                 bot_status, created_at, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $7)""",
                bot_id, f"token-{bot_id}", f"bot{bot_id}", group, category, status, created)

    async def add_user(self, user_id, group):
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("INSERT INTO users VALUES ($1, 7, $2, 1, 1)", user_id, group)

    async def test_existing_groups_select_vip_or_suffix_tower(self):
        await self.add_bot(1, 9, "vip", status="free")
        await self.add_bot(2, 9, "vip", created=2)
        await self.add_bot(3, 2, "tower", status="ban")
        await self.add_bot(4, 2, "runway")
        await self.add_bot(5, 3, "tower")
        await self.add_bot(6, 2, "tower", created=3)
        await self.add_bot(7, 2, "tower", created=2)
        self.ns["batch_store"] = SimpleNamespace(count_by_uploader=AsyncMock())
        for user_id, group, expected in ((11, 109, "token-2"), (12, 101, "token-7"),
                                         (22, 104, "token-7"), (32, 200, "")):
            await self.add_user(user_id, group)
            self.assertEqual(await self.ns["_select_tower_bot_token"](user_id), expected)
        self.ns["batch_store"].count_by_uploader.assert_not_awaited()

    async def test_missing_or_zero_group_uses_upload_threshold_and_preserves_credit(self):
        await self.add_user(22, 0)
        for index in range(50):
            await self.stores.batches.upsert_channel_location(
                f"batch-{index}", -100, index, uploader_user_id=22)
        await self.add_bot(1, 2, "tower")
        for user_id, expected_group, expected_credit in ((12, 101, 10), (22, 104, 7)):
            token = await asyncio.wait_for(self.ns["_select_tower_bot_token"](user_id), timeout=5)
            self.assertEqual(token, "token-1")
            async with self.stores._database.transaction() as conn:
                user = await conn.fetchrow("SELECT * FROM users WHERE user_id=$1", user_id)
            self.assertEqual((user["group_id"], user["credit"]), (expected_group, expected_credit))
            if user_id == 22:
                self.assertEqual(user["created_at"], 1)

    async def test_no_matching_bot_returns_empty_token(self):
        await self.add_user(12, 101)
        await self.add_bot(1, 3, "tower")
        self.assertEqual(await self.ns["_select_tower_bot_token"](12), "")

    async def test_blocked_error_checks_userbot_without_masking_original_error(self):
        await self.add_user(12, 101)
        await self.add_bot(1, 2, "runway")
        await self.add_bot(2, 2, "runway", created=2)
        self.ns.update(
            UtfConverter=SimpleNamespace(
                unicode_cjk_to_telegram=lambda text: text,
                parse_file_token=lambda token: {
                    "valid_until": "20261208000000", "flash_seconds": 10, "nonce": "nonce"}),
            ADMIN_USER_IDS=set(), datetime=datetime, APP_TIMEZONE=timezone.utc,
            _cleanup_used_flash_nonces=lambda now: None, USED_FLASH_NONCES={}, secrets=secrets,
            asyncio=asyncio,
        )
        cases = (
            ("disabled", False), ("disconnected", False), ("unauthorized", False),
            ("query_error", False), ("timeout", False), ("normal", False),
            ("missing_flags", False), ("deleted", True), ("restricted", True),
        )
        for mode, frozen in cases:
            for error_text in ("USER_IS_BLOCKED", "Forbidden: bot was blocked by the user"):
                with self.subTest(mode=mode, error_text=error_text):
                    async with self.stores._database.transaction(write=True) as conn:
                        await conn.execute("UPDATE managed_bots SET bot_status='used', updated_at=1")
                    client = SimpleNamespace(
                        is_connected=Mock(return_value=mode != "disconnected"),
                        is_user_authorized=AsyncMock(return_value=mode != "unauthorized"),
                        get_entity=AsyncMock(return_value=SimpleNamespace(
                            deleted=mode == "deleted", restricted=mode == "restricted")),
                    )
                    if mode == "query_error":
                        client.get_entity.side_effect = ValueError("username unavailable")
                    elif mode == "timeout":
                        client.get_entity.side_effect = asyncio.TimeoutError()
                    elif mode == "missing_flags":
                        client.get_entity.return_value = SimpleNamespace()
                    self.ns["active_userbot"] = None if mode == "disabled" else SimpleNamespace(client=client)
                    original_error = RuntimeError(error_text)
                    self.ns["_send_all_media"] = AsyncMock(side_effect=original_error)
                    message = SimpleNamespace(from_user=SimpleNamespace(id=12), reply=AsyncMock())
                    if frozen:
                        result = await self.ns["extract_encode"]("token", message)
                        self.assertEqual(result, {"ok": False, "reason": "no_available_tower"})
                    else:
                        with self.assertRaises(RuntimeError) as raised:
                            await self.ns["extract_encode"]("token", message)
                        self.assertIs(raised.exception, original_error)
                    if mode in {"disabled", "disconnected", "unauthorized"}:
                        client.get_entity.assert_not_awaited()
                    else:
                        client.get_entity.assert_awaited_once_with("bot1")
                    async with self.stores._database.transaction() as conn:
                        rows = await conn.fetch("SELECT bot_status FROM managed_bots ORDER BY bot_id")
                    self.assertEqual(rows[0]["bot_status"], "frozen" if frozen else "used")
                    self.assertEqual(rows[1]["bot_status"], "used")
                    self.assertEqual(self.ns["USED_FLASH_NONCES"], {})

    async def test_unauthorized_bans_only_selected_bot_and_releases_flash(self):
        await self.add_bot(1, 2, "runway")
        await self.add_bot(2, 2, "runway")
        self.ns.update(
            UtfConverter=SimpleNamespace(
                unicode_cjk_to_telegram=lambda text: text,
                parse_file_token=lambda token: {
                    "valid_until": "20261206000000", "flash_seconds": 10, "nonce": "nonce"}),
            ADMIN_USER_IDS=set(), datetime=datetime, APP_TIMEZONE=timezone.utc,
            _cleanup_used_flash_nonces=lambda now: None, USED_FLASH_NONCES={}, secrets=secrets,
            _select_tower_bot_token=AsyncMock(return_value="token-1"),
            _send_all_media=AsyncMock(side_effect=RuntimeError("Telegram server says - Unauthorized")),
        )
        message = SimpleNamespace(from_user=SimpleNamespace(id=12), reply=AsyncMock())
        result = await self.ns["extract_encode"]("token", message)
        self.assertEqual(result, {"ok": False, "reason": "no_available_tower"})
        self.assertEqual(self.ns["USED_FLASH_NONCES"], {})
        async with self.stores._database.transaction() as conn:
            rows = await conn.fetch("SELECT bot_status, updated_at FROM managed_bots ORDER BY bot_id")
        self.assertEqual(rows[0], {"bot_status": "ban", "updated_at": int(self.now.timestamp())})
        self.assertEqual(rows[1]["bot_status"], "used")
        self.ns["_send_all_media"].assert_awaited_once()

    async def test_non_unauthorized_error_keeps_bot_status(self):
        await self.add_bot(1, 2, "runway")
        self.ns.update(
            UtfConverter=SimpleNamespace(
                unicode_cjk_to_telegram=lambda text: text,
                parse_file_token=lambda token: {
                    "valid_until": "20261206000000", "flash_seconds": 0, "nonce": "nonce"}),
            ADMIN_USER_IDS=set(), datetime=datetime, APP_TIMEZONE=timezone.utc,
            _cleanup_used_flash_nonces=lambda now: None, secrets=secrets,
            _select_tower_bot_token=AsyncMock(return_value="token-1"),
            _send_all_media=AsyncMock(side_effect=RuntimeError("Forbidden: bot was blocked by the user")),
        )
        message = SimpleNamespace(from_user=SimpleNamespace(id=12), reply=AsyncMock())
        with self.assertRaisesRegex(RuntimeError, "Forbidden"):
            await self.ns["extract_encode"]("token", message)
        async with self.stores._database.transaction() as conn:
            row = await conn.fetchrow("SELECT bot_status FROM managed_bots WHERE bot_id=1")
        self.assertEqual(row["bot_status"], "used")

    async def test_no_available_tower_replies_without_consuming_flash_or_sending(self):
        await self.add_user(12, 101)
        message = SimpleNamespace(from_user=SimpleNamespace(id=12), reply=AsyncMock())
        self.ns.update(
            UtfConverter=SimpleNamespace(
                unicode_cjk_to_telegram=lambda text: text,
                parse_file_token=lambda token: {
                    "valid_until": "20261206000000", "flash_seconds": 10, "nonce": "nonce"}),
            ADMIN_USER_IDS=set(), datetime=datetime, APP_TIMEZONE=timezone.utc,
            _cleanup_used_flash_nonces=lambda now: None, USED_FLASH_NONCES={},
            _send_all_media=AsyncMock(),
        )
        result = await self.ns["extract_encode"]("token", message)
        self.assertEqual(result, {"ok": False, "reason": "no_available_tower"})
        message.reply.assert_awaited_once_with("❌ 暂无可用的塔台机器人，请稍后再试。")
        self.assertEqual(self.ns["USED_FLASH_NONCES"], {})
        self.ns["_send_all_media"].assert_not_awaited()
