import __future__
import ast
import asyncio
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from utils.airport_async_stores import create_airport_stores


SOURCE = Path(__file__).resolve().parents[1] / "main_airport.py"


class AirportBotLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.sqlite_path = Path(directory.name) / "airport.sqlite3"
        self.stores = await create_airport_stores(
            backend="sqlite", sqlite_path=self.sqlite_path,
        )
        self.addAsyncCleanup(self.stores.close)
        self.now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        self.ns = {
            "database_stores": self.stores,
            "TERMINAL_ID": "26",
            "user_expire_db_path": Path(directory.name) / "unused.sqlite3",
            "app_now": lambda: self.now,
            "os": __import__("os"),
            "SharedConfig": SimpleNamespace(get=lambda key, default=None: default),
        }
        tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
        wanted = {
            "_get_bot_properties", "_freeze_invalid_bot_properties", "_release_bot_candidate",
            "_find_bot_successor",
        }
        nodes = [
            node for node in tree.body
            if (
                isinstance(node, ast.AsyncFunctionDef) and node.name in wanted
            ) or (
                isinstance(node, ast.ClassDef) and node.name == "InvalidBotCandidateError"
            )
        ]
        self.lifecycle_functions = compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), "exec",
                                           flags=__future__.annotations.compiler_flag)
        exec(self.lifecycle_functions, self.ns)

    async def add_bot(self, bot_id, username, token, status="free", category="tower", group=0):
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute(
                """INSERT INTO managed_bots
                   (bot_id, bot_username, bot_token, bot_status, bot_category,
                    bot_group_id, created_at, updated_at)
                   VALUES ($1, $2, $3, $4, $5, $6, 1, 1)""",
                bot_id, username, token, status, category, group,
            )

    async def test_successor_rechecks_tower_after_candidate_validation(self):
        for bot_id in range(1, 14):
            await self.add_bot(bot_id, f"runway{bot_id}", f"token-{bot_id}", "used", "runway")

        async def validate(token, name, user_client):
            await self.add_bot(20, "existing", "existing-token", "used", "tower", 26)
            return {"ok": True, "bot": object()}

        notice = AsyncMock()
        self.ns.update(_check_bot_avalible=validate, _telegram_call_with_retry=notice)
        result = await asyncio.wait_for(self.ns["_find_bot_successor"]("tower", 26, None, set()), 5)
        self.assertIsNone(result)
        async with self.stores._database.transaction() as conn:
            candidate = await conn.fetchrow("SELECT bot_category, bot_group_id FROM managed_bots WHERE bot_id=13")
        self.assertEqual(candidate, {"bot_category": "runway", "bot_group_id": 0})
        notice.assert_not_awaited()

    async def test_concurrent_successors_only_promote_one_runway_for_terminal(self):
        for bot_id in range(1, 15):
            await self.add_bot(bot_id, f"runway{bot_id}", f"token-{bot_id}", "used", "runway")
        await self.add_bot(20, "frozen", "frozen-token", "frozen", "tower", 26)
        await self.add_bot(21, "other", "other-token", "used", "tower", 27)
        ready = asyncio.Barrier(2)

        async def validate(token, name, user_client):
            await ready.wait()
            return {"ok": True, "bot": object()}

        notice = AsyncMock()
        self.ns.update(_check_bot_avalible=validate, _telegram_call_with_retry=notice)
        async with await create_airport_stores(backend="sqlite", sqlite_path=self.sqlite_path) as other:
            other_ns = dict(self.ns, database_stores=other)
            exec(self.lifecycle_functions, other_ns)
            winners = await asyncio.wait_for(asyncio.gather(
                self.ns["_find_bot_successor"]("tower", 26, None, {"token-14"}),
                other_ns["_find_bot_successor"]("tower", 26, None, {"token-13"}),
            ), 5)
        claimed_ids = [winner["properties"]["bot_id"] for winner in winners if winner]
        async with self.stores._database.transaction() as conn:
            towers = await conn.fetch("""
                SELECT bot_id FROM managed_bots
                WHERE bot_group_id=26 AND bot_status='used' AND bot_category='tower'
            """)
        self.assertEqual(len(claimed_ids), 1)
        self.assertIn(claimed_ids[0], (13, 14))
        self.assertEqual(towers, [{"bot_id": claimed_ids[0]}])
        notice.assert_awaited_once()

    async def test_database_failure_falls_back_to_shared_config(self):
        self.ns["database_stores"] = None
        async def unavailable_database(**kwargs):
            raise RuntimeError("database unavailable")

        self.ns["create_airport_stores"] = unavailable_database
        self.ns["SharedConfig"] = SimpleNamespace(
            get=lambda key, default=None: "shared-token" if key == "my_bot_token" else "shared_bot"
        )
        result = await self.ns["_get_bot_properties"]()
        self.assertEqual(result["source"], "shared_config")
        self.assertEqual(result["bot_token"], "shared-token")
        self.assertEqual(result["bot_name"], "shared_bot")

    async def test_free_successor_is_claimed_with_identity(self):
        await self.add_bot(7, "@TowerBot", "tower-token")
        result = await self.ns["_get_bot_properties"]()
        self.assertEqual(result["source"], "free_successor")
        self.assertEqual(result["bot_id"], 7)
        async with self.stores._database.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT bot_status, bot_group_id FROM managed_bots WHERE bot_id = $1", 7,
            )
        self.assertEqual(row, {"bot_status": "used", "bot_group_id": 26})

    async def test_free_candidate_is_released_after_transient_failure(self):
        await self.add_bot(7, "TowerBot", "tower-token", status="used", group=26)
        await self.ns["_release_bot_candidate"]({
            "bot_id": 7, "source": "free_successor",
        })
        async with self.stores._database.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT bot_status, bot_group_id FROM managed_bots WHERE bot_id = $1", 7,
            )
        self.assertEqual(row, {"bot_status": "free", "bot_group_id": 0})

    async def test_activation_failure_releases_claimed_candidate(self):
        activation_error = RuntimeError("temporary Telegram failure")
        release = AsyncMock()
        self.ns.update(
            _activate_bot_properties=AsyncMock(
                side_effect=activation_error,
            ),
            _release_bot_candidate=release,
        )
        source = ast.parse(SOURCE.read_text())
        function = next(
            node for node in source.body
            if isinstance(node, ast.AsyncFunctionDef)
            and node.name == "_activate_bot_with_fallback"
        )
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(SOURCE), "exec",
                     flags=__future__.annotations.compiler_flag), self.ns)
        candidate = {"bot_id": 7, "source": "free_successor", "bot_name": "towerbot", "bot_token": "token"}
        with self.assertRaises(RuntimeError) as raised:
            await self.ns["_activate_bot_with_fallback"](candidate)
        self.assertIs(raised.exception, activation_error)
        release.assert_awaited_once_with(candidate)

    async def test_freeze_matches_username_with_at_prefix_case_insensitively(self):
        await self.add_bot(7, "@TowerBot", "tower-token", status="used", group=26)
        await self.ns["_freeze_invalid_bot_properties"]({
            "bot_name": "towerbot", "bot_token": "tower-token",
        })
        async with self.stores._database.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT bot_status FROM managed_bots WHERE bot_id = $1", 7,
            )
        self.assertEqual(row["bot_status"], "frozen")
