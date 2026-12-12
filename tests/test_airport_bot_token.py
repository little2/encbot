import ast
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from utils.airport_async_stores import create_airport_stores


class AirportBotTokenTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "airport.sqlite3"
        self.stores = await create_airport_stores(backend="sqlite", sqlite_path=self.path)
        self.addAsyncCleanup(self.stores.close)
        env = patch.dict(os.environ, {}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        tree = ast.parse((Path(__file__).resolve().parents[1] / "main_airport.py").read_text())
        resolver = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                        and node.name == "_resolve_bot_token")
        self.create = AsyncMock(return_value=self.stores)
        self.config = Mock(return_value="shared-token")
        self.ns = {
            "os": os, "TERMINAL_ID": "26", "database_stores": None,
            "user_expire_db_path": self.path, "create_airport_stores": self.create,
            "SharedConfig": SimpleNamespace(get=self.config),
        }
        exec(compile(ast.Module(body=[resolver], type_ignores=[]), "main_airport.py", "exec"), self.ns)

    async def add_bot(self, bot_id, group=26, status="used", token="database-token", created=1):
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("""
                INSERT INTO managed_bots (bot_id, bot_username, bot_token, bot_group_id,
                                          bot_status, created_at, updated_at)
                VALUES ($1, 'test_bot', $2, $3, $4, $5, $5)
            """, bot_id, token, group, status, created)

    async def resolve(self):
        return await self.ns["_resolve_bot_token"]()

    async def test_environment_token_takes_precedence_without_database_or_config(self):
        os.environ["BOT_TOKEN"] = " env-token "
        await self.add_bot(1)
        self.assertEqual(await self.resolve(), "env-token")
        self.create.assert_not_awaited()
        self.config.assert_not_called()

    async def test_database_selects_oldest_used_bot_with_id_tiebreak(self):
        os.environ["BOT_TOKEN"] = " "
        await self.add_bot(1, status="ban", created=0)
        await self.add_bot(2, group=36, created=0)
        await self.add_bot(8, token="newer", created=2)
        await self.add_bot(7, token="same-time", created=1)
        await self.add_bot(6, token="oldest", created=1)
        self.assertEqual(await self.resolve(), "oldest")
        self.assertIs(self.ns["database_stores"], self.stores)
        self.create.assert_awaited_once()
        self.config.assert_not_called()

    async def test_existing_database_connection_is_reused(self):
        self.ns["database_stores"] = self.stores
        await self.add_bot(1)
        self.assertEqual(await self.resolve(), "database-token")
        self.create.assert_not_awaited()

    async def test_no_database_match_falls_back_to_shared_config(self):
        self.assertEqual(await self.resolve(), "shared-token")
        self.config.assert_called_once_with("my_bot_token", "")

    async def test_empty_database_token_falls_back_to_shared_config(self):
        await self.add_bot(1, token=" ")
        self.assertEqual(await self.resolve(), "shared-token")

    async def test_database_failure_falls_back_without_logging_credentials(self):
        self.create.side_effect = RuntimeError("secret-database-url")
        with patch("builtins.print") as log:
            self.assertEqual(await self.resolve(), "shared-token")
        self.assertNotIn("secret-database-url", str(log.call_args_list))

    async def test_missing_terminal_id_uses_shared_config(self):
        self.ns["TERMINAL_ID"] = ""
        self.assertEqual(await self.resolve(), "shared-token")
        self.create.assert_not_awaited()

    async def test_missing_all_tokens_fails_explicitly(self):
        self.config.return_value = ""
        with self.assertRaisesRegex(RuntimeError, "未找到机器人 Token"):
            await self.resolve()

    async def test_startup_uses_resolved_token_before_get_me_and_database_setup(self):
        source = Path(__file__).resolve().parents[1] / "main_airport.py"
        tree = ast.parse(source.read_text())
        main = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                    and node.name == "main")
        startup = next(node for node in main.body if isinstance(node, ast.Try))
        prefix = []
        for statement in startup.body:
            prefix.append(statement)
            if isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Await):
                call = statement.value.value
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id == "_initialize_database":
                    break
        main.body = [ast.Global(names=["bot_name", "bot", "BOT_TOKEN"]), *prefix]
        fake_bot = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(username="db_bot")))
        session = object()
        factory = Mock(return_value=fake_bot)
        admin = SimpleNamespace(bot=None)
        events = []

        async def resolve():
            events.append("resolve")
            return "selected-token"

        async def telegram_call(label, operation):
            self.assertEqual(ns["BOT_TOKEN"], "selected-token")
            events.append("get_me")
            return await operation()

        async def initialize():
            self.assertIs(ns["bot"], fake_bot)
            self.assertIs(admin.bot, fake_bot)
            events.append("database")

        ns = {
            "_start_health_server": AsyncMock(return_value=(None, "test")),
            "_resolve_bot_token": resolve, "Bot": factory, "telegram_session": session,
            "DefaultBotProperties": lambda **kwargs: kwargs,
            "database_admin_commands": admin, "_telegram_call_with_retry": telegram_call,
            "_configure_terminal_channel": AsyncMock(), "_initialize_database": initialize,
        }
        module = ast.fix_missing_locations(ast.Module(body=[main], type_ignores=[]))
        exec(compile(module, str(source), "exec"), ns)
        await ns["main"]()
        factory.assert_called_once_with(token="selected-token", session=session,
                                        default={"link_preview_is_disabled": True})
        self.assertEqual(events, ["resolve", "get_me", "database"])
