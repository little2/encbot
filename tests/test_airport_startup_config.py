import ast
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock


class AirportStartupConfigTests(unittest.IsolatedAsyncioTestCase):
    def load_startup(self, config):
        # Avoid importing the entrypoint, which loads remote config and stores.
        tree = ast.parse((Path(__file__).resolve().parents[1] / "main_airport.py").read_text())
        configure = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                         and node.name == "_configure_terminal_channel")
        main = next(node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                    and node.name == "main")
        startup = next(node for node in main.body if isinstance(node, ast.Try))
        # Run the real startup sequence through database initialization only.
        prefix = []
        for statement in startup.body:
            prefix.append(statement)
            if (isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Await)
                    and isinstance(statement.value.value, ast.Call)
                    and isinstance(statement.value.value.func, ast.Name)
                    and statement.value.value.func.id == "_initialize_database"):
                break
        main.body = [ast.Global(names=["bot_name"]), *prefix]

        async def telegram_call(_name, operation):
            return await operation()

        captured = []
        namespace = {
            "shadow_bot": None,
            "SharedConfig": SimpleNamespace(get=Mock(return_value=config)),
            "os": SimpleNamespace(getenv=lambda _name, default: default),
            "bot": SimpleNamespace(
                get_me=AsyncMock(return_value=SimpleNamespace(username="target_bot")),
                get_chat=AsyncMock(return_value=SimpleNamespace(linked_chat_id=-200)),
            ),
            "_telegram_call_with_retry": telegram_call,
        }

        async def initialize():
            captured.append((namespace["AIRPORT_LOBBY_GROUP_ID"], namespace["TERMINAL_CHANNEL_ID"],
                             namespace["TERMINAL_CHANNEL_THREAD_ID"]))

        namespace["_initialize_database"] = AsyncMock(side_effect=initialize)
        module = ast.fix_missing_locations(ast.Module(body=[configure, main], type_ignores=[]))
        exec(compile(module, "<airport startup>", "exec"), namespace)
        return namespace, captured

    async def test_database_receives_resolved_chat_ids(self):
        namespace, captured = self.load_startup({
            "other": {"admin_bot": "other_bot", "chat_id": -999},
            "target": {"admin_bot": "target_bot", "chat_id": -100, "thread_id": 7},
        })
        await namespace["main"]()
        self.assertEqual(captured, [(-200, -100, 7)])
        namespace["bot"].get_chat.assert_awaited_once_with(chat_id=-100)

    async def test_missing_config_still_initializes_chat_ids(self):
        for config in (None, {}, []):
            with self.subTest(config=config):
                namespace, captured = self.load_startup(config)
                await namespace["main"]()
                self.assertEqual(captured, [(0, 0, 0)])
                namespace["bot"].get_chat.assert_not_awaited()

    async def test_shadow_queries_linked_chat_when_main_bot_cannot_access_it(self):
        namespace, captured = self.load_startup({
            "target": {"admin_bot": "target_bot", "chat_id": -100, "thread_id": 7},
        })
        namespace["bot"].get_chat.side_effect = RuntimeError("bot is not a member")
        shadow = SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(linked_chat_id=-300)))
        namespace["shadow_bot"] = shadow
        await namespace["main"]()
        shadow.get_chat.assert_awaited_once_with(chat_id=-100)
        namespace["bot"].get_chat.assert_not_awaited()
        self.assertEqual(captured, [(-300, -100, 7)])

    async def test_chat_lookup_failure_stops_before_database_initialization(self):
        namespace, captured = self.load_startup({
            "target": {"admin_bot": "target_bot", "chat_id": -100},
        })
        namespace["bot"].get_chat.side_effect = RuntimeError("chat unavailable")
        await namespace["main"]()
        namespace["_initialize_database"].assert_not_awaited()
        self.assertEqual(captured, [])
