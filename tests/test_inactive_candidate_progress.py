import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock


class InactiveCandidateProgressTests(unittest.IsolatedAsyncioTestCase):
    def load_query(self, store, predicate, clock):
        tree = ast.parse((Path(__file__).resolve().parents[1] / "main_airport.py").read_text())
        node = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                    and n.name == "_get_inactive_candidates")
        namespace = {
            "user_expire_cache": store, "_is_inactive_candidate": predicate,
            "asyncio": SimpleNamespace(get_running_loop=lambda: SimpleNamespace(time=lambda: clock[0])),
        }
        exec(compile(ast.Module(body=[node], type_ignores=[]), "<inactive query>", "exec",
                     flags=__import__("__future__").annotations.compiler_flag), namespace)
        return namespace["_get_inactive_candidates"]

    async def test_progress_is_visible_before_reading_users_and_throttled_while_scanning(self):
        progress = SimpleNamespace(edit_text=AsyncMock())
        clock = [0.0]

        async def list_users():
            self.assertIn("正在读取", progress.edit_text.await_args.args[0])
            return {3: SimpleNamespace(expire_timestamp=10), 1: SimpleNamespace(expire_timestamp=10),
                    2: SimpleNamespace(expire_timestamp=20)}

        async def predicate(user_id, now):
            clock[0] += 1
            return user_id != 2

        query = self.load_query(SimpleNamespace(list_users=list_users), predicate, clock)
        candidates = await query(100, progress_message=progress)
        self.assertEqual([user_id for user_id, _ in candidates], [1, 3])
        updates = [call.args[0] for call in progress.edit_text.await_args_list]
        self.assertEqual(len(updates), 4)
        self.assertIn("2/3（66%）", updates[2])
        self.assertIn("候选：2 人", updates[-1])

    async def test_empty_users_finish_without_division_by_zero(self):
        progress = SimpleNamespace(edit_text=AsyncMock())
        query = self.load_query(SimpleNamespace(list_users=AsyncMock(return_value={})), AsyncMock(), [0])
        self.assertEqual(await query(100, progress_message=progress), [])
        self.assertIn("已检查：0/0", progress.edit_text.await_args.args[0])

    async def test_query_failure_is_reported_and_notification_failure_does_not_stop_scan(self):
        progress = SimpleNamespace(edit_text=AsyncMock())
        query = self.load_query(SimpleNamespace(list_users=AsyncMock(side_effect=RuntimeError("offline"))),
                                AsyncMock(), [0])
        with self.assertRaisesRegex(RuntimeError, "offline"):
            await query(100, progress_message=progress)
        self.assertIn("筛选失败", progress.edit_text.await_args.args[0])
        progress.edit_text.side_effect = RuntimeError("cannot edit")
        query = self.load_query(SimpleNamespace(list_users=AsyncMock(return_value={})), AsyncMock(), [0])
        self.assertEqual(await query(100, progress_message=progress), [])
