import ast
import asyncio
import __future__
import html
import json
import re
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock

from aiogram.types import CopyTextButton, InlineKeyboardButton, InlineKeyboardMarkup
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import SendMessage


MAIN_PATH = Path(__file__).resolve().parents[1] / "main_taohua.py"


def load_functions(names, namespace):
    # Avoid loading remote configuration and constructing real bots on import.
    nodes = [node for node in ast.parse(MAIN_PATH.read_text()).body
             if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names]
    for node in nodes:
        node.decorator_list = []
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PATH), "exec",
                 flags=__future__.annotations.compiler_flag), namespace)


class AutopostTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.payload = dict(action="autopost", description="小胖帮胖大叔", tag=["标签1", "标签2"])
        self.state = SimpleNamespace(get_state=AsyncMock(return_value="waiting_intro"),
                                     set_state=AsyncMock(), set_data=AsyncMock(), clear=AsyncMock())
        self.namespace = dict(
            json=json, re=re, INTRO_MIN_LEN=5, INTRO_MAX_LEN=200,
            blacklist_store=SimpleNamespace(is_blocked=AsyncMock(return_value=False)),
            received_media_store=SimpleNamespace(is_accepted=AsyncMock(return_value=False)),
            censor=SimpleNamespace(check_content=Mock(return_value="allowed")),
            _ban_violating_intro=AsyncMock(),
            _extract_media_dict=Mock(return_value=dict(
                file_type="video", file_id="video-id", file_unique_id="unique-id",
                thumb_file_id="thumb-id", caption="normal intro")),
            storyboard_integration=SimpleNamespace(enqueue_video=Mock()), bot=object(),
            _telegram_call_with_retry=AsyncMock(), _send_media_to_backup_bot=AsyncMock(),
            _run_intro_publish=AsyncMock(),
        )
        load_functions({"_parse_autopost_caption", "on_media"}, self.namespace)

    def message(self, caption=None, message_id=10):
        return SimpleNamespace(from_user=SimpleNamespace(id=7), video=object(), document=None,
                               caption=caption, message_id=message_id,
                               chat=SimpleNamespace(id=7), reply=AsyncMock())

    def parse(self, payload):
        return self.namespace["_parse_autopost_caption"](json.dumps(payload, ensure_ascii=False))

    def test_normal_caption_and_other_actions_use_manual_flow(self):
        for caption in (None, "普通媒体介绍", "{普通媒体介绍}", '["autopost"]', '{"action": "manual"}'):
            with self.subTest(caption=caption):
                self.assertIsNone(self.namespace["_parse_autopost_caption"](caption))

    def test_description_and_tags_are_normalized(self):
        self.payload.update(description="  小胖帮胖大叔  ", tag=[" #标签1 ", "标签1", "##标签2", "", " # "])
        self.assertEqual(self.parse(self.payload), dict(description="小胖帮胖大叔", tags=["标签1", "标签2"]))
        self.payload["tag"] = []
        self.assertEqual(self.parse(self.payload)["tags"], [])

    def test_invalid_fields_are_rejected(self):
        for key, value in (("description", None), ("description", "短"),
                           ("description", "长" * 201), ("tag", None),
                           ("tag", "标签1"), ("tag", [1]), ("tag", [True])):
            with self.subTest(key=key, value=value):
                with self.assertRaisesRegex(ValueError, key):
                    self.parse({**self.payload, key: value})
        for key in ("description", "tag"):
            with self.assertRaisesRegex(ValueError, key):
                self.parse({k: v for k, v in self.payload.items() if k != key})

    async def test_autopost_passes_media_and_tags_without_touching_fsm(self):
        message = self.message(json.dumps(self.payload))
        await self.namespace["on_media"](message, self.state)
        call = self.namespace["_run_intro_publish"].await_args
        self.assertEqual(call.args[:3], (message, None, "小胖帮胖大叔"))
        self.assertEqual(call.args[3]["tags"], ["标签1", "标签2"])
        self.assertEqual(call.args[3]["source_message_id"], 10)
        self.assertEqual(call.args[3]["file_unique_id"], "unique-id")
        self.namespace["_send_media_to_backup_bot"].assert_awaited_once_with(message)
        self.namespace["storyboard_integration"].enqueue_video.assert_called_once()
        self.namespace["censor"].check_content.assert_called_once_with("小胖帮胖大叔\n标签1\n标签2")
        for method in vars(self.state).values():
            method.assert_not_awaited()

    async def test_plain_caption_still_asks_for_intro_and_tags(self):
        self.namespace.update(
            IntroStates=SimpleNamespace(waiting_intro=SimpleNamespace(state="waiting_intro")),
            html=html, Path=Path, CHINESE_RE=re.compile(r"[\u4e00-\u9fff]"), bot_name="testbot",
            InlineKeyboardMarkup=InlineKeyboardMarkup, InlineKeyboardButton=InlineKeyboardButton,
            CopyTextButton=CopyTextButton, _ask_intro=AsyncMock(),
        )
        message = self.message("普通媒体介绍")
        await self.namespace["on_media"](message, self.state)
        self.state.set_state.assert_awaited_once()
        self.state.set_data.assert_awaited_once()
        self.namespace["_ask_intro"].assert_awaited_once()
        self.namespace["_run_intro_publish"].assert_not_awaited()

    async def test_invalid_json_and_fields_stop_without_side_effects(self):
        for caption in ('{"action":"autopost",}', json.dumps({**self.payload, "tag": "bad"})):
            message = self.message(caption)
            await self.namespace["on_media"](message, self.state)
            self.assertIn("自动发布失败", message.reply.await_args.args[0])
        self.namespace["_extract_media_dict"].assert_not_called()
        self.namespace["_send_media_to_backup_bot"].assert_not_awaited()
        self.namespace["_run_intro_publish"].assert_not_awaited()
        self.state.set_data.assert_not_awaited()

    async def test_banned_intro_or_tag_stops_before_processing_media(self):
        self.namespace["censor"].check_content.return_value = "ban"
        message = self.message(json.dumps(self.payload))
        await self.namespace["on_media"](message, self.state)
        self.namespace["_ban_violating_intro"].assert_awaited_once()
        self.namespace["_extract_media_dict"].assert_not_called()
        self.namespace["_run_intro_publish"].assert_not_awaited()

    async def test_duplicate_and_blacklisted_uploads_do_not_publish(self):
        self.namespace["received_media_store"].is_accepted.return_value = True
        await self.namespace["on_media"](self.message(json.dumps(self.payload)), self.state)
        self.namespace["blacklist_store"].is_blocked.return_value = True
        await self.namespace["on_media"](self.message(json.dumps(self.payload)), self.state)
        self.namespace["_run_intro_publish"].assert_not_awaited()
        self.namespace["_send_media_to_backup_bot"].assert_not_awaited()

    async def test_parallel_uploads_keep_independent_data(self):
        entered = 0
        ready = asyncio.Event()
        results = []

        async def publish(message, state, text, data):
            nonlocal entered
            entered += 1
            if entered == 2:
                ready.set()
            await asyncio.wait_for(ready.wait(), 1)
            results.append((text, data["tags"], data["source_message_id"]))

        self.namespace["_run_intro_publish"] = publish
        await asyncio.gather(*(
            self.namespace["on_media"](self.message(json.dumps({
                **self.payload, "description": f"媒体介绍内容{index}", "tag": [f"标签{index}"]
            }), message_id=index), self.state)
            for index in (1, 2)
        ))
        self.assertCountEqual(results, [(f"媒体介绍内容{i}", [f"标签{i}"], i) for i in (1, 2)])
        self.state.set_data.assert_not_awaited()

    async def test_publish_failure_without_fsm_preserves_uncertain_claim(self):
        release = AsyncMock()
        self.namespace.update(TelegramNetworkError=TelegramNetworkError)
        self.namespace["received_media_store"].release_pending_batch = release
        load_functions({"_handle_intro_publish_failure"}, self.namespace)
        message = self.message()
        result = await self.namespace["_handle_intro_publish_failure"](
            message, None, "batch", TelegramNetworkError(SendMessage(chat_id=7, text="post"), "timeout"))
        self.assertIn("尚未确认", result)
        release.assert_not_awaited()
        result = await self.namespace["_handle_intro_publish_failure"](
            message, None, "batch", RuntimeError("rejected"))
        self.assertIn("发布失败", result)
        release.assert_awaited_once_with("batch")

    async def test_publish_outcomes_do_not_require_fsm(self):
        async def telegram_call(label, operation, **kwargs):
            return await operation()

        # Exercise publication with Telegram and storage isolated; reward service failure
        # is intentionally tolerated by the existing publisher after a successful post.
        self.namespace.update(
            html=html, InlineKeyboardMarkup=InlineKeyboardMarkup,
            InlineKeyboardButton=InlineKeyboardButton, CopyTextButton=CopyTextButton,
            _prepare_intro_thumbnail=AsyncMock(), encode_file_url=Mock(return_value="https://example.com/media"),
            to_mars=lambda text: text, _claim_taohua_upload=AsyncMock(return_value="batch"),
            _record_taohua_upload=AsyncMock(return_value=True), _pin_intro_post=AsyncMock(),
            _telegram_call_with_retry=telegram_call, ParseMode=SimpleNamespace(HTML="HTML"),
            CHAT_PUBLIC_GROUP_ID=123, CHAT_PUBLIC_THREAD_ID=0, SUBSRCIBE_PREVIEW_CHANNEL_ID=0,
            bot=SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=99))),
            app_now=Mock(side_effect=RuntimeError("reward service unavailable")),
        )
        load_functions({"_publish_intro"}, self.namespace)
        data = dict(file_type="video", file_id="file-id", tags=["标签1", "标签2"])
        message = self.message()
        result = await self.namespace["_publish_intro"](message, None, "小胖帮胖大叔", data)
        self.assertIn("已发布", result)
        self.assertEqual(self.namespace["_record_taohua_upload"].await_args.kwargs["tags"], "#标签1 #标签2")
        self.namespace["_pin_intro_post"].assert_awaited_once_with(99)

        self.namespace["_record_taohua_upload"].return_value = False
        result = await self.namespace["_publish_intro"](message, None, "小胖帮胖大叔", data)
        self.assertIn("数据库记录失败", result)
        self.namespace["_claim_taohua_upload"].return_value = None
        result = await self.namespace["_publish_intro"](message, None, "小胖帮胖大叔", data)
        self.assertIn("正在处理中", result)

    async def test_result_is_sent_when_initial_progress_notification_fails(self):
        self.namespace.update(
            asyncio=asyncio, _acknowledge_intro=AsyncMock(return_value=None),
            _publish_intro=AsyncMock(return_value="✅ 投稿已发布，感谢分享！"),
        )
        load_functions({"_run_intro_publish"}, self.namespace)
        message = self.message()
        await self.namespace["_run_intro_publish"](message, None, "小胖帮胖大叔", {})
        message.reply.assert_awaited_once_with("✅ 投稿已发布，感谢分享！")


if __name__ == "__main__":
    unittest.main()
