import unittest
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

from aiogram.exceptions import TelegramForbiddenError
from aiogram.methods import GetChatMember

from utils.control_panel import ControlPanel
from utils.chat_membership import UserbotRestrictedError
from utils.airport_async_stores import create_airport_stores


class ControlPanelTests(unittest.IsolatedAsyncioTestCase):
	async def test_private_chat_check_includes_admins_and_does_not_block_promotion(self):
		admin = SimpleNamespace(status="administrator")
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(side_effect=[
			admin, admin, SimpleNamespace(status="member"), admin, admin,
		]))
		resolve = AsyncMock(side_effect=[201, 202])
		repair = AsyncMock()
		start = AsyncMock(side_effect=[False, RuntimeError("history unavailable"), True])
		result = await ControlPanel({}).check_bot_group_admin_permissions(
			bot, "current_bot", [("TERMINAL_CHANNEL_ID", -10)], AsyncMock(), repair,
			resolve_bot_id=resolve, start_bot_if_needed=start,
			load_tower_usernames=AsyncMock(return_value=["@CURRENT_BOT", "first_bot", "second_bot", "FIRST_BOT"]),
		)
		self.assertEqual(start.await_args_list, [call(123, "current_bot"), call(201, "first_bot"), call(202, "second_bot")])
		repair.assert_awaited_once_with(-10, 201, "first_bot")
		self.assertEqual(result.count("航站管理员配置成功"), 3)
		self.assertIn("塔台私聊检查失败] @first_bot", result)
		self.assertIn("已向 @second_bot 发送 /start", result)

	async def test_database_bots_are_added_to_current_terminal(self):
		member = SimpleNamespace(status="member")
		admin = SimpleNamespace(status="administrator")
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(side_effect=[
			admin, member, admin, member, admin,
		]))
		panel = ControlPanel({"terminal_channels": {
			"a": {"admin_bot": "first_bot", "chat_id": -999},
			"b": {"admin_bot": "@second_bot", "chat_id": -888},
			"duplicate": {"admin_bot": "FIRST_BOT"},
			"invalid": None,
			"empty": {},
		}})
		resolve = AsyncMock(side_effect=[201, 202])
		repair = AsyncMock()
		load = AsyncMock(return_value=["first_bot", "@second_bot", "FIRST_BOT", None, ""])
		result = await panel.check_bot_group_admin_permissions(
			bot, "example_bot", [("TERMINAL_CHANNEL_ID", -10)], AsyncMock(), repair,
			resolve_bot_id=resolve,
			load_tower_usernames=load,
		)
		load.assert_awaited_once_with()
		self.assertEqual(resolve.await_args_list, [call("first_bot"), call("second_bot")])
		self.assertEqual(repair.await_args_list, [
			call(-10, 201, "first_bot"), call(-10, 202, "second_bot"),
		])
		self.assertEqual(result.count("航站管理员配置成功"), 2)

	async def test_terminal_bot_failure_continues_and_shadow_fallback_is_verified(self):
		admin = SimpleNamespace(status="administrator")
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(return_value=admin))
		shadow = SimpleNamespace(id=456, get_chat_member=AsyncMock(side_effect=[
			SimpleNamespace(status="member"),
			SimpleNamespace(status="administrator", can_promote_members=True, can_manage_chat=True),
			admin,
		]), promote_chat_member=AsyncMock(return_value=True))
		panel = ControlPanel({"terminal_channels": {
			"a": {"admin_bot": "bad_bot"}, "b": {"admin_bot": "good_bot"},
		}})
		repair = AsyncMock(side_effect=UserbotRestrictedError())
		result = await panel.check_bot_group_admin_permissions(
			bot, "example_bot", [("TERMINAL_CHANNEL_ID", -10)], AsyncMock(), repair, shadow,
			AsyncMock(side_effect=[ValueError("unknown bot"), 202]),
			load_tower_usernames=AsyncMock(return_value=["bad_bot", "good_bot"]),
		)
		self.assertIn("配置失败] @bad_bot", result)
		self.assertIn("配置成功] @good_bot", result)
		shadow.promote_chat_member.assert_awaited_once_with(chat_id=-10, user_id=202, can_manage_chat=True)
		repair.assert_awaited_once_with(-10, 202, "good_bot")

	async def test_terminal_bot_sync_requires_configured_terminal_and_resolver(self):
		panel = ControlPanel({"terminal_channels": {"a": {"admin_bot": "other_bot"}}})
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(return_value=SimpleNamespace(status="administrator")))
		repair, resolve = AsyncMock(), AsyncMock()
		result = await panel.check_bot_group_admin_permissions(
			bot, "example_bot", [], AsyncMock(), repair, resolve_bot_id=resolve,
			load_tower_usernames=AsyncMock(return_value=["other_bot"]),
		)
		self.assertIn("TERMINAL_CHANNEL_ID 尚未配置", result)
		resolve.assert_not_awaited()
		repair.assert_not_awaited()
		result = await panel.check_bot_group_admin_permissions(
			bot, "example_bot", [("TERMINAL_CHANNEL_ID", -10)], AsyncMock(),
			load_tower_usernames=AsyncMock(return_value=["other_bot"]),
		)
		self.assertIn("userbot 未启用", result)

	async def test_database_failure_is_in_report(self):
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(return_value=SimpleNamespace(status="administrator")))
		resolve = AsyncMock()
		result = await ControlPanel({}).check_bot_group_admin_permissions(
			bot, "example_bot", [("TERMINAL_CHANNEL_ID", -10)], AsyncMock(),
			resolve_bot_id=resolve,
			load_tower_usernames=AsyncMock(side_effect=RuntimeError("database offline")),
		)
		self.assertIn("无法从数据库读取塔台机器人: database offline", result)
		resolve.assert_not_awaited()

	async def test_empty_database_does_not_use_configured_admin_bots(self):
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(return_value=SimpleNamespace(status="administrator")))
		resolve = AsyncMock()
		result = await ControlPanel({"terminal_channels": {"a": {"admin_bot": "old_bot"}}}).check_bot_group_admin_permissions(
			bot, "example_bot", [("TERMINAL_CHANNEL_ID", -10)], AsyncMock(),
			resolve_bot_id=resolve, load_tower_usernames=AsyncMock(return_value=[]),
		)
		resolve.assert_not_awaited()
		self.assertNotIn("old_bot", result)

	async def test_database_selects_only_used_towers_newest_first(self):
		with tempfile.TemporaryDirectory() as directory:
			stores = await create_airport_stores(backend="sqlite", sqlite_path=Path(directory) / "test.sqlite3")
			try:
				async with stores._database.transaction(write=True) as conn:
					for bot_id, name, status, category, created in (
						(1, "old_tower", "used", "tower", 10),
						(2, "new_tower", "used", "tower", 20),
						(3, "banned_tower", "ban", "tower", 30),
						(4, "runway_bot", "used", "runway", 40),
					):
						await conn.execute("""
							INSERT INTO managed_bots (bot_id, bot_username, bot_status, bot_category, created_at, bot_token, updated_at)
							VALUES ($1, $2, $3, $4, $5, 'test', $5)
						""", bot_id, name, status, category, created)
				self.assertEqual(await stores.list_active_tower_usernames(), ["new_tower", "old_tower"])
			finally:
				await stores.close()

	async def test_send_to_control_panel_uses_config_and_closes_session(self):
		bot = SimpleNamespace(
			send_message=AsyncMock(),
			session=SimpleNamespace(close=AsyncMock()),
		)
		with patch("utils.control_panel.Bot", return_value=bot) as bot_factory:
			await ControlPanel(
				{
					"control_channel": -100123,
					"board_id": 42,
					"switch_bot_token": "test-token",
				},
			).send("notice")

		bot_factory.assert_called_once()
		bot.send_message.assert_awaited_once_with(
			chat_id=-100123,
			message_thread_id=42,
			text="notice",
		)
		bot.session.close.assert_awaited_once()

	async def test_missing_control_channel_does_not_create_bot(self):
		with patch("utils.control_panel.Bot") as bot_factory:
			await ControlPanel(
				{"switch_bot_token": "test-token"},
			).send("notice")

		bot_factory.assert_not_called()

	async def test_group_permission_check_reports_status_and_sends_notice(self):
		bot = SimpleNamespace(
			id=123,
			get_chat_member=AsyncMock(
				return_value=SimpleNamespace(status="administrator")
			),
		)
		async def call(_name, operation):
			return await operation()

		telegram_call = AsyncMock(side_effect=call)
		panel = ControlPanel({"control_channel": -100123})
		with patch.object(panel, "send", new=AsyncMock()) as send:
			result = await panel.check_bot_group_admin_permissions(
				bot=bot,
				bot_name="example_bot",
				groups=(("CHAT_PUBLIC_GROUP_ID", -100456),),
				telegram_call=telegram_call,
			)

		self.assertIn("example_bot", result)
		self.assertIn("群组检查成功", result)
		bot.get_chat_member.assert_awaited_once_with(
			chat_id=-100456,
			user_id=123,
		)
		telegram_call.assert_awaited_once()
		send.assert_awaited_once_with(result)

	async def test_group_repair_verifies_status_and_continues_after_failure(self):
		admin = SimpleNamespace(status="administrator")
		member = SimpleNamespace(status="member")
		inaccessible = TelegramForbiddenError(GetChatMember(chat_id=-10, user_id=123), "bot is not a member")
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(side_effect=[
			inaccessible, admin,  # Added to a private chat, then verified.
			member,              # Promotion refused in this group.
			member, member,      # A repair returned but the bot is still a member.
			admin,               # Already an admin.
		]))
		repair = AsyncMock(side_effect=[None, PermissionError("cannot promote"), None])
		result = await ControlPanel({}).check_bot_group_admin_permissions(
			bot, "example_bot", [("A", -10), ("B", -20), ("C", -30), ("D", -40)], AsyncMock(), repair,
		)
		self.assertEqual(repair.await_args_list, [
			call(-10, 123, "example_bot"), call(-20, 123, "example_bot"), call(-30, 123, "example_bot"),
		])
		self.assertEqual(result.count("群组检查成功"), 2)
		self.assertIn("cannot promote", result)
		self.assertIn("群组权限不足", result)

	async def test_report_prompts_replacement_without_repairing_kicked_bot(self):
		error = TelegramForbiddenError(GetChatMember(chat_id=-10, user_id=123), "bot was kicked from the supergroup chat")
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(side_effect=[error, SimpleNamespace(status="kicked")]))
		repair = AsyncMock()
		result = await ControlPanel({}).check_bot_group_admin_permissions(
			bot, "example_bot", [("LOBBY", -10), ("TERMINAL", -20)], AsyncMock(), repair,
		)
		repair.assert_not_awaited()
		self.assertEqual(result.splitlines()[1:], [
			"LOBBY=-10：機器人已被封鎖，需要更換機器人。",
			"TERMINAL=-20：機器人已被封鎖，需要更換機器人。",
		])

	async def test_restricted_userbot_reports_repair_failure_and_checks_next_group(self):
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(side_effect=[
			SimpleNamespace(status="member"), SimpleNamespace(status="administrator"),
		]))
		repair = AsyncMock(side_effect=UserbotRestrictedError())
		result = await ControlPanel({}).check_bot_group_admin_permissions(
			bot, "example_bot", [("DUTY_FREE", -10), ("LOBBY", -20)], AsyncMock(), repair,
		)
		self.assertIn("[自动设置管理员失败] DUTY_FREE=-10", result)
		self.assertIn("USER_RESTRICTED", result)
		self.assertIn("手动", result)
		self.assertIn("[群组检查成功] 机器人已在 LOBBY", result)
		self.assertNotIn("群组检查失败", result)
		repair.assert_awaited_once_with(-10, 123, "example_bot")

	async def test_shadow_promotes_after_userbot_failure_or_unverified_repair(self):
		for failure in (UserbotRestrictedError(), PermissionError("cannot promote"), None):
			with self.subTest(failure=failure):
				member = SimpleNamespace(status="member")
				admin = SimpleNamespace(status="administrator")
				bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(
					side_effect=[member, admin] if failure else [member, member, admin],
				))
				shadow = SimpleNamespace(id=456, get_chat_member=AsyncMock(return_value=SimpleNamespace(
					status="administrator", can_promote_members=True, can_invite_users=True,
					can_delete_messages=False, can_manage_chat=True,
				)), promote_chat_member=AsyncMock(return_value=True))
				repair = AsyncMock(side_effect=failure)
				result = await ControlPanel({}).check_bot_group_admin_permissions(
					bot, "example_bot", [("LOBBY", -10)], AsyncMock(), repair, shadow,
				)
				repair.assert_awaited_once_with(-10, 123, "example_bot")
				shadow.promote_chat_member.assert_awaited_once_with(
					chat_id=-10, user_id=123, can_manage_chat=True, can_invite_users=True,
				)
				self.assertIn("群组检查成功", result)

	async def test_missing_bot_is_invited_before_shadow_promotes(self):
		error = TelegramForbiddenError(GetChatMember(chat_id=-10, user_id=123), "bot is not a member")
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(side_effect=[
			error, SimpleNamespace(status="administrator"),
		]))
		events = []
		async def repair(*args):
			events.append("invite")
			raise UserbotRestrictedError()
		async def promote(**kwargs):
			events.append("shadow_promote")
		shadow = SimpleNamespace(id=456, get_chat_member=AsyncMock(return_value=SimpleNamespace(
			status="administrator", can_promote_members=True, can_manage_chat=True,
		)), promote_chat_member=AsyncMock(side_effect=promote))
		result = await ControlPanel({}).check_bot_group_admin_permissions(
			bot, "example_bot", [("LOBBY", -10)], AsyncMock(), repair, shadow,
		)
		self.assertEqual(events, ["invite", "shadow_promote"])
		self.assertIn("群组检查成功", result)

	async def test_shadow_failure_reports_both_errors_and_continues(self):
		bot = SimpleNamespace(id=123, get_chat_member=AsyncMock(side_effect=[
			SimpleNamespace(status="member"), SimpleNamespace(status="administrator"),
		]))
		shadow = SimpleNamespace(id=456, get_chat_member=AsyncMock(return_value=SimpleNamespace(
			status="administrator", can_promote_members=False,
		)), promote_chat_member=AsyncMock())
		result = await ControlPanel({}).check_bot_group_admin_permissions(
			bot, "example_bot", [("A", -10), ("B", -20)], AsyncMock(),
			AsyncMock(side_effect=UserbotRestrictedError()), shadow,
		)
		self.assertIn("USER_RESTRICTED", result)
		self.assertIn("shadow_bot 在群组中没有添加管理员的权限", result)
		self.assertIn("群组检查成功", result)
		shadow.promote_chat_member.assert_not_awaited()
