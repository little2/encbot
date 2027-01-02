from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from aiogram import Bot
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from utils.chat_membership import BotKickedError, UserbotRestrictedError, get_chat_member


class ControlPanel:
	def __init__(self, config: dict) -> None:
		self.config = config

	'''
	用来检查机器人是否在指定群组或频道中担任管理员，并尝试自动补齐管理员身份，最后返回一份文字报告。
	'''
	async def check_bot_group_admin_permissions(
		self,
		bot: Bot,
		bot_name: str,
		groups: Sequence[tuple[str, int]],
		telegram_call: Callable[
			[str, Callable[[], Awaitable[Any]]],
			Awaitable[Any],
		],
		ensure_admin: Callable[[int, int, str], Awaitable[None]] | None = None,
		shadow_bot: Bot | None = None,
		resolve_bot_id: Callable[[str], Awaitable[int]] | None = None,
		load_tower_usernames: Callable[[], Awaitable[Sequence[str]]] | None = None,
		start_bot_if_needed: Callable[[int, str], Awaitable[bool]] | None = None,
	) -> str:
		control_panel_chat_id = self.config.get("control_channel")
		notice_text = f"🔔 机器人名称: @{bot_name}\n"

		async def get_bot_status(chat_id: int, target_id: int = bot.id, target_name: str = bot_name):
			lookup_bot = (shadow_bot or bot) if target_id != bot.id else bot
			try:
				member = await get_chat_member(lookup_bot, chat_id, target_id)
				if member.status == "kicked":
					raise BotKickedError()
			except (TelegramBadRequest, TelegramForbiddenError):
				# Telegram can hide a private chat from a bot that has not joined.
				if ensure_admin is None and shadow_bot is None:
					raise
			else:
				if member.status in ("administrator", "creator") or (ensure_admin is None and shadow_bot is None):
					return member

			try:
				# 可选，通过 userbot 邀请机器人入群并设置管理员
				if ensure_admin is not None:
					# The userbot invites missing bots before attempting promotion.
					await ensure_admin(chat_id, target_id, target_name)
					member = await get_chat_member(lookup_bot, chat_id, target_id)
					if member.status in ("administrator", "creator") or shadow_bot is None:
						return member
			except BotKickedError:
				raise
			except Exception as exc:
				if shadow_bot is None:
					raise
				print(f"⚠️ [userbot 设置管理员失败] chat_id={chat_id}: {exc}；尝试 shadow_bot。", flush=True)
				try:
					# 尚未成为管理员或无法访问群组：有 ensure_admin 时先尝试通过 userbot 修复；必要时再尝试 shadow_bot。
					await self._promote_with_shadow_bot(shadow_bot, chat_id, target_id)
				except Exception as shadow_exc:
					raise PermissionError(
						f"userbot 设置失败: {exc}；shadow_bot 设置失败: {shadow_exc}"
					) from shadow_exc
			else:
				await self._promote_with_shadow_bot(shadow_bot, chat_id, target_id)
			return await get_chat_member(lookup_bot, chat_id, target_id)

		async def check_private_chat(target_id: int, target_name: str) -> None:
			nonlocal notice_text
			if start_bot_if_needed is None:
				return
			try:
				if await start_bot_if_needed(target_id, target_name):
					notice_text += f"✅[塔台私聊] 已向 @{target_name} 发送 /start。\n"
			except Exception as exc:
				notice_text += f"⚠️[塔台私聊检查失败] @{target_name}：{exc}\n"

		await check_private_chat(bot.id, bot_name)
		for setting_name, chat_id in groups:
			if chat_id == 0:
				print(
					f"❌[群组设置错误] {setting_name} 尚未配置。",
					flush=True,
				)
				continue

			try:
				bot_status = await get_bot_status(chat_id)
			except BotKickedError as exc:
				notice_text += f"{setting_name}={chat_id}：{exc}\n"
				continue
			except UserbotRestrictedError as exc:
				notice_text += f"❌[自动设置管理员失败] {setting_name}={chat_id}：{exc}\n"
				continue
			except TelegramBadRequest as exc:
				if "chat not found" in str(exc).lower():
					notice_text += (
						f"❌[群组设置错误] {setting_name}={chat_id} 找不到群组。"
						"请确认群组 ID 正确，并将机器人加入群组及设为管理员。\n"
					)
					continue

				notice_text += (
					f"❌[群组检查失败] 无法检查 {setting_name}={chat_id}: {exc}\n"
				)
				continue
			except Exception as exc:
				notice_text += (
					f"❌[群组检查失败] 无法检查 {setting_name}={chat_id}: {exc}\n"
				)
				continue

			if bot_status.status not in ("administrator", "creator"):
				notice_text += (
					f"❌[群组权限不足] 机器人在 {setting_name} = {chat_id} 中的身份为 "
					f"{bot_status.status}，请将机器人设为管理员。\n"
				)
				continue
			notice_text += (
				f"✅[群组检查成功] 机器人已在 {setting_name} = {chat_id} 中并具有管理员权限。\n"
			)

		#确保这些机器人在 TERMINAL_CHANNEL_ID 中具有管理员身份。

		if load_tower_usernames is not None:
			terminal_chat_id = dict(groups).get("TERMINAL_CHANNEL_ID", 0)
			if not terminal_chat_id:
				notice_text += "❌[航站管理员配置失败] TERMINAL_CHANNEL_ID 尚未配置。\n"
			else:
				try:
					tower_usernames = await load_tower_usernames()
				except Exception as exc:
					notice_text += f"❌[航站管理员配置失败] 无法从数据库读取塔台机器人: {exc}\n"
					tower_usernames = []
				seen_names: set[str] = set()
				for username in tower_usernames:
					target_name = str(username or "").strip().lstrip("@")
					if not target_name or target_name.lower() in seen_names:
						continue
					seen_names.add(target_name.lower())
					try:
						if target_name.lower() == bot_name.lstrip("@").lower():
							target_id = bot.id
						elif resolve_bot_id is not None:
							target_id = await resolve_bot_id(target_name)
							await check_private_chat(target_id, target_name)
						else:
							raise RuntimeError("userbot 未启用，无法解析塔台机器人用户名并邀请入群")
						member = await get_bot_status(terminal_chat_id, target_id, target_name)
						if member.status not in ("administrator", "creator"):
							raise PermissionError(f"操作后身份仍为 {member.status}")
					except Exception as exc:
						notice_text += f"❌[航站管理员配置失败] @{target_name} → {terminal_chat_id}: {exc}\n"
					else:
						notice_text += f"✅[航站管理员配置成功] @{target_name} 已在 {terminal_chat_id} 中并具有管理员权限。\n"

		if notice_text:
			print(notice_text, flush=True)
			if int(control_panel_chat_id or 0) < 0:
				try:
					await telegram_call(
						"send startup permission report",
						lambda: self.send(notice_text),
					)
				except TelegramBadRequest as exc:
					print(
						f"⚠️ [群组检查通知未发送] ControlPanel={control_panel_chat_id}: {exc}",
						flush=True,
					)
					if "chat not found" in str(exc).lower():
						print(
							"请确认 control_panel_chat_id 正确，并向"
							f" @{bot_name} 发送私聊消息，按下 Start 或发送 /start。",
							flush=True,
						)
				except Exception as exc:
					print(
						f"⚠️ [群组检查通知未发送] control_panel_chat_id={control_panel_chat_id}: {exc}",
						flush=True,
					)
			else:
				print(
					"⚠️ [群组检查通知未发送] control_panel_chat_id 尚未配置。",
					flush=True,
				)
		return notice_text

	@staticmethod
	async def _promote_with_shadow_bot(shadow_bot: Bot, chat_id: int, bot_id: int) -> None:
		member = await get_chat_member(shadow_bot, chat_id, shadow_bot.id)
		if member.status != "administrator" or not member.can_promote_members:
			raise PermissionError("shadow_bot 在群组中没有添加管理员的权限")
		# Only delegate rights held by the shadow bot, without allowing further promotion.
		rights = {
			name: True
			for name in (
				"can_manage_chat", "can_change_info", "can_delete_messages",
				"can_restrict_members", "can_invite_users", "can_manage_video_chats",
				"can_post_messages", "can_edit_messages", "can_pin_messages",
				"can_manage_topics", "can_post_stories", "can_edit_stories", "can_delete_stories",
			)
			if getattr(member, name, False)
		}
		await shadow_bot.promote_chat_member(chat_id=chat_id, user_id=bot_id, **rights)

	async def send(self, message_text: str) -> None:
		control_panel_chat_id = self.config.get("control_channel")

		raw_board_id = self.config.get("board_id")
		board_id = int(raw_board_id) if str(raw_board_id or "").strip() else None

		
		switch_bot_token = self.config.get("switch_bot_token")

		if not switch_bot_token:
			print("❌ No SWITCHBOT_TOKEN found, skipping sending message to control panel.", flush=True)
			return

		if not control_panel_chat_id:
			print("❌ No control panel chat ID found.", flush=True)
			return

		switchbot = Bot(
			token=switch_bot_token,
			default=DefaultBotProperties(parse_mode=ParseMode.HTML),
		)
		try:
			await switchbot.send_message(
				chat_id=control_panel_chat_id,
				message_thread_id=board_id,
				text=message_text,
			)
		except Exception as exc:
			print(f"❌ Failed to send message to control panel: {exc}", flush=True)
		finally:
			await switchbot.session.close()
