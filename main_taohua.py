
import asyncio
import base64
import html
import json
from contextlib import asynccontextmanager
from io import BytesIO
import os

from aiohttp import web
import errno
import re
import secrets
import time
from functools import lru_cache
from aiogram import Dispatcher, Bot, F
from aiogram.enums import ParseMode
from aiogram.client.default import DefaultBotProperties
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import BotCommand, BotCommandScopeAllPrivateChats, BufferedInputFile, CallbackQuery, ChatJoinRequest, CopyTextButton, ForceReply, InlineKeyboardButton, InlineKeyboardMarkup, InputMediaDocument, KeyboardButton, Message, ReplyKeyboardMarkup
from aiogram.types import ReplyKeyboardRemove, FSInputFile
from aiogram.types import ErrorEvent

from datetime import datetime, timedelta

from utils.format_utils import FormatUtils
from utils.control_panel import ControlPanel
from utils.media_text_sender import MediaDelivery, MediaTextSender, RECOVERY_CAPTION_PREFIX, media_batches
from utils.parse_utils import ParseUtils
from utils.user_manager import AsyncUserManager, UserManager
from utils.blacklist_utils import BlacklistEntry
from utils.async_stores import (
	BlacklistStore, UserExpireStore, database_keepalive_worker,
)
from utils.airport_async_stores import (
	AirportDatabaseStores,
	BatchStore,
	ReceivedMediaStore,
	create_airport_stores,
)
from utils.database_admin import DatabaseAdminCommands
from utils.peach_exchange_store import (
	remember_peach_exchange_record,
	has_peach_exchange_for_user,
	remove_peach_exchange_for_user,
	bump_alert_button_text,
)
from aiogram.exceptions import (
	TelegramBadRequest,
	TelegramNetworkError,
	TelegramRetryAfter,

)
from aiogram.filters import Command, CommandObject

from pathlib import Path
from shared_config import SharedConfig
SharedConfig.load(True)

from utils.emoji_utils import EmojiUtils

from utils.number_cipher_utils import NumberCipher

from utils.cnchar_convert import to_mars, from_mars

cipher = NumberCipher(
	key=8947499974
)

def _bounded_env_int(name: str, default: int, minimum: int, maximum: int) -> int:
	try:
		value = int(os.getenv(name, str(default)) or default)
	except (TypeError, ValueError):
		value = default
	return min(maximum, max(minimum, value))


SUBSRCIBE_PREVIEW_CHANNEL_ID = int(os.getenv("SUBSRCIBE_PREVIEW_CHANNEL_ID",0))
SUBSRCIBE_PREVIEW_GROUP_ID = int(os.getenv("SUBSRCIBE_PREVIEW_GROUP_ID", 0))

SWITCHBOT_TOKEN = SharedConfig.get("switch_bot_token", "")
X_MAN_BOT_ID = int(SharedConfig.get("x_man_bot_id", 0) or 0)
KEY_MAN_ID = SharedConfig.get("key_man_id", 0)
BOT_TOKEN = SharedConfig.get("my_bot_token", "")
CHAT_ROW = SharedConfig.get("chat","")

DAILY_MAINTENANCE_HOUR = _bounded_env_int("DAILY_MAINTENANCE_HOUR", 4, 0, 23)
DAILY_MAINTENANCE_MINUTE = _bounded_env_int("DAILY_MAINTENANCE_MINUTE", 0, 0, 59)


if CHAT_ROW:
	CHAT_SCHOOL = CHAT_ROW.get("school")
	CHAT_SCHOOL_GROUP_ID = int(os.getenv("CHAT_SCHOOL_GROUP_ID", CHAT_SCHOOL.get("chat_id"))) 
	CHAT_SCHOOL_THREAD_ID = int(os.getenv("CHAT_SCHOOL_THREAD_ID", CHAT_SCHOOL.get("thread_id")))

	CHAT_PUBLIC = CHAT_ROW.get("public")
	CHAT_PUBLIC_GROUP_ID = int(os.getenv("CHAT_PUBLIC_GROUP_ID", CHAT_PUBLIC.get("chat_id"))) 
	CHAT_PUBLIC_THREAD_ID = int(os.getenv("CHAT_PUBLIC_THREAD_ID", CHAT_PUBLIC.get("thread_id")))
	CHAT_PUBLIC_LINK = os.getenv("CHAT_PUBLIC_LINK", CHAT_PUBLIC.get("invite_link"))

	SUBSRCIBE_PREVIEW = CHAT_ROW.get("subscribe_preview")
	SUBSRCIBE_PREVIEW_CHANNEL_ID = int(os.getenv("SUBSRCIBE_PREVIEW_CHANNEL_ID", SUBSRCIBE_PREVIEW.get("chat_id", 0)))
	SUBSRCIBE_PREVIEW_GROUP_ID = int(os.getenv("SUBSRCIBE_PREVIEW_GROUP_ID", SUBSRCIBE_PREVIEW.get("bk_chat_id", 0)))





ADMIN_USER_IDS = ParseUtils.parse_user_ids(SharedConfig.get("whitelist_user_ids") or [])
# 主要用户始终保留访问权限，避免共享配置遗漏时意外将其排除。
ADMIN_USER_IDS.update(ParseUtils.parse_user_ids([KEY_MAN_ID]))



from utils.user_utils import UserExpire
TAKEOFF_USER_LOCKS: dict[int, asyncio.Lock] = {}
MESSAGE_REWARD_LOCKS: dict[int, asyncio.Lock] = {}
JUHUA_JOIN_LOCKS: dict[int, asyncio.Lock] = {}
JUHUA_JOIN_COST_MINUTES = 24 * 60
X_MAN_REQUEST_LOCK = asyncio.Lock()
X_MAN_PENDING_REPLY: asyncio.Future[str] | None = None
X_MAN_PENDING_REQUEST_MESSAGE_ID: int | None = None
X_MAN_PENDING_FILE_UNIQUE_ID: str | None = None
X_MAN_REPLY_TIMEOUT_SECONDS = 30
TAKEOFF_KICK_LOCKS: dict[int, asyncio.Lock] = {}
TAKEOFF_KICK_ACTION_STATE: dict[tuple[int, int, int], str] = {}
TAKEOFF_KICK_ORIGINAL_MARKUPS: dict[
	tuple[int, int, int], InlineKeyboardMarkup
] = {}

TAKEOFF_KICK_REASONS = {
	"not_shota": "并非资源，请勿上传萝莉、男同此类的资源。",
	"not_correct": "内容描述不符合实际内容",
	"other": "其他不符合要求的内容",
}


from config import (
	IGNORED_TEXT_SUBSTRINGS,
	MESSAGE_REWARD_MINUTES,
	MEDIA_UPLOAD_EXTEND_MINUTES,
	MEDIA_VIEW_CONSUMPTION_MINUTES,
	MAX_HP_CAPACITY_MINUTES,
	MAX_HP_CAPACITY_QUANTITY,
	HOURLY_CONSUMPTION_MINUTES,
	HOURLY_CONSUMPTION_QUANTITY,
	MESSAGE_REWARD_QUANTITY,
	MEDIA_UPLOAD_EXTEND_QUANTITY,
	MEDIA_VIEW_CONSUMPTION_QUANTITY
)

TARGET_CHATS = [
	("桃花林", CHAT_PUBLIC_GROUP_ID),
	("桃花源", CHAT_SCHOOL_GROUP_ID),
]

DEFAULT_COVER_FILE_ID: str | None = None
DEFAULT_IMAGE_PATHS = (Path(__file__).resolve().parent / "default_image.jpeg",)

import base64
from functools import lru_cache
from pathlib import Path

DEFAULT_IMAGE_PATHS = (
	Path(__file__).resolve().parent / "default_image.jpeg",
)

_WHITE_JPEG_BASE64 = (
	"/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAP//////////////////////////////////////////////////////////////////////////////////////"
	"//////////////////////////////////////////////////////////////////////////////////////////////"
	"//////////////2wBDAf//////////////////////////////////////////////////////////////////////////////////////"
	"//////////////////////////////////////////////////////////////////////////////////////////////"
	"//////////////wAARCAAQABADASIAAhEBAxEB/8QAFQABAQAAAAAAAAAAAAAAAAAAAAf/xAAUEAEAAAAAAAAAAAAAAAAAAAAA/8QAFAEBAAAAAAAAA"
	"AAAAAAAAAAAAP/EABQRAQAAAAAAAAAAAAAAAAAAAAD/2gAMAwEAAhEDEQA/AMf/AP/Z"
)

_WHITE_JPEG_BYTES = base64.b64decode(_WHITE_JPEG_BASE64)


BACKUP_BOT_TOKEN = os.getenv("BACKUP_BOT_TOKEN", "").strip()
BACKUP_BOT_NAME = ""
BACKUP_BOT_NAME_LOCK = asyncio.Lock()
OPERATIONAL_NOTIFICATION_COOLDOWN_SECONDS = 600.0
OPERATIONAL_NOTIFICATION_LAST_SENT: dict[str, float] = {}
OPERATIONAL_NOTIFICATION_TASKS: set[asyncio.Task] = set()


async def _send_operational_notification(text: str) -> None:
	try:
		await asyncio.to_thread(
			SharedConfig._download_from_api,
			{"text": text},
		)
	except asyncio.CancelledError:
		raise
	except Exception as exc:
		print(f"[OPERATIONAL_NOTIFICATION_ERROR] {exc}", flush=True)


def _schedule_operational_notification(text: str, *, cooldown_key: str) -> bool:
	"""在背景发送运维通知；相同错误于冷却期间只发送一次。"""
	now = time.monotonic()
	last_sent = OPERATIONAL_NOTIFICATION_LAST_SENT.get(cooldown_key)
	if (
		last_sent is not None
		and now - last_sent < OPERATIONAL_NOTIFICATION_COOLDOWN_SECONDS
	):
		return False

	OPERATIONAL_NOTIFICATION_LAST_SENT[cooldown_key] = now
	task = asyncio.create_task(
		_send_operational_notification(text),
		name=f"operational-notification:{cooldown_key}",
	)
	OPERATIONAL_NOTIFICATION_TASKS.add(task)
	task.add_done_callback(OPERATIONAL_NOTIFICATION_TASKS.discard)
	return True

@lru_cache(maxsize=1)
def _get_default_image_bytes() -> bytes:
	image_path = DEFAULT_IMAGE_PATHS[0]

	if image_path.is_file():
		return image_path.read_bytes()

	image_path.write_bytes(_WHITE_JPEG_BYTES)
	return _WHITE_JPEG_BYTES

if not BOT_TOKEN:
	raise RuntimeError("Missing bot token. Please set ENCBOT_TOKEN or BOT_TOKEN.")

from utils.time_utils import app_now

bot = Bot(
	token=BOT_TOKEN,
	default=DefaultBotProperties(link_preview_is_disabled=True),
)

bkbot = None
if BACKUP_BOT_TOKEN:
	bkbot = Bot(
		token=BACKUP_BOT_TOKEN,
		default=DefaultBotProperties(link_preview_is_disabled=True),
	)

dp = Dispatcher()


INACTIVE_EXPIRE_DAYS = 0
INACTIVE_CLEANUP_LOCK = asyncio.Lock()

# Telegram 出站调用统一走 utils/telegram_gate：
# Bot 全局速率 + 按 chat/群组限速 + 完整遵守 429 retry_after。
from utils.telegram_gate import (
	TelegramRateLimitMiddleware,
	telegram_call as _telegram_call_with_retry,
)

# Enforce Telegram traffic limits at the transport layer.  This also covers
# convenience methods such as message.reply/delete and callback operations,
# which otherwise bypass the explicit retry wrapper below.
bot.session.middleware(TelegramRateLimitMiddleware())
if bkbot is not None:
	bkbot.session.middleware(TelegramRateLimitMiddleware())


volume_mount_path = os.getenv("RAILWAY_VOLUME_MOUNT_PATH", "").strip()
default_user_expire_db_path = (
	Path(volume_mount_path) / "user_expire.sqlite3"
	if volume_mount_path
	else Path(__file__).resolve().parent / "data" / "user_expire.sqlite3"
)
user_expire_db_path = Path(
	os.getenv("USER_EXPIRE_DB_PATH", str(default_user_expire_db_path))
)
database_stores: AirportDatabaseStores | None = None
user_expire_cache: UserExpireStore
blacklist_store: BlacklistStore
batch_store: BatchStore
received_media_store: ReceivedMediaStore
storyboard_integration = None
INTRO_STORYBOARD_WAIT_SECONDS = 60


async def _run_storyboard_userbot() -> None:
	from telethon_userbot import TelethonUserbot
	from airport_storyboard import StoryboardIntegration
	from media_storyboard import StoryboardConfig

	global storyboard_integration
	storyboard_integration = StoryboardIntegration()

	async def on_message(event) -> None:
		# Tagged video receipts are consumed by observe_bot_upload.
		pass

	userbot = TelethonUserbot.from_env(on_message)

	async def on_ready() -> None:
		await storyboard_integration.start(
			userbot=userbot, stores=database_stores,
			config=StoryboardConfig(
				cache_dir=user_expire_db_path.parent / "cache" / "taohua_storyboard",
				range_port=int(os.getenv("STORYBOARD_RANGE_PORT", "8091")),
				chunk_size=int(os.getenv("STORYBOARD_CHUNK_KIB", "256")) * 1024,
				index_concurrency=int(os.getenv("STORYBOARD_INDEX_CONCURRENCY", "3")),
				max_concurrent_jobs=1,
			),
		)
		print("🎞 [STORYBOARD] 分镜服务已就绪", flush=True)

	await userbot.run_until_shutdown(
		notify_bot=f"@{bot_name}", on_ready=on_ready,
		on_disconnect=storyboard_integration.stop,
	)


def _report_storyboard_userbot_exit(task: asyncio.Task) -> None:
	if not task.cancelled() and task.exception() is not None:
		print(f"[STORYBOARD_ERROR] {task.exception()}", flush=True)

# Register administrative commands before the catch-all private text handler.
# Construction does not open a database; the selected stores are bound at startup.
database_admin_commands = DatabaseAdminCommands(
	bot=bot,
	backup_lock=asyncio.Lock(),
	database_path=user_expire_db_path,
	key_man_id=KEY_MAN_ID,
	admin_user_ids=ADMIN_USER_IDS,
	telegram_call=_telegram_call_with_retry,
	app_now=app_now,
)
database_admin_commands.register(dp)


async def _initialize_database() -> None:
	global database_stores, user_expire_cache, blacklist_store
	global batch_store, received_media_store
	global user_manager, _ban_user, _unban_user, _delete_inactive_user_data
	database_stores = await create_airport_stores(
		backend=os.getenv("DATABASE_BACKEND", "sqlite"),
		sqlite_path=user_expire_db_path,
		database_url=os.getenv("DATABASE_URL", ""),
	)
	user_expire_cache = database_stores.users
	blacklist_store = database_stores.blacklist
	batch_store = database_stores.batches
	received_media_store = database_stores.received_media
	user_manager = AsyncUserManager(
		stores=database_stores,
		bot=bot,
		telegram_call=_telegram_call_with_retry,
		lobby_group_id=CHAT_SCHOOL_GROUP_ID,
		terminal_channel_id=CHAT_PUBLIC_GROUP_ID,
		duty_free_group_id=CHAT_PUBLIC_GROUP_ID,
		flight_board_channel_id=CHAT_PUBLIC_GROUP_ID,
		user_state_stores=(),
	)
	_ban_user = user_manager.ban_user
	_unban_user = user_manager.unban_user
	_delete_inactive_user_data = user_manager.delete_inactive_user_data
	database_admin_commands.database_stores = database_stores
	print(f"💼 [DATABASE] backend={database_stores.backend}", flush=True)


_is_current_chat_member = UserManager.is_current_chat_member


INTRO_MIN_LEN = 5
INTRO_MAX_LEN = 200
CHINESE_RE = re.compile(r"[\u4e00-\u9fff]")

PER_PAGE_SIZE = 10


'''
关键字审核
'''
from utils.speech_censor_utils import SpeechCensor

censor = SpeechCensor({
	"delete": (),
	"ban": ("ZTFX8", "ai_919198_bot","中央架控","陈紫铭"),
	"ignored": IGNORED_TEXT_SUBSTRINGS,
})


class IntroStates(StatesGroup):
	waiting_intro = State()



async def _start_health_server() -> tuple[web.AppRunner, str]:
	"""启动用于 Render 端口探测的轻量 HTTP 服务。"""
	host = os.getenv("HOST", "0.0.0.0").strip() or "0.0.0.0"
	configured_port = os.getenv("PORT", "").strip()
	initial_port = int(configured_port or 10000)
	candidate_ports = (
		(initial_port,)
		if configured_port
		else tuple(range(initial_port, initial_port + 10))
	)

	app = web.Application()

	async def health(_request: web.Request) -> web.Response:
		return web.json_response({"ok": True, "service": "peach"})

	app.router.add_get("/", health)
	app.router.add_get("/health", health)

	runner = web.AppRunner(app)
	await runner.setup()
	last_error: OSError | None = None
	for port in candidate_ports:
		site = web.TCPSite(runner, host=host, port=port)
		try:
			await site.start()
		except OSError as exc:
			last_error = exc
			if exc.errno != errno.EADDRINUSE or configured_port:
				await runner.cleanup()
				raise
			print(f"⚠️ 健康检查端口 {port} 已被占用，尝试下一个端口。", flush=True)
			continue
		return runner, f"http://{host}:{port}"

	await runner.cleanup()
	raise RuntimeError("找不到可用的健康检查端口（已尝试 10000–10009）") from last_error


async def _ask_intro(message: Message, state: FSMContext, text: str) -> None:
	"""发送强制回复提示，并把它记录为当前要回复的消息。"""
	prompt = await _telegram_call_with_retry(
		"send intro prompt",
		lambda: message.reply(
			text,
			parse_mode=ParseMode.HTML,
			reply_markup=ForceReply(
				force_reply=True,
				input_field_placeholder=f"输入介绍内容（{INTRO_MIN_LEN}~{INTRO_MAX_LEN} 字）",
			),
		),
		chat_id=message.chat.id,
	)
	await state.update_data(prompt_message_id=prompt.message_id)


async def _acknowledge_intro(message: Message, data: dict) -> Message | None:
	"""先移除强制回复提示，再反馈投稿已进入处理流程。"""
	prompt_id = data.get("prompt_message_id")
	if prompt_id:
		try:
			await _telegram_call_with_retry(
				"delete intro prompt",
				lambda: bot.delete_message(chat_id=message.chat.id, message_id=prompt_id),
				chat_id=message.chat.id,
			)
		except Exception as exc:
			print(f"[ENCODED_FORWARD] delete intro prompt failed: {exc}", flush=True)
	try:
		return await _telegram_call_with_retry(
			"acknowledge intro submission",
			lambda: message.answer(
				"✅ 已收到介绍，正在准备预览并发布，请稍候。",
				reply_markup=ReplyKeyboardRemove(),
			),
			chat_id=message.chat.id,
		)
	except Exception as exc:
		print(f"[ENCODED_FORWARD] acknowledge intro failed: {exc}", flush=True)


async def _update_intro_progress(progress: Message) -> None:
	"""编辑同一条提示，让等待期间每三秒有一次可见变化。"""
	started = asyncio.get_running_loop().time()
	icons = ("⏳", "⌛")
	step = 0
	while True:
		await asyncio.sleep(3)
		elapsed = int(asyncio.get_running_loop().time() - started)
		try:
			await progress.edit_text(
				f"{icons[step % len(icons)]} 正在准备预览并发布，已等待 {elapsed} 秒，请稍候。"
			)
		except TelegramRetryAfter as exc:
			await asyncio.sleep(exc.retry_after)
		except TelegramBadRequest:
			# 提示被删除等情况下，停止动画，不影响投稿。
			return
		except Exception as exc:
			print(f"[ENCODED_FORWARD] update intro progress failed: {exc}", flush=True)
		step += 1


def _parse_autopost_caption(caption: str | None) -> dict | None:
	"""解析原始 caption；普通说明返回 None，自动发布参数错误抛出 ValueError。"""
	raw = (caption or "").strip()
	if not raw.startswith("{"):
		return None
	try:
		payload = json.loads(raw)
	except json.JSONDecodeError as exc:
		if not re.search(r'"action"\s*:\s*"autopost"', raw):
			return None
		raise ValueError("caption 不是有效的 JSON，请检查双引号和逗号。") from exc
	if not isinstance(payload, dict) or payload.get("action") != "autopost":
		return None
	description = payload.get("description")
	if not isinstance(description, str):
		raise ValueError("description 必须是字符串。")
	description = description.strip()
	if not INTRO_MIN_LEN <= len(description) <= INTRO_MAX_LEN:
		raise ValueError(f"description 需为 {INTRO_MIN_LEN}~{INTRO_MAX_LEN} 字，目前 {len(description)} 字。")
	tags = payload.get("tag")
	if not isinstance(tags, list) or any(not isinstance(tag, str) for tag in tags):
		raise ValueError("tag 必须是字符串数组。")
	normalized_tags = []
	for tag in tags:
		tag = tag.strip().lstrip("#").strip()
		if tag and tag not in normalized_tags:
			normalized_tags.append(tag)
	return {"description": description, "tags": normalized_tags}


def _extract_media_dict(message: Message) -> dict:
	file_type = None
	caption = None
	file_id = None
	file_unique_id = None
	file_name = None
	duration = 0

	# print(f"Extracting media from message: {message}")
	
	# if reply_message.video:
	# 		cover = getattr(reply_message.video, "cover", None)
	# 		if isinstance(cover, list) and cover:
	# 			preview = cover[0]
	# 		elif cover:
	# 			preview = cover
	# 		if not preview:
	# 			preview = reply_message.video.thumbnail
	# 	elif reply_message.document:
	# 		preview = reply_message.document.thumbnail

	thumb_file_id = None

	if message.video:
		file_type = "video"
		file_id = message.video.file_id
		file_unique_id = message.video.file_unique_id
		duration = int(message.video.duration or 0)
		cover = getattr(message.video, "cover", None)
		if isinstance(cover, list) and cover:
			thumb_file_id = cover[0]
		elif cover:
			thumb_file_id = cover
		if not thumb_file_id:
			thumb_file_id = message.video.thumbnail


	elif message.document:
		mime_type = str(message.document.mime_type or "").lower()
		file_type = "video" if mime_type == "video/mp4" else "document"
		file_id = message.document.file_id
		file_unique_id = message.document.file_unique_id
		duration = int(getattr(message.document, "duration", 0) or 0)
		thumb_file_id = message.document.thumbnail

	file_name = str((message.video or message.document).file_name or "").strip()

	
	if message.caption:
		caption = message.caption.strip()
		if EmojiUtils._extract_consecutive_emojis(caption):
			print(f"Caption contains consecutive emojis: {caption}")
			caption = EmojiUtils.strip_consecutive_emojis(caption)
			print(f"Caption cleaned: {caption}")

	thumb_file_unique_id = str(
		getattr(thumb_file_id, "file_unique_id", "") or ""
	)
	if thumb_file_id is not None and not isinstance(thumb_file_id, str):
		thumb_file_id = str(getattr(thumb_file_id, "file_id", "") or "")

	return {
		"file_type": file_type,
		"caption": caption,
		"file_id": file_id,
		"file_unique_id": file_unique_id,
		"file_name": file_name,
		"duration": duration,
		"thumb_file_id": thumb_file_id,
		"thumb_file_unique_id": thumb_file_unique_id,
	}

def _extract_media_info(message: Message) -> tuple[str, str]:
	if message.video:
		return "video", message.video.file_id
	mime_type = str(message.document.mime_type or "").lower()
	return ("video" if mime_type == "video/mp4" else "document"), message.document.file_id

async def say_hello_to_x_man(bot_name):

	if SWITCHBOT_TOKEN:
		switchbot = Bot(
			token=SWITCHBOT_TOKEN,
			default=DefaultBotProperties(parse_mode=ParseMode.HTML)
		)
		try:
			await switchbot.send_message(X_MAN_BOT_ID, f"|_kick_|@{bot_name}")
			print(f"✅ {bot_name} Sent hello to X-Man bot", flush=True)
		except Exception as exc:
			print(f"❌ Failed to send hello to X-Man bot: {exc}", flush=True)
		finally:

			await switchbot.session.close()
	else:
		print("❌ No SWITCHBOT_TOKEN found, skipping hello to X-Man bot.", flush=True)


async def _request_x_man(file_unique_id: str) -> str | None:
	global X_MAN_PENDING_REPLY
	global X_MAN_PENDING_REQUEST_MESSAGE_ID, X_MAN_PENDING_FILE_UNIQUE_ID

	if X_MAN_BOT_ID <= 0:
		print("[X_MAN] x_man_bot_id is not configured", flush=True)
		return None

	async with X_MAN_REQUEST_LOCK:
		pending_reply = asyncio.get_running_loop().create_future()
		X_MAN_PENDING_REPLY = pending_reply
		X_MAN_PENDING_FILE_UNIQUE_ID = file_unique_id
		try:
			request_message = await _telegram_call_with_retry(
				"request thumbnail from X-Man Bot",
				lambda: bot.send_message(X_MAN_BOT_ID, file_unique_id),
				chat_id=X_MAN_BOT_ID,
			)
			X_MAN_PENDING_REQUEST_MESSAGE_ID = request_message.message_id
			try:
				return await asyncio.wait_for(
					pending_reply,
					timeout=X_MAN_REPLY_TIMEOUT_SECONDS,
				)
			except TimeoutError:
				print(
					f"[X_MAN] reply timed out for file_unique_id={file_unique_id}",
					flush=True,
				)
				return None
		except Exception as exc:
			print(f"[X_MAN] request failed: {exc}", flush=True)
			return None
		finally:
			if X_MAN_PENDING_REPLY is pending_reply:
				X_MAN_PENDING_REPLY = None
				X_MAN_PENDING_REQUEST_MESSAGE_ID = None
				X_MAN_PENDING_FILE_UNIQUE_ID = None


def _get_x_man_reply_content(message: Message) -> str:
	if message.photo:
		return str(message.photo[-1].file_id)
	for media in (
		message.video,
		message.document,
		message.audio,
		message.voice,
		message.animation,
		message.sticker,
	):
		if media is not None:
			return str(media.file_id)
	return str(message.text or message.caption or "").strip()


@dp.message(F.chat.type == "private", F.from_user.id == X_MAN_BOT_ID)
async def on_x_man_reply(message: Message) -> None:
	pending_reply = X_MAN_PENDING_REPLY
	if pending_reply is None or pending_reply.done():
		print("[X_MAN] received an unexpected reply", flush=True)
		return

	replied_message = message.reply_to_message
	if replied_message is None:
		print("[X_MAN] response is not a reply to a request", flush=True)
		return
	if (
		X_MAN_PENDING_REQUEST_MESSAGE_ID is not None
		and replied_message.message_id != X_MAN_PENDING_REQUEST_MESSAGE_ID
	):
		print("[X_MAN] reply does not match the pending request", flush=True)
		return

	replied_file_unique_id = str(
		replied_message.text or replied_message.caption or ""
	).strip()
	if replied_file_unique_id != X_MAN_PENDING_FILE_UNIQUE_ID:
		print("[X_MAN] reply file_unique_id does not match", flush=True)
		return

	reply_content = _get_x_man_reply_content(message)
	if not reply_content:
		print("[X_MAN] reply has no usable content", flush=True)
		return
	pending_reply.set_result(reply_content)

async def _send_media_to_backup_bot(message: Message) -> None:
	"""将完整媒体消息复制给 BACKUP_BOT_NAME，保留原媒体和说明文字。"""
	global BACKUP_BOT_NAME
	if not BACKUP_BOT_TOKEN:
		return
	try:
		if not BACKUP_BOT_NAME:
			async with BACKUP_BOT_NAME_LOCK:
				if not BACKUP_BOT_NAME:
					# 备份轮询可能尚未完成启动，先获取目标用户名。
					async with Bot(token=BACKUP_BOT_TOKEN) as backup_client:
						me = await backup_client.get_me()
						BACKUP_BOT_NAME = str(me.username or "")
		if not BACKUP_BOT_NAME:
			raise RuntimeError("备份机器人没有可用的用户名")
		target = f"@{BACKUP_BOT_NAME.lstrip('@')}"
		await _telegram_call_with_retry(
			"copy media to backup bot",
			lambda: message.copy_to(chat_id=target),
			chat_id=target,
		)
	except Exception as exc:
		if "USER_BOT_TO_BOT_DISABLED" in str(exc):
			print(
				"⚠️ [BACKUP_BOT] 媒体复制失败 - 未开启机器人之间的媒体通信 "
				"botfather -> bot -> bot settings -> bot to bot communication mode 打开；"
				f"chat_id={message.chat.id} message_id={message.message_id}: {exc}",
				flush=True,
			)
			_schedule_operational_notification(
				f"Bot {BACKUP_BOT_NAME or 'unknown'} - media copy failed: "
				"USER_BOT_TO_BOT_DISABLED",
				cooldown_key="backup-media:user-bot-to-bot-disabled",
			)
			return
		print(
			f"⚠️ [BACKUP_BOT] 媒体复制失败 "
			f"chat_id={message.chat.id} message_id={message.message_id}: {exc}",
			flush=True,
		)
		_schedule_operational_notification(
			f"Bot {BACKUP_BOT_NAME or 'unknown'} - media copy failed: {exc}",
			cooldown_key="backup-media:other",
		)


@dp.message(
	F.chat.type == "private",
	F.from_user.id == (bkbot.id if bkbot else 0),
	F.caption.startswith(RECOVERY_CAPTION_PREFIX),
	F.video | F.document | F.photo,
)
async def on_backup_media_recovery(message: Message) -> None:
	# Consume late/duplicate recovery updates too, keeping them out of submissions.
	media_text_sender.accept_recovery(message)


@dp.message(
	F.chat.type == "private",
	F.document | F.photo | F.video | F.audio | F.voice | F.animation | F.sticker,
)
async def on_media(message: Message, state: FSMContext) -> None:
	if not message.from_user:
		return

	if await blacklist_store.is_blocked(int(message.from_user.id)):
		print("黑名单用户 {message.from_user.id}", flush=True)
		return

	# 如果不是視頻或文件
	if not (message.video or message.document):
		await message.reply("只接受视频或文件消息")
		print(f"只接受视频或文件消息", flush=True)
		return

	try:
		autopost = _parse_autopost_caption(message.caption)
	except ValueError as exc:
		await message.reply(f"❌ 自动发布失败：{exc}")
		return
	if autopost is not None:
		# 标签也会公开展示，自动入口一并审核。
		text_to_check = "\n".join([autopost["description"], *autopost["tags"]])
		if censor.check_content(text_to_check) == "ban":
			await _ban_violating_intro(message, text_to_check)
			return

	media_info = _extract_media_dict(message)
	file_unique_id = str(media_info.get("file_unique_id", "") or "").strip()
	if not file_unique_id:
		await message.reply("❌ 无法识别媒体唯一编号，请重新上传。")
		return


	if await received_media_store.is_accepted(file_unique_id):
		await message.reply("此媒体已经收过，请勿重复上传。")
		return


	# Generate into the cache keyed by file_unique_id while the user writes an intro.
	if storyboard_integration is not None:
		storyboard_integration.enqueue_video(
			message, bot=bot, telegram_call=_telegram_call_with_retry,
			file_unique_id=file_unique_id, send_preview=False,
		)


	await _send_media_to_backup_bot(message)
	file_type = media_info.get("file_type")
	file_id = media_info.get("file_id")
	file_name = media_info.get("file_name")
	caption = media_info.get("caption")
	thumb_file_id = media_info.get("thumb_file_id")

		

	data = {
		"media_message_id": message.message_id,
		"file_type": file_type,
		"file_id": file_id,
		"file_unique_id": file_unique_id,
		"duration": int(media_info.get("duration", 0) or 0),
		"uploader_id": int(message.from_user.id),
		"thumb_file_id": thumb_file_id,
		"thumb_file_unique_id": str(
			media_info.get("thumb_file_unique_id", "") or ""
		),
		"source_chat_id": int(message.chat.id),
		"source_message_id": int(message.message_id),
	}
	if autopost is not None:
		data["tags"] = autopost["tags"]
		await _run_intro_publish(message, None, autopost["description"], data)
		return

	had_pending = await state.get_state() == IntroStates.waiting_intro.state
	await state.set_state(IntroStates.waiting_intro)
	await state.set_data(data)


	lines = []
	menu_content = []
	button_set = []
	if had_pending:
		lines.append("⚠️ 上一个媒体尚未填写介绍内容，已被放弃。")

	if caption:
		chinese_name = caption
		
	elif not caption and file_name:
		chinese_name = Path(file_name).stem.strip() if CHINESE_RE.search(file_name) else ""
	else:
		chinese_name = ""
	
	if chinese_name:
		menu_content.append(f"<a href=\"https://t.me/{bot_name}?text={html.escape(chinese_name)}\">{html.escape(chinese_name)}</a>\n")

		# reply_markup=InlineKeyboardMarkup(
		# 	inline_keyboard=[
		# 		[
		# 			InlineKeyboardButton(
		# 				text="📋 复制",
		# 				copy_text=CopyTextButton(text=f"{html.escape(chinese_name)}"),
		# 			)
		# 		]
		# 	]
		# ),



		button_set.append([
			InlineKeyboardButton(
				text="📋 复制",
				copy_text=CopyTextButton(text=f"{html.escape(chinese_name)}"),
			)
		])
	else:
		menu_content.append(f"请为该媒体添加标签\n")


	button_set.append([
		InlineKeyboardButton(
			text="⬇️  标签  ⬇️",
			callback_data="tag_select",
			style="primary",  # 蓝色
			
		)
	])


	TAG_ROWS = ["偷拍","网路调教","监视器","享受被操","喊痛或哭","婴幼儿"]
	rows = []
	for tag in TAG_ROWS:
		rows.append(InlineKeyboardButton(text=f"#{tag}", callback_data=f"tag:{tag}"))
		if len(rows) >= 3:
			button_set.append(rows)
			rows = []
	if rows:
		button_set.append(rows)		
	
		
		
		
		
	await _telegram_call_with_retry(
		"send intro copy button",
		lambda: bot.send_message(
			message.chat.id,
			"\n".join(menu_content),
			parse_mode="HTML",
			reply_markup=InlineKeyboardMarkup(inline_keyboard=button_set),
		),
		chat_id=message.chat.id,
	)

	lines.append(
		"请回复此消息并输入介绍内容（2~100 字）。"
	)
		 

	await _ask_intro(message, state, "\n\n".join(lines))


def encode_file_url(data: dict) -> str:	
	uploader_id = cipher.encrypt(data['uploader_id'])
	return f"https://peach.{data['file_type']}/A{uploader_id}/{data['file_id']}/{data['thumb_file_id']}"

def parse_file_url(url: str) -> dict:
	parts = url.split("/")
	if len(parts) < 5:
		return {}
	file_type = parts[2].split(".")[-1]
	uploader_id = parts[3]
	# 如果 uploader_id 的第一个字符是 A，则去掉 A 并解密
	if uploader_id.startswith('A'):
		uploader_id = uploader_id.replace('A','',1)
		uploader_id = cipher.decrypt(uploader_id)

	file_id = parts[4]
	thumb_file_id = parts[5] if len(parts) > 5 else ""
	return {"file_type": file_type, "uploader_id": uploader_id, "file_id": file_id, "thumb_file_id": thumb_file_id}






# 置顶节流：同一群组在间隔内只置顶一次，减少 pin/服务消息带来的 API 调用量
PIN_MIN_INTERVAL_SECONDS = 60.0
LAST_INTRO_PIN_AT: dict[int, float] = {}


async def _pin_intro_post(message_id: int) -> None:
	"""置顶投稿；同一群组在 PIN_MIN_INTERVAL_SECONDS 内只置顶一次。"""
	now = time.monotonic()
	last = LAST_INTRO_PIN_AT.get(CHAT_PUBLIC_GROUP_ID, 0.0)
	if now - last < PIN_MIN_INTERVAL_SECONDS:
		return
	# 先占位再发请求，避免并发投稿同时通过检查
	LAST_INTRO_PIN_AT[CHAT_PUBLIC_GROUP_ID] = now
	try:
		await _telegram_call_with_retry(
			"pin intro post",
			lambda: bot.pin_chat_message(
				chat_id=CHAT_PUBLIC_GROUP_ID,
				message_id=message_id,
				disable_notification=True,
			),
			chat_id=CHAT_PUBLIC_GROUP_ID,
			kind="edit",
		)
	except Exception as exc:
		print(f"[ENCODED_FORWARD] pin post_item failed: {exc}", flush=True)


def _build_received_media_item(data: dict) -> dict:
	return {
		"file_id": str(data.get("file_id", "") or ""),
		"file_unique_id": str(data.get("file_unique_id", "") or ""),
		"file_type": str(data.get("file_type", "") or ""),
		"duration": max(0, int(data.get("duration", 0) or 0)),
		"source_chat_id": int(data.get("source_chat_id", 0) or 0),
		"source_message_id": int(data.get("source_message_id", 0) or 0),
		"thumb_file_id": str(data.get("thumb_file_id", "") or ""),
		"thumb_file_unique_id": str(
			data.get("thumb_file_unique_id", "") or ""
		),
	}


async def _claim_taohua_upload(data: dict, uploader_id: int) -> str | None:
	"""占用本次投稿媒体；发生重复时返回 None。"""
	batch_id = secrets.token_urlsafe(12)
	conflicts = await received_media_store.claim_batch(
		[_build_received_media_item(data)],
		int(uploader_id),
		batch_id,
	)
	return None if conflicts else batch_id


async def _record_taohua_upload(
	*,
	batch_id: str,
	data: dict,
	uploader_id: int,
	post_message_id: int,
	batch_content: str,
	tags: str,
) -> bool:
	"""以单一事务保存已发布投稿及接受媒体。"""
	try:
		await database_stores.finalize_taohua_upload(
			batch_id=batch_id,
			channel_chat_id=CHAT_PUBLIC_GROUP_ID,
			channel_message_id=int(post_message_id),
			batch_content=batch_content,
			tag=tags,
			uploader_user_id=int(uploader_id),
			file_unique_id=str(data.get("file_unique_id", "") or ""),
			thumb_file_id=str(data.get("thumb_file_id", "") or ""),
			thumb_file_unique_id=str(
				data.get("thumb_file_unique_id", "") or ""
			),
		)
	except Exception as exc:
		print(
			f"[RECEIVED_MEDIA] 桃花投稿事务保存失败 "
			f"(batch_id={batch_id}): {exc}",
			flush=True,
		)
		return False
	return True


async def _ban_violating_intro(message: Message, text: str):
	"""尽力删除违规消息；删除失败时仍继续封禁用户。"""
	try:
		await message.delete()
	except Exception as exc:
		print(
			f"[BAN] failed to delete violating message "
			f"message_id={message.message_id}: {exc}",
			flush=True,
		)
	return await _ban_user(
		user_id=message.from_user.id,
		reason=f"投稿违规内容:{text} ",
		created_by=0,
		target_chats=TARGET_CHATS,
	)


async def _handle_intro_publish_failure(
	message: Message,
	state: FSMContext | None,
	batch_id: str,
	exc: Exception,
) -> str:
	if isinstance(exc, TelegramNetworkError):
		# 网络超时不能证明 Telegram 没有发布成功。保留 pending 占用，
		# 防止用户重试后产生重复公开帖子。
		print(
			f"[ENCODED_FORWARD] publish outcome unknown; "
			f"batch_id={batch_id}: {exc}",
			flush=True,
		)
		if state is not None:
			await state.clear()
		try:
			await message.reply(
				"⚠️ 发布结果尚未确认，请勿重复投稿；管理员确认后会继续处理。"
			)
		except Exception as reply_exc:
			print(
				f"[ENCODED_FORWARD] notify uncertain publish failed: {reply_exc}",
				flush=True,
			)
		return "⚠️ 发布结果尚未确认，请勿重复投稿；管理员确认后会继续处理。"

	print(f"[ENCODED_FORWARD] publish intro post failed: {exc}", flush=True)
	try:
		await received_media_store.release_pending_batch(batch_id)
	except Exception as release_exc:
		print(
			f"[RECEIVED_MEDIA] 桃花投稿 pending 释放失败: {release_exc}",
			flush=True,
		)
	if state is not None:
		await state.clear()
	try:
		await _telegram_call_with_retry(
			"notify intro publish failure",
			lambda: message.reply("❌ 发布失败，请稍后再试一次。"),
			chat_id=message.chat.id,
		)
	except Exception as reply_exc:
		print(
			f"[ENCODED_FORWARD] notify publish failure failed: {reply_exc}",
			flush=True,
		)
	return "❌ 发布失败，请稍后再试一次。"


async def _upload_intro_thumbnail(
	message: Message,
	data: dict,
	thumb_caption: str,
	thumb_reply_markup: InlineKeyboardMarkup,
	*,
	preview_path: Path | None = None,
) -> dict[str,str]:
	"""上传本地分镜或原缩略图，更新 data 中的图片编号并处理异常。"""
	from media_storyboard.timing import stage_timer, log_telegram_timing
	from utils.telegram_gate import capture_telegram_timing

	thumb_file_id = data.get("thumb_file_id")
	try:
		if SUBSRCIBE_PREVIEW_CHANNEL_ID != 0:
			print(f"line:720 :{SUBSRCIBE_PREVIEW_CHANNEL_ID}")
			target_id = SUBSRCIBE_PREVIEW_CHANNEL_ID
		elif X_MAN_BOT_ID != 0:
			print(f"line:723 :{X_MAN_BOT_ID}")
			target_id = X_MAN_BOT_ID
		else:
			print(f"line:726 :{CHAT_PUBLIC_GROUP_ID}")
			target_id = message.from_user.id

		# TODO
		target_id = 6854193623

		if preview_path is not None:
			photo = FSInputFile(preview_path)
		else:
			buffer = BytesIO()
			await bot.download(thumb_file_id, destination=buffer)
			photo = BufferedInputFile(buffer.getvalue(), filename="thumbnail.jpg")
		with stage_timer("上传投稿预览", file_unique_id=str(data.get("file_unique_id", "") or "")), \
				capture_telegram_timing(log_telegram_timing):
			try:
				thumb_result = await _telegram_call_with_retry(
					"upload intro thumbnail fallback",
					lambda: bot.send_photo(
						chat_id=target_id,
						photo=photo,
						caption=thumb_caption,
						parse_mode="HTML",
						reply_markup=thumb_reply_markup,
						protect_content=True,
					),
					chat_id=target_id,
				)
			except Exception as exc:
				thumb_result = await _telegram_call_with_retry(
					"upload intro thumbnail fallback",
					lambda: bot.send_photo(
						chat_id=X_MAN_BOT_ID,
						photo=photo,
						caption=thumb_caption,
						parse_mode="HTML",
						reply_markup=thumb_reply_markup,
						protect_content=True,
					),
					chat_id=X_MAN_BOT_ID,
				)

				print(f"[ENCODED_FORWARD] thumbnail seek failed: {exc}", flush=True)


		thumb_photo = max(
			thumb_result.photo,
			key=lambda item: (item.width * item.height, item.file_size or 0),
		)
		print(f"thumb_result2_file_id={thumb_photo.file_id}", flush=True)

		thumb_file_id = thumb_photo.file_id



		data["thumb_file_id"] = thumb_file_id
		data["thumb_file_unique_id"] = thumb_photo.file_unique_id

		return data




	except TelegramRetryAfter as exc:
		# The retry wrapper already respected retry_after and exhausted its
		# attempts. Do not immediately resend via the upload fallback.
		print(f"[ENCODED_FORWARD] thumbnail rate limited: {exc}", flush=True)
	except TelegramNetworkError as exc:
		# Re-uploading cannot repair an exhausted network retry and would only
		# add more traffic while Telegram is unreachable.
		print(f"[ENCODED_FORWARD] thumbnail network failure: {exc}", flush=True)
	except TelegramBadRequest as exc:
		# A cross-bot file_id may be invalid; upload the bytes as a fallback.

		print(f"[ENCODED_FORWARD] thumbnail bad request: {exc}", flush=True)
		'''
		[ENCODED_FORWARD] thumbnail bad request: Telegram server says - Bad Request: chat not found
Failed to fetch updates - TelegramUnauthorizedError: Telegram server says - Unauthorized
Sleep for 4.896050 seconds and try again... (tryings = 44809, bot id = 8792766907)
		'''
		if "Unauthorized" in str(exc):
			try:
				await asyncio.to_thread(
					SharedConfig._download_from_api,
					{"text": f"Bot {target_id} - unauthorized error"},
				)
			except asyncio.CancelledError:
				raise
			except Exception as notification_exc:
				print(
					f"[ENCODED_FORWARD] unauthorized notification failed: {notification_exc}",
					flush=True,
				)


	except Exception as exc:
		print(f"[ENCODED_FORWARD] download and send thumb failed: {exc}", flush=True)

	return {}


async def _prepare_intro_thumbnail(
	message: Message,
	data: dict,
	thumb_caption: str,
	thumb_reply_markup: InlineKeyboardMarkup,
) -> None:
	"""Prefer this video's storyboard; fall back without discarding submission data."""
	file_unique_id = str(data.get("file_unique_id", "") or "").strip()
	if storyboard_integration is not None and file_unique_id:
		try:
			preview = await storyboard_integration.wait_for_video_preview(
				bot_id=bot.id,
				chat_id=int(data.get("source_chat_id") or message.chat.id),
				file_unique_id=file_unique_id,
				timeout=INTRO_STORYBOARD_WAIT_SECONDS,
			)
			if preview is not None:
				updated = await _upload_intro_thumbnail(
					message, data, thumb_caption, thumb_reply_markup, preview_path=preview.path,
				)
				if updated:
					print(f"[STORYBOARD] 投稿采用分镜 file_unique_id={file_unique_id}", flush=True)
					return
		except asyncio.CancelledError:
			raise
		except Exception as exc:
			print(f"[STORYBOARD] 投稿分镜不可用 file_unique_id={file_unique_id} error={type(exc).__name__}", flush=True)

	if data.get("thumb_file_id"):
		await _upload_intro_thumbnail(message, data, thumb_caption, thumb_reply_markup)


@dp.message(IntroStates.waiting_intro, F.chat.type == "private", F.text,
	~F.text.startswith("/"), F.text != "加入菊花台")
async def on_intro_text(message: Message, state: FSMContext) -> None:
	global SUBSRCIBE_PREVIEW_CHANNEL_ID, X_MAN_BOT_ID, SUBSRCIBE_PREVIEW_GROUP_ID
	if not message.from_user:
		return
	if await blacklist_store.is_blocked(int(message.from_user.id)):
		# print("黑名单用户 {message.from_user.id}", flush=True)
		return

	text = (message.text or "").strip()

	data = await state.get_data()

	replied = message.reply_to_message
	if not replied or replied.message_id not in (
		data.get("prompt_message_id"),
		data.get("media_message_id"),
	):
		await _ask_intro(message, state, "需要选择要介绍的媒体，并回复该消息，输入介绍内容。")
		return
	
	

	

	if not INTRO_MIN_LEN <= len(text) <= INTRO_MAX_LEN:
		await _ask_intro(
			message,
			state,
			f"介绍内容需为 {INTRO_MIN_LEN}~{INTRO_MAX_LEN} 字，目前 {len(text)} 字，请重新回复此消息。",
		)
		return


	check_result = censor.check_content(text)
	if check_result == "ban":
		print(f"[BAN] message banned: {text}")
		await _ban_violating_intro(message, text)
		return
	else:
		print(f"[ENCODED_FORWARD] message passed: {text}, check_result={check_result}")

	await _run_intro_publish(message, state, text, data)


async def _run_intro_publish(
	message: Message, state: FSMContext | None, text: str, data: dict,
) -> None:
	"""手动和自动投稿共用等待提示；自动投稿不接触用户的手动 FSM。"""
	progress = await _acknowledge_intro(message, data)
	progress_task = (
		asyncio.create_task(_update_intro_progress(progress), name="intro-progress")
		if progress is not None else None
	)
	final_text = "⚠️ 投稿处理已中断，请稍后重试。"
	try:
		final_text = await _publish_intro(message, state, text, data)
	finally:
		if progress_task is not None:
			progress_task.cancel()
			try:
				await progress_task
			except asyncio.CancelledError:
				pass
		if progress is not None:
			try:
				await progress.edit_text(final_text)
			except Exception as exc:
				print(f"[ENCODED_FORWARD] finish intro progress failed: {exc}", flush=True)
		else:
			try:
				await message.reply(final_text)
			except Exception as exc:
				print(f"[ENCODED_FORWARD] notify intro result failed: {exc}", flush=True)


async def _publish_intro(message: Message, state: FSMContext | None, text: str, data: dict) -> str:
	"""处理投稿，返回等待提示的最终状态。"""

	selected_tags = data.get("tags", [])
	tags_string = " ".join(
		f"#{str(tag).lstrip('#')}"
		for tag in selected_tags
		if str(tag).strip()
	)	

	file_type = data.get("file_type","")
	file_hash = file_type[0:1]+"_"+data.get("file_id")
	thumb_reply_markup = InlineKeyboardMarkup(
		inline_keyboard=[[
			InlineKeyboardButton(
				text="📋 复制",
				copy_text=CopyTextButton(text=file_hash),
			),
			InlineKeyboardButton(
				text="🌿 采菊",
				url=f"https://t.me/share/url?url={file_hash}",
			),
		]]
	)
	thumb_caption = ""
	thumb_caption = f'🌼 {html.escape(text)} '
	if tags_string:
		thumb_caption = f"{thumb_caption}\n\n{html.escape(tags_string)}"

	await _prepare_intro_thumbnail(message, data, thumb_caption, thumb_reply_markup)

	url = encode_file_url(data)

	post_text = f'🌼 {html.escape(text)}<a href="{html.escape(url, quote=True)}">ㅤ</a> '
	if tags_string:
		post_text = f"{post_text}\n{html.escape(tags_string)}"

	# todo
	alter = "花匣未启春难料"
	tags_string2 = tags_string

	if "偷拍" in tags_string:
		tags_string2=tags_string2.replace("偷拍","窥桃")
		alter = "暗窥桃蕊初含露"
	if "婴幼儿" in tags_string:
		alter = "小荷才露尖尖角"
		tags_string2=tags_string2.replace("婴幼儿","新芽")
	if "网路调教" in tags_string:
		tags_string2=tags_string2.replace("网路调教","驯枝")
		alter = "千里牵丝驭桃枝"
	if "监视器" in tags_string:
		tags_string2=tags_string2.replace("监视器","暗菊")
		alter = "明镜常照菊中春"
	if "享受被操" in tags_string:
		tags_string2=tags_string2.replace("享受被操","承露")
		alter = "甘承春雨润花心"
	if "喊痛或哭" in tags_string:
		tags_string2=tags_string2.replace("喊痛或哭","泣花")
		alter = "梨花带雨泣春红"

	mars_text = to_mars(html.escape(text, quote=True))
	mars_url = f"https://peach.boy/{mars_text}"
	print(f"mars_url={mars_url}", flush=True)

	post_text = f'🌼<a href="{html.escape(mars_url, quote=True)}">ㅤ</a>{alter}。<a href="{html.escape(url, quote=True)}">ㅤ</a>'
	print(f"post_text={post_text}", flush=True)
	if tags_string2:	
		post_text = f"{post_text}\n{html.escape(tags_string2)}"

	try:
		batch_id = await _claim_taohua_upload(data, int(message.from_user.id))
	except Exception as exc:
		print(f"[RECEIVED_MEDIA] 桃花投稿占用失败: {exc}", flush=True)
		await message.reply("❌ 无法记录本次投稿，请稍后重试。")
		return "❌ 无法记录本次投稿，请稍后重试。"
	if batch_id is None:
		if state is not None:
			await state.clear()
		await message.reply("此媒体已经收过或正在处理中，请勿重复上传。")
		return "此媒体已经收过或正在处理中，请勿重复上传。"
	
	try:
		post_item = await _telegram_call_with_retry(
			"publish intro post",
			lambda: bot.send_message(
				CHAT_PUBLIC_GROUP_ID,
				post_text,
				message_thread_id=CHAT_PUBLIC_THREAD_ID or None,
				parse_mode=ParseMode.HTML,
				reply_markup=InlineKeyboardMarkup(
					inline_keyboard=[[
						InlineKeyboardButton(text="👍", callback_data="alert:like"),
						# InlineKeyboardButton(text="🍑", callback_data="peach:link"),
						InlineKeyboardButton(text="👀", callback_data="preview:link"),
						InlineKeyboardButton(text="👎", callback_data="alert:dislike")
						]]
				),
			),
			chat_id=CHAT_PUBLIC_GROUP_ID,
		)
	except Exception as exc:
		return await _handle_intro_publish_failure(message, state, batch_id, exc)

	recorded = await _record_taohua_upload(
		batch_id=batch_id,
		data=data,
		uploader_id=int(message.from_user.id),
		post_message_id=int(post_item.message_id),
		batch_content=text,
		tags=tags_string,
	)
	if not recorded:
		if state is not None:
			await state.clear()
		try:
			await message.reply(
				"⚠️ 内容已发布，但数据库记录失败。请勿重复投稿，并联系管理员处理。"
			)
		except Exception as reply_exc:
			print(
				f"[RECEIVED_MEDIA] notify transaction failure failed: {reply_exc}",
				flush=True,
			)
		return "⚠️ 内容已发布，但数据库记录失败。请勿重复投稿，并联系管理员处理。"

	# 将 post_item 置顶（带节流，见 _pin_intro_post）
	await _pin_intro_post(post_item.message_id)

	try:
		pass
	except Exception as exc:
		pass


	if SUBSRCIBE_PREVIEW_CHANNEL_ID != 0:
		try:
			thumb_result = await _telegram_call_with_retry(
				"send to SUBSRCIBE_PREVIEW_CHANNEL_ID",
				lambda: bot.send_photo(
					chat_id=SUBSRCIBE_PREVIEW_CHANNEL_ID,
					photo=data["thumb_file_id"],
					caption=thumb_caption,
					parse_mode="HTML",
					reply_markup=thumb_reply_markup,
					protect_content=True,
				),
				chat_id=SUBSRCIBE_PREVIEW_CHANNEL_ID,
			)
		except Exception as exc:
			pass


	# 因为初期已复制给 backup bot > xman, 因此媒体不直接到 peach_channel,而是用 thumb 送到 peach_channel
	# try:
	# 	if SUBSRCIBE_PREVIEW_CHANNEL_ID and int(SUBSRCIBE_PREVIEW_CHANNEL_ID) != 0:
	# 		if data['file_type'] == "video":
	# 			await _telegram_call_with_retry(
	# 				"forward intro video to peach channel",
	# 				lambda: bot.send_video(
	# 					chat_id = SUBSRCIBE_PREVIEW_CHANNEL_ID,
	# 					video =data['file_id'],
	# 					parse_mode="HTML",
	# 					caption=f"{html.escape(text)}",
	# 				),
	# 				chat_id=SUBSRCIBE_PREVIEW_CHANNEL_ID,
	# 			)
	# 		elif data['file_type'] == "document":
	# 			await _telegram_call_with_retry(
	# 				"forward intro document to peach channel",
	# 				lambda: bot.send_document(
	# 					chat_id = SUBSRCIBE_PREVIEW_CHANNEL_ID,
	# 					document =data['file_id'],
	# 					parse_mode="HTML",
	# 					caption=f"{html.escape(text)}",
	# 				),
	# 				chat_id=SUBSRCIBE_PREVIEW_CHANNEL_ID,
	# 			)
	# except Exception as exc:
	# 	print(f"[ENCODED_FORWARD] send to PEACH_CHANNEL failed: {exc}", flush=True)


	if state is not None:
		await state.clear()
	
	# 介绍成功,增加用户期限(user_expire)六小时,并回复用户增加后的时间
	from_user_id = int(message.from_user.id)
	try:
		now_timestamp = int(app_now().timestamp())
		previous_user_expire = await user_expire_cache.get(from_user_id)
		previous_expire_timestamp = (
			previous_user_expire.expire_timestamp
			if previous_user_expire
			else 0
		)
		base_timestamp = max(now_timestamp, previous_expire_timestamp)
		action_notify_text = ""
		if "xxyyx" in tags_string:
			requested_minutes = MEDIA_UPLOAD_EXTEND_MINUTES * 4
			action_notify_text = "🗿 活动奖励馈赠成功！"
		else:
			requested_minutes = MEDIA_UPLOAD_EXTEND_MINUTES
			action_notify_text = "🌿 灵韵馈赠成功"
		
		peach_count = MEDIA_UPLOAD_EXTEND_QUANTITY
		max_peach_count = MAX_HP_CAPACITY_QUANTITY


		user_expire = await user_expire_cache.extend_minutes(
			from_user_id,
			requested_minutes,
		)

		actual_added_minutes = max(
			0,
			(user_expire.expire_timestamp - base_timestamp) // 60,
		)
		remaining_minutes = max(
			0,
			(user_expire.expire_timestamp - now_timestamp) // 60,
		)
		actual_added_text = FormatUtils.minutes_to_day_hour(actual_added_minutes)[0]
		remaining_text, remaining_view_count = FormatUtils.minutes_to_day_hour(remaining_minutes)
		expire_text = FormatUtils.format_timestamp_utc8(user_expire.expire_timestamp)
		
		status_text = await get_user_status(from_user_id)
		
		notify_text = (
			f"{action_notify_text}！你获得了 {peach_count} 点桃气值。 \n\n"
			f"<i>🎈 桃气先发，珍惜信任，若欺骗，必逐出并拉黑。</i> \n"
			f"\n\n{status_text}"
		)



		
		await _telegram_call_with_retry(
			"notify upload reward",
			lambda: bot.send_message(
				chat_id=from_user_id,
				text=notify_text,
				parse_mode="HTML",
				reply_markup=ReplyKeyboardRemove(),
			),
			chat_id=from_user_id,
		)

		# print(
		# 	f"[ENCODED_FORWARD] granted {actual_added_minutes}/{requested_minutes} "
		# 	f"minutes to user {from_user_id}",
		# 	flush=True,
		# )
	except Exception as exc:
		print(f"[ENCODED_FORWARD] membership reward failed: {exc}", flush=True)
	return "✅ 投稿已发布，感谢分享！"




	
'''
客製化
'''
def _format_blacklist_entry(entry: BlacklistEntry) -> str:
	text = (
		f"用户 ID：{entry.user_id}\n"
		f"封禁原因：{entry.reason}\n"
		f"操作管理员：{entry.created_by}\n"
		f"封禁时间：{FormatUtils.format_timestamp_utc8(entry.created_at)}"
	)
	if entry.expires_at > 0:
		text += f"\n到期时间：{FormatUtils.format_timestamp_utc8(entry.expires_at)}"
	else:
		text += "\n到期时间：永久"
	return text


def _build_takeoff_admin_keyboard(
	uploader_id: int,
	source_chat_id: int,
	source_message_id: int,
) -> list[list[InlineKeyboardButton]]:
	return [
		[
			InlineKeyboardButton(
				text="🚫 删除消息并拉黑上传者",
				callback_data=(
					f"ta:b:{uploader_id}:{source_chat_id}:{source_message_id}"
				),
			),
		],
		[
			InlineKeyboardButton(
				text="🗑 删除消息",
				callback_data=f"ta:d:{source_chat_id}:{source_message_id}",
			),
		],
		[
			InlineKeyboardButton(
				text="🦶 踢出用户",
				callback_data=(
					f"ta:k:{uploader_id}:{source_chat_id}:{source_message_id}"
				),
			),
		],
	]


def _build_takeoff_kick_reason_keyboard(
	uploader_id: int,
	source_chat_id: int,
	source_message_id: int,
) -> InlineKeyboardMarkup:
	rows = [
		[
			InlineKeyboardButton(
				text=reason,
				callback_data=(
					f"ta:kr:{code}:{uploader_id}:"
					f"{source_chat_id}:{source_message_id}"
				),
			)
		]
		for code, reason in TAKEOFF_KICK_REASONS.items()
	]
	rows.append([
		InlineKeyboardButton(
			text="❌ 取消",
			callback_data=(
				f"ta:kr:cancel:{uploader_id}:"
				f"{source_chat_id}:{source_message_id}"
			),
		)
	])
	return InlineKeyboardMarkup(inline_keyboard=rows)


def _takeoff_kick_processing_keyboard() -> InlineKeyboardMarkup:
	return InlineKeyboardMarkup(inline_keyboard=[[
		InlineKeyboardButton(
			text="⏳ 正在移除用户",
			callback_data="ta:kp:wait",
		),
	]])


@dp.callback_query(F.data == "ta:kp:wait")
async def on_takeoff_kick_processing(callback: CallbackQuery) -> None:
	await callback.answer("正在处理，请勿重复操作")


@dp.callback_query(F.data.startswith("ta:k:"))
async def on_takeoff_admin_kick_menu(callback: CallbackQuery) -> None:
	if int(callback.from_user.id) not in ADMIN_USER_IDS:
		await callback.answer("❌ 你没有权限执行此操作", show_alert=True)
		return
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	parts = str(callback.data or "").removeprefix("ta:k:").split(":")
	if len(parts) != 3:
		await callback.answer("踢出用户参数无效", show_alert=True)
		return
	uploader_id = ParseUtils._parse_positive_user_id(parts[0])
	source_chat_text = parts[1]
	source_message_id = ParseUtils._parse_positive_user_id(parts[2])
	if (
		uploader_id is None
		or not source_chat_text.lstrip("-").isdigit()
		or int(source_chat_text) == 0
		or source_message_id is None
	):
		await callback.answer("踢出用户参数无效", show_alert=True)
		return
	if uploader_id in ADMIN_USER_IDS:
		await callback.answer("❌ 不能踢出管理员", show_alert=True)
		return

	action_key = (
		int(callback.message.chat.id),
		int(callback.message.message_id),
		uploader_id,
	)
	lock = TAKEOFF_KICK_LOCKS.setdefault(uploader_id, asyncio.Lock())
	if lock.locked() or TAKEOFF_KICK_ACTION_STATE.get(action_key) in {
		"processing",
		"completed",
	}:
		await callback.answer("该用户正在处理或已经处理完成", show_alert=True)
		return
	if callback.message.reply_markup:
		TAKEOFF_KICK_ORIGINAL_MARKUPS[action_key] = callback.message.reply_markup

	await callback.message.edit_reply_markup(
		reply_markup=_build_takeoff_kick_reason_keyboard(
			uploader_id,
			int(source_chat_text),
			source_message_id,
		)
	)
	await callback.answer("请选择移除理由")


@dp.callback_query(F.data.startswith("ta:kr:"))
async def on_takeoff_admin_kick_reason(callback: CallbackQuery) -> None:
	if int(callback.from_user.id) not in ADMIN_USER_IDS:
		await callback.answer("❌ 你没有权限执行此操作", show_alert=True)
		return
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	parts = str(callback.data or "").removeprefix("ta:kr:").split(":")
	if len(parts) != 4:
		await callback.answer("移除理由参数无效", show_alert=True)
		return
	reason_code = parts[0]
	uploader_id = ParseUtils._parse_positive_user_id(parts[1])
	source_chat_text = parts[2]
	source_message_id = ParseUtils._parse_positive_user_id(parts[3])
	if (
		uploader_id is None
		or not source_chat_text.lstrip("-").isdigit()
		or int(source_chat_text) == 0
		or source_message_id is None
	):
		await callback.answer("移除理由参数无效", show_alert=True)
		return
	source_chat_id = int(source_chat_text)
	action_key = (
		int(callback.message.chat.id),
		int(callback.message.message_id),
		uploader_id,
	)
	lock = TAKEOFF_KICK_LOCKS.setdefault(uploader_id, asyncio.Lock())

	if reason_code == "cancel":
		if lock.locked() or TAKEOFF_KICK_ACTION_STATE.get(action_key) in {
			"processing",
			"completed",
		}:
			await callback.answer("该用户正在处理或已经处理完成", show_alert=True)
			return
		original_markup = TAKEOFF_KICK_ORIGINAL_MARKUPS.pop(action_key, None)
		if original_markup is None:
			original_markup = InlineKeyboardMarkup(
				inline_keyboard=_build_takeoff_admin_keyboard(
					uploader_id,
					source_chat_id,
					source_message_id,
				)
			)
		await callback.message.edit_reply_markup(reply_markup=original_markup)
		await callback.answer("已取消")
		return

	reason = TAKEOFF_KICK_REASONS.get(reason_code)
	if not reason:
		await callback.answer("未知的移除理由", show_alert=True)
		return
	if uploader_id in ADMIN_USER_IDS:
		await callback.answer("❌ 不能踢出管理员", show_alert=True)
		return

	if CHAT_SCHOOL_GROUP_ID == 0 or CHAT_PUBLIC_GROUP_ID == 0:
		await callback.answer("桃花林或桃花源尚未配置", show_alert=True)
		return

	if lock.locked() or TAKEOFF_KICK_ACTION_STATE.get(action_key) in {
		"processing",
		"completed",
	}:
		await callback.answer("该用户正在处理或已经处理完成", show_alert=True)
		return

	async with lock:
		if TAKEOFF_KICK_ACTION_STATE.get(action_key) in {"processing", "completed"}:
			await callback.answer("该用户正在处理或已经处理完成", show_alert=True)
			return
		await callback.message.edit_reply_markup(
			reply_markup=_takeoff_kick_processing_keyboard()
		)
		TAKEOFF_KICK_ACTION_STATE[action_key] = "processing"
		try:
			await callback.answer("正在执行移除")
		except Exception as exc:
			print(f"[TAKEOFF_KICK] callback answer failed: {exc}", flush=True)

		notice_errors: list[str] = []
		try:
			await _telegram_call_with_retry(
				f"notify kicked uploader {uploader_id}",
				lambda: bot.send_message(
				chat_id=uploader_id,
					text=(
						"🦶 桃花村移除通知\n\n"
						"你将被移出「桃花林」与「桃花源」。\n"
						f"移除理由：{reason}\n\n"						
					),
				),
					chat_id=uploader_id,
			)
		except Exception as exc:
			notice_errors.append(f"私聊通知失败：{exc}")
			print(
				f"[TAKEOFF_KICK] user notice failed for {uploader_id}: {exc}",
				flush=True,
			)

		try:
			await _telegram_call_with_retry(
				f"broadcast kicked uploader {uploader_id}",
				lambda: bot.send_message(
				chat_id=CHAT_SCHOOL_GROUP_ID,
					text=(
						"🦶 村民移除公告\n\n"
						f'<a href="tg://user?id={uploader_id}">{uploader_id}</a> '
						"将被移出「桃花林」与「桃花源」。\n"
						f"理由：{reason}"
					),
					parse_mode="HTML",
				),
					chat_id=CHAT_SCHOOL_GROUP_ID,
			)
		except Exception as exc:
			notice_errors.append(f"桃花林公告失败：{exc}")
			print(
				f"[TAKEOFF_KICK] school broadcast failed for {uploader_id}: {exc}",
				flush=True,
			)


		entry, group_ban_error = await _ban_user(
			user_id=uploader_id,
			reason=reason,
			created_by=int(callback.from_user.id),
			target_chats=TARGET_CHATS,
		)

		

		####
		if group_ban_error:
			TAKEOFF_KICK_ACTION_STATE.pop(action_key, None)		
			print(f"[TAKEOFF_KICK] group ban failed for {uploader_id}: {group_ban_error}", flush=True)
			await callback.message.reply(group_ban_error)
			return

		try:
			await _delete_inactive_user_data(uploader_id)
		except Exception as exc:
			TAKEOFF_KICK_ACTION_STATE.pop(action_key, None)
			await callback.message.edit_reply_markup(
				reply_markup=_build_takeoff_kick_reason_keyboard(
					uploader_id,
					source_chat_id,
					source_message_id,
				)
			)
			await callback.message.reply(f"❌ 用户已移出，但通行证数据删除失败：{exc}")
			return

		TAKEOFF_KICK_ACTION_STATE[action_key] = "completed"
		TAKEOFF_KICK_ORIGINAL_MARKUPS.pop(action_key, None)
		await callback.message.edit_reply_markup(reply_markup=None)
		print(
			f"[TAKEOFF_KICK] removed user {uploader_id}, reason={reason}; "	,	
			flush=True,
		)
		result_lines = [
			"✅ 用户移除完成",
			f"用户：{uploader_id}",
			f"理由：{reason}",			
			"通行证数据已删除。",
		]
		result_lines.extend(notice_errors)
		await callback.message.reply("\n".join(result_lines))


		


@dp.callback_query(F.data.startswith("ta:b:"))
async def on_takeoff_admin_blacklist(callback: CallbackQuery) -> None:
	if int(callback.from_user.id) not in ADMIN_USER_IDS:
		await callback.answer("❌ 你没有权限执行此操作", show_alert=True)
		return
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	payload = str(callback.data or "").removeprefix("ta:b:")
	parts = payload.split(":")
	if len(parts) != 3:
		await callback.answer("消息位置参数无效", show_alert=True)
		return
	target_user_id = ParseUtils._parse_positive_user_id(parts[0])
	source_chat_text = parts[1]
	source_message_id = ParseUtils._parse_positive_user_id(parts[2])
	if (
		target_user_id is None
		or not source_chat_text.lstrip("-").isdigit()
		or int(source_chat_text) == 0
		or source_message_id is None
	):
		await callback.answer("上传者或消息位置参数无效", show_alert=True)
		return
	source_chat_id = int(source_chat_text)
	if target_user_id in ADMIN_USER_IDS:
		await callback.answer("❌ 不能封禁管理员", show_alert=True)
		return

	_, group_ban_error = await _ban_user(
		target_user_id,
		"管理员取件审核后拉黑",
		int(callback.from_user.id),
		target_chats=TARGET_CHATS
	)
	delete_error = ""
	try:
		await _telegram_call_with_retry(
			"delete source message (ban)",
			lambda: bot.delete_message(
				chat_id=source_chat_id,
				message_id=source_message_id,
			),
			chat_id=source_chat_id,
			kind="delete",
		)
	except Exception as exc:
		delete_error = str(exc)
		print(
			f"[TAKEOFF_ADMIN] source message delete failed for "
			f"{source_chat_id}/{source_message_id}: {exc}",
			flush=True,
		)

	if not group_ban_error and not delete_error:
		try:
			await callback.message.edit_reply_markup(reply_markup=None)
		except Exception as exc:
			print(f"[TAKEOFF_ADMIN] keyboard cleanup failed: {exc}", flush=True)
		await callback.answer("已删除群消息并拉黑上传者", show_alert=True)
	elif group_ban_error and delete_error:
		await callback.answer(
			"已写入黑名单，但删除群消息和移出群组均失败，请查看日志",
			show_alert=True,
		)
	elif group_ban_error:
		await callback.answer(
			"已删除群消息并写入黑名单，但移出群组失败，请查看日志",
			show_alert=True,
		)
	else:
		await callback.answer(
			"已拉黑并移出上传者，但删除群消息失败，请查看日志",
			show_alert=True,
		)


@dp.callback_query(F.data.startswith("ta:d:"))
async def on_takeoff_admin_delete(callback: CallbackQuery) -> None:
	if int(callback.from_user.id) not in ADMIN_USER_IDS:
		await callback.answer("❌ 你没有权限执行此操作", show_alert=True)
		return
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	payload = str(callback.data or "").removeprefix("ta:d:")
	parts = payload.split(":")
	if len(parts) != 2:
		await callback.answer("消息位置参数无效", show_alert=True)
		return
	source_chat_text = parts[0]
	source_message_id = ParseUtils._parse_positive_user_id(parts[1])
	if (
		not source_chat_text.lstrip("-").isdigit()
		or int(source_chat_text) == 0
		or source_message_id is None
	):
		await callback.answer("消息位置参数无效", show_alert=True)
		return
	source_chat_id = int(source_chat_text)

	try:
		await _telegram_call_with_retry(
			"delete source message (admin)",
			lambda: bot.delete_message(
				chat_id=source_chat_id,
				message_id=source_message_id,
			),
			chat_id=source_chat_id,
			kind="delete",
		)
	except Exception as exc:
		print(
			f"[TAKEOFF_ADMIN] source message delete failed for "
			f"{source_chat_id}/{source_message_id}: {exc}",
			flush=True,
		)
		await callback.answer("删除群消息失败，请查看日志", show_alert=True)
		return
	try:
		await callback.message.edit_reply_markup(reply_markup=None)
	except Exception as exc:
		print(f"[TAKEOFF_ADMIN] keyboard cleanup failed: {exc}", flush=True)
	await callback.answer("群消息已删除")


@dp.callback_query(F.data.startswith("takeoff:ban"))
async def on_takeoff_ban(callback: CallbackQuery) -> None:
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	entities = [
		*(getattr(callback.message, "entities", None) or []),
		*(getattr(callback.message, "caption_entities", None) or []),
	]

	for entity in entities:
		entity_type = getattr(entity.type, "value", entity.type)
		entity_url = str(entity.url or "")
		if entity_type != "text_link" or not entity_url.startswith("https://b.oy/"):
			continue

		try:
			parse_text = entity_url.removeprefix("https://b.oy/")
			token = UtfConverter.unicode_cjk_to_telegram(parse_text)
			parsed = UtfConverter.parse_file_token(token)
			owner_user_id = int(parsed["user_id"])
			requester_user_id = int(callback.from_user.id)
		except Exception as exc:
			await callback.answer(f"解析 Owner 失败: {exc}", show_alert=True)
			return

		if requester_user_id != owner_user_id:
			await callback.answer("❌ 你不是机长，无法停飞此班机", show_alert=True)
			return

		try:
			await _telegram_call_with_retry(
				"delete takeoff message",
				lambda: callback.message.delete(),
				chat_id=callback.message.chat.id,
				kind="delete",
			)
		except Exception as delete_exc:
			print(f"[TAKEOFF_BAN] delete failed: {delete_exc}", flush=True)
			try:
				await callback.message.edit_reply_markup(
					reply_markup=InlineKeyboardMarkup(
						inline_keyboard=[[
							InlineKeyboardButton(
								text="已停飞",
								callback_data="takeoff:grounded",
							)
						]]
					)
				)
			except Exception as edit_exc:
				await callback.answer(f"停飞失败: {edit_exc}", show_alert=True)
				return

		await callback.answer("机长已停飞此班机", show_alert=True)
		return

	print(f"消息中找不到有效的取件码链接=>{callback.message}")
	await callback.answer("消息中找不到有效的取件码链接", show_alert=True)







# 同一条群消息的 👍/👎 编辑锁：防止并发双击造成重复编辑与重复计数
ALERT_EDIT_LOCKS: dict[tuple[int, int], asyncio.Lock] = {}


@dp.callback_query(F.data.startswith(("alert:like", "alert:dislike")))
async def on_alert_dislike(callback: CallbackQuery) -> None:
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	reply_markup = callback.message.reply_markup
	if not reply_markup or not getattr(reply_markup, "inline_keyboard", None):
		await callback.answer("没有可更新的按钮组", show_alert=True)
		return

	chat_id = int(callback.message.chat.id)
	message_id = int(callback.message.message_id)
	user_id = int(callback.from_user.id)
	edit_lock = ALERT_EDIT_LOCKS.setdefault((chat_id, message_id), asyncio.Lock())
	async with edit_lock:
		if not has_peach_exchange_for_user(user_id, message_id):
			await callback.answer("只有在兑换后的三分钟内可以 👍 或 👎", show_alert=True)
			return

		updated_rows: list[list[InlineKeyboardButton]] = []
		updated = False
		for row in reply_markup.inline_keyboard:
			new_row: list[InlineKeyboardButton] = []
			for button in row:
				button_callback = getattr(button, "callback_data", None)
				if button_callback == callback.data:
					new_text = bump_alert_button_text(button.text, button_callback)
					button = InlineKeyboardButton(
						text=new_text,
						callback_data=button_callback,
						url=button.url,
						web_app=button.web_app,
						login_url=button.login_url,
						switch_inline_query=button.switch_inline_query,
						switch_inline_query_current_chat=button.switch_inline_query_current_chat,
						switch_inline_query_chosen_chat=button.switch_inline_query_chosen_chat,
						copy_text=button.copy_text,
						callback_game=button.callback_game,
						pay=button.pay,
					)
					updated = True
				new_row.append(button)
			updated_rows.append(new_row)

		if not updated:
			await callback.answer("未找到可更新的按钮", show_alert=True)
			return

		try:
			await _telegram_call_with_retry(
				"update alert button",
				lambda: bot.edit_message_reply_markup(
					chat_id=chat_id,
					message_id=message_id,
					reply_markup=InlineKeyboardMarkup(inline_keyboard=updated_rows),
				),
				chat_id=chat_id,
				kind="edit",
			)
			remove_peach_exchange_for_user(user_id, message_id)
		except Exception:
			await callback.answer("更新按钮状态失败", show_alert=True)
			return

		await callback.answer("已更新", show_alert=False)
		return


@dp.callback_query(F.data.startswith(("click:like", "click:dislike")))
async def on_click_dislike(callback: CallbackQuery) -> None:
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	user_id = int(callback.from_user.id)
	message_id = int(callback.message.message_id)
	if has_peach_exchange_for_user(user_id, message_id):
		remove_peach_exchange_for_user(user_id, message_id)
		await callback.answer("有值", show_alert=True)
		return

	await callback.answer("没有值", show_alert=True)
	return


@dp.callback_query(F.data.startswith("tag:"))
async def on_tag_button_toggle(callback: CallbackQuery, state: FSMContext) -> None:
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	reply_markup = callback.message.reply_markup
	if not reply_markup or not getattr(reply_markup, "inline_keyboard", None):
		await callback.answer("没有可更新的按钮组", show_alert=True)
		return

	updated_rows: list[list[InlineKeyboardButton]] = []
	updated = False
	for row in reply_markup.inline_keyboard:
		new_row: list[InlineKeyboardButton] = []
		for button in row:
			button_callback = getattr(button, "callback_data", None)
			if button_callback == callback.data:
				button_text = button.text or ""
				new_text = (
					button_text.removeprefix("✅ ").removeprefix("✅")
					if button_text.startswith("✅")
					else f"✅ {button_text}"
				)
				button = InlineKeyboardButton(
					text=new_text,
					callback_data=button_callback,
					url=button.url,
					web_app=button.web_app,
					login_url=button.login_url,
					switch_inline_query=button.switch_inline_query,
					switch_inline_query_current_chat=button.switch_inline_query_current_chat,
					switch_inline_query_chosen_chat=button.switch_inline_query_chosen_chat,
					copy_text=button.copy_text,
					callback_game=button.callback_game,
					pay=button.pay,
				)
				updated = True
			new_row.append(button)
		updated_rows.append(new_row)

	if not updated:
		await callback.answer("未找到可更新的按钮", show_alert=True)
		return

	selected_tags = [
		str(button_callback).removeprefix("tag:")
		for row in updated_rows
		for button in row
		for button_callback in [getattr(button, "callback_data", None)]
		if (
			button_callback
			and str(button_callback).startswith("tag:")
			and (button.text or "").startswith("✅")
		)
	]

	try:
		await _telegram_call_with_retry(
			"toggle tag button",
			lambda: bot.edit_message_reply_markup(
				chat_id=int(callback.message.chat.id),
				message_id=int(callback.message.message_id),
				reply_markup=InlineKeyboardMarkup(inline_keyboard=updated_rows),
			),
			chat_id=int(callback.message.chat.id),
			kind="edit",
		)
		await state.update_data(tags=selected_tags)
	except Exception:
		await callback.answer("更新按钮状态失败", show_alert=True)
		return

	await callback.answer("已更新", show_alert=False)
	return


@dp.callback_query(F.data == "tag_select")
async def on_tag_select_info(callback: CallbackQuery) -> None:
	await callback.answer(
		"标签为选填，可根据内容选择合适的标签，也可以不选。",
		show_alert=True,
		cache_time=1000,
	)
	return

# 采菊投递节流：同一用户对同一条消息在间隔内只投递一次，防止连点重复发送
PEACH_REDELIVERY_MIN_INTERVAL = 10.0
PEACH_LAST_DELIVERY_AT: dict[tuple[int, int], float] = {}


def _prune_delivery_records() -> None:
	if len(PEACH_LAST_DELIVERY_AT) < 512:
		return
	cutoff = time.monotonic() - PEACH_REDELIVERY_MIN_INTERVAL
	for key, stamp in list(PEACH_LAST_DELIVERY_AT.items()):
		if stamp < cutoff:
			PEACH_LAST_DELIVERY_AT.pop(key, None)



@dp.callback_query(F.data.startswith(("peach:link","preview:link","buy:link")))
async def on_preview_link(callback: CallbackQuery) -> None:
	global DEFAULT_COVER_FILE_ID
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return
	message = callback.message

	act_type = callback.data.split(":")[0]

	
	

	# print(f"{callback.message.text}")

	if not message:
		await callback.answer("无法获取消息", show_alert=True)
		return

	entities = (
		getattr(message, "entities", None) or []
	) + (
		getattr(message, "caption_entities", None) or []
	)

	'''
	会有两个 url, 若是 https://peach.boy/ 开头的，则设为 mars_text , 其他的设为 url
	'''
	mars_text = next((e.url for e in entities if e.type == "text_link" and e.url.startswith("https://peach.boy/")), "")
	if mars_text:
		mars_text = mars_text.replace("https://peach.boy/", "")
	url = next((e.url for e in entities if e.type == "text_link" and not e.url.startswith("https://peach.boy/")), "")

	
	# print(f"message=>{message}")
	# url = next((e.url for e in entities if e.type == "text_link" and e.url), "")
	if not url:
		await callback.answer("找不到链接", show_alert=True)
		return

	# 解析 url, 取出 file_type 和 file_id
	file_data = parse_file_url(url)
	uploader_id = file_data.get("uploader_id","")
	file_type = file_data.get("file_type","")
	file_id = file_data.get("file_id","")
	thumb_file_id = file_data.get("thumb_file_id","")

	
	if not file_id:
		await callback.answer("此菊花已失效", show_alert=True)
		return

	reader_user_id = int(callback.from_user.id)
	# print(f"2439 reader_user_id = {reader_user_id}")

	is_admin  = False
	if reader_user_id in ADMIN_USER_IDS:
		is_admin = True

	requested_minutes = MEDIA_VIEW_CONSUMPTION_MINUTES
	user_lock = TAKEOFF_USER_LOCKS.setdefault(reader_user_id, asyncio.Lock())

	chat_id = callback.message.chat.id
	message_id = callback.message.message_id

	async with user_lock:
		delivery_key = (reader_user_id, message_id)
		if (
			time.monotonic() - PEACH_LAST_DELIVERY_AT.get(delivery_key, 0.0)
			< PEACH_REDELIVERY_MIN_INTERVAL
		):
			await callback.answer("刚刚已发送过，请稍后再试", show_alert=True, cache_time=0)
			return
		_prune_delivery_records()
		now_timestamp = int(app_now().timestamp())
		user_expire = await user_expire_cache.get(reader_user_id)
		# print(f"now_timestamp=>{now_timestamp}")
		# print(f"user_expire=>{user_expire}")
		if not is_admin:
		
			if (
				not user_expire
				or now_timestamp - user_expire.group_message_timestamp > 24 * 60 * 60
			):

				await callback.answer(
					text=(
						"📢 桃花村广播\n\n"
						"每日至少发言一次才能采菊。"					
					),
					parse_mode="HTML",
					show_alert=True,
				)

				return

			available_minutes = max(
				0,
				((user_expire.expire_timestamp if user_expire else 0) - now_timestamp) // 60,
			)

			if available_minutes < requested_minutes:
						
				await callback.answer(
					text=(
						f"目前你的桃气值不足，无法进行采菊。\n\n"
						f"你可以选择在桃花村发言 ( 1 分钟可得 1 桃气值 ) 或是分享资源，就可以获得桃气值。\n\n"
						f"🎈 至少有 2 句有效发言，且需要间隔 1 分钟"
					),
					show_alert=True,
					cache_time=0,
				)
				return


			if act_type == "peach" or act_type == "buy":	
				user_expire = await user_expire_cache.consume_minutes(reader_user_id, requested_minutes)
				if user_expire is None:
					await callback.answer("桃气值不足，请重新尝试", show_alert=True, cache_time=0)
					return


		#=========================================================================================
		requested_human_time = FormatUtils.minutes_to_day_hour(requested_minutes)[0]
		new_user_expire = user_expire or UserExpire(now_timestamp, now_timestamp)
		expire_text = FormatUtils.format_timestamp_utc8(new_user_expire.expire_timestamp)
		remaining_minutes = max(
			0,
			(new_user_expire.expire_timestamp - now_timestamp) // 60,
		)

		remaining_text, remaining_view_count = FormatUtils.minutes_to_day_hour(remaining_minutes)

		if mars_text:
			cover_text = from_mars(mars_text)
		else:
			cover_text = callback.message.text or callback.message.caption
			
		cover_text = f'{cover_text} <a href="{url}">ㅤ</a>'

		# cover_text = f'{from_mars(mars_text)} <a href="{url}">ㅤ</a>'

		

		# print(from_mars(mars_text))

		

		# print(f"cover_text=>{cover_text}")

		if act_type == "preview":
			notify_text = (
				f"{cover_text}"
			)
		else:
			notify_text = (
				f"{cover_text}\n\n"
				f"✅ 采菊成功，消耗 {requested_minutes // HOURLY_CONSUMPTION_MINUTES} 点桃气值。\n"
				f"🍑 剩余桃气值：{remaining_view_count} / {MAX_HP_CAPACITY_QUANTITY} 点\n"
				f"🕒 预计耗尽：{expire_text}\n"
			)

		notify_keyboard_rows: list[list[InlineKeyboardButton]] = []


		return_url = f"https://t.me/c/{str(chat_id).lstrip('-100')}/{message_id}"

		notify_keyboard_rows.append([
			InlineKeyboardButton(
				text="🔙 返回",
				url=f"{return_url}",
			),
		])

		if act_type == "preview":
			notify_keyboard_rows.append([
				InlineKeyboardButton(
					text="🍑 兑换",
					callback_data=f"buy:link:{message_id}",
				),
			])

		
		if is_admin:
			source_chat_id = int(callback.message.chat.id)
			source_message_id = int(callback.message.message_id)
			uploader_text = await FormatUtils.get_user_hyperlink(
				bot,
				{"id": uploader_id},
				show_uid=True,
			)
			
			notify_text += f"\n👤 上传者：{uploader_text}"
			notify_keyboard_rows.extend(
				_build_takeoff_admin_keyboard(
					uploader_id,
					source_chat_id,
					source_message_id,
				)
			)

		if act_type == "buy":
			# 从点击的 callback 直接复制其 reply_markup 中的按钮组，排除原来的“兑换”按钮
			source_markup = callback.message.reply_markup
			if source_markup and getattr(source_markup, "inline_keyboard", None):
				filtered_rows: list[list[InlineKeyboardButton]] = []
				for row in source_markup.inline_keyboard:
					filtered_row = [
						button for button in row
						if not (getattr(button, "callback_data", None) or "").startswith("buy:link:")
					]
					if filtered_row:
						filtered_rows.append(filtered_row)
				notify_markup = (
					InlineKeyboardMarkup(inline_keyboard=filtered_rows)
					if filtered_rows
					else None
				)
			else:
				notify_markup = (
					InlineKeyboardMarkup(inline_keyboard=notify_keyboard_rows)
					if notify_keyboard_rows
					else None
				)
		else:
			notify_markup = (
				InlineKeyboardMarkup(inline_keyboard=notify_keyboard_rows)
				if notify_keyboard_rows
				else None
			)

		try:
			if act_type == "preview":
				if thumb_file_id:
					await _telegram_call_with_retry(
						"deliver peach cover (photo)",
						lambda: bot.send_photo(
							chat_id = callback.from_user.id,
							photo =thumb_file_id,
							parse_mode="HTML",
							reply_markup=notify_markup,
							caption=notify_text,
						),
						chat_id=callback.from_user.id,
					)
					
				else:	
					if DEFAULT_COVER_FILE_ID is None:
						published_message = await _telegram_call_with_retry(
							"send default cover",
							lambda: bot.send_photo(
								chat_id = callback.from_user.id,
								photo=BufferedInputFile(
									_get_default_image_bytes(),
									filename="default_image.jpeg",
								),
								reply_markup=notify_markup,
								caption=notify_text,
								parse_mode="HTML" if notify_text else None,
							),
							chat_id=callback.from_user.id,
						)
						DEFAULT_COVER_FILE_ID = (
							published_message.photo[-1].file_id
							if published_message.photo
							else None
						)
					else:
						published_message = await _telegram_call_with_retry(
							"send cached default cover",
							lambda: bot.send_photo(
								chat_id = callback.from_user.id,
								photo=DEFAULT_COVER_FILE_ID,
								reply_markup=notify_markup,
								caption=notify_text,
								parse_mode="HTML" if notify_text else None,
							),
							chat_id=callback.from_user.id,
						)



				await callback.answer(
					url=f"https://t.me/{bot_name}?start=fly_{chat_id}_{message_id}",
					cache_time=0,
				)


			elif act_type == "peach":

				if file_type == "video":
					await _telegram_call_with_retry(
						"deliver peach media (video)",
						lambda: bot.send_video(
							chat_id = callback.from_user.id,
							video =file_id,
							parse_mode="HTML",
							reply_markup=notify_markup,
							caption=notify_text,
						),
						chat_id=callback.from_user.id,
					)
				elif file_type == "document":
					await _telegram_call_with_retry(
						"deliver peach media (document)",
						lambda: bot.send_document(
							chat_id = callback.from_user.id,
							document =file_id,
							parse_mode="HTML",
							reply_markup=notify_markup,
							caption=notify_text,
						),
						chat_id=callback.from_user.id,
					)

				remember_peach_exchange_record(message_id, reader_user_id)
				PEACH_LAST_DELIVERY_AT[delivery_key] = time.monotonic()

				await callback.answer(
					url=f"https://t.me/{bot_name}?start=fly_{chat_id}_{message_id}",
					cache_time=0,
				)



			elif act_type == "buy":
				# todo 使用 edit 重新更新媒体, 视 file_type 和 file_id 确定
				await bot.edit_message_media(
					media=InputMediaDocument(
						media=file_id,
						parse_mode="HTML",
						caption=notify_text,
					),
					reply_markup=notify_markup,
					chat_id=callback.from_user.id,
					message_id=message_id,
				)
				source_message_id = callback.data.split(":")[-1]
				remember_peach_exchange_record(source_message_id, reader_user_id)
				PEACH_LAST_DELIVERY_AT[delivery_key] = time.monotonic()


		except TelegramRetryAfter as exc:
			# 闸门已重试仍被限流：回滚桃气值并明确提示限流，避免用户立刻重试加剧 flood
			if not is_admin:
				await user_expire_cache.refund_minutes(reader_user_id, requested_minutes)
			print(f"[TAKEOFF] media delivery rate limited: {exc}", flush=True)
			await callback.answer("⚠️ Telegram 限流中，请稍等几秒再试", show_alert=True, cache_time=0)
			return
		except Exception as exc:
			if not is_admin:
				await user_expire_cache.refund_minutes(reader_user_id, requested_minutes)
			if "Forbidden: bot can't initiate conversation with a user" in str(exc):
				await callback.answer("🤖 请先和新的桃宝机器人私信对话过一次", show_alert=True, cache_time=0)
				return
			print(f"[TAKEOFF] media delivery failed: {exc}", flush=True)
			await callback.answer("❌ 媒体发送失败，请稍后重试", show_alert=True, cache_time=0)
			return

@dp.callback_query(F.data.startswith("backup:peach:link"))
async def on_backup_peach_link(callback: CallbackQuery) -> None:
	if not callback.message:
		await callback.answer("无法获取消息", show_alert=True)
		return
	message = callback.message

	# print(f"{callback.message.text}")

	if not message:
		await callback.answer("无法获取消息", show_alert=True)
		return


	entities = getattr(message, "entities", None) or []
	url = next((e.url for e in entities if e.type == "text_link" and e.url), "")
	if not url:
		await callback.answer("找不到链接", show_alert=True)
		return

	# 解析 url, 取出 file_type 和 file_id
	file_data = parse_file_url(url)
	uploader_id = file_data.get("uploader_id","")
	file_type = file_data.get("file_type","")
	file_id = file_data.get("file_id","")
	thumb_file_id = file_data.get("thumb_file_id","")

	
	if not file_id:
		await callback.answer("此菊花已失效", show_alert=True)
		return

	reader_user_id = int(callback.from_user.id)
	# print(f"2439 reader_user_id = {reader_user_id}")

	is_admin  = False
	if reader_user_id in ADMIN_USER_IDS:
		is_admin = True



	now = app_now()


	requested_minutes = MEDIA_VIEW_CONSUMPTION_MINUTES
	user_lock = TAKEOFF_USER_LOCKS.setdefault(reader_user_id, asyncio.Lock())

	chat_id = callback.message.chat.id
	message_id = callback.message.message_id

	async with user_lock:
		delivery_key = (reader_user_id, message_id)
		if (
			time.monotonic() - PEACH_LAST_DELIVERY_AT.get(delivery_key, 0.0)
			< PEACH_REDELIVERY_MIN_INTERVAL
		):
			await callback.answer("刚刚已发送过，请稍后再试", show_alert=True, cache_time=0)
			return
		_prune_delivery_records()
		now_timestamp = int(app_now().timestamp())
		user_expire = await user_expire_cache.get(reader_user_id)
		# print(f"now_timestamp=>{now_timestamp}")
		# print(f"user_expire=>{user_expire}")
		if (
			not user_expire
			or now_timestamp - user_expire.group_message_timestamp > 24 * 60 * 60
		):

			await callback.answer(
				text=(
					"📢 桃花村广播\n\n"
					"每日至少发言一次才能采菊。"					
				),
				parse_mode="HTML",
				show_alert=True,
			)

			return

		available_minutes = max(
			0,
			((user_expire.expire_timestamp if user_expire else 0) - now_timestamp) // 60,
		)

		if available_minutes < requested_minutes:
					
			await callback.answer(
				text=(
					f"目前你的桃气值不足，无法进行采菊。\n\n"
					f"你可以选择在桃花村发言 ( 1 分钟可得 1 桃气值 ) 或是分享资源，就可以获得桃气值。"
				),
				show_alert=True,
				cache_time=0,
			)
			return

		new_user_expire = await user_expire_cache.consume_minutes(reader_user_id, requested_minutes)
		if new_user_expire is None:
			await callback.answer("桃气值不足，请重新尝试", show_alert=True, cache_time=0)
			return

		requested_human_time = FormatUtils.minutes_to_day_hour(requested_minutes)[0]


		expire_text = FormatUtils.format_timestamp_utc8(new_user_expire.expire_timestamp)

		remaining_minutes = max(
			0,
			(new_user_expire.expire_timestamp - now_timestamp) // 60,
		)

		remaining_text, remaining_view_count = FormatUtils.minutes_to_day_hour(remaining_minutes)

		cover_text = callback.message.text
		# cover_text = cover_text.replace('🌼',f'<a href="{url}">🌼</a>')
		cover_text = f'{cover_text} <a href="{url}">ㅤ</a>'
		# print(f"cover_text=>{cover_text}")

		notify_text = (
			f"{cover_text}\n\n"
			f"✅ 采菊成功，消耗 {requested_minutes // HOURLY_CONSUMPTION_MINUTES} 点桃气值。\n"
			f"🍑 剩余桃气值：{remaining_view_count} / {MAX_HP_CAPACITY_QUANTITY} 点\n"
			f"🕒 预计耗尽：{expire_text}\n"
		)

		notify_keyboard_rows: list[list[InlineKeyboardButton]] = []

		return_url = f"https://t.me/c/{str(chat_id).lstrip('-100')}/{message_id}"

		notify_keyboard_rows.append([
			InlineKeyboardButton(
				text="🔙 返回",
				url=f"{return_url}",
			),
		])

		# notify_keyboard_rows.append([
		# 	InlineKeyboardButton(
		# 		text="👍",
		# 		callback_data=f"click:like:{message_id}",
		# 	),
		# 	InlineKeyboardButton(
		# 		text="👎",
		# 		callback_data=f"click:dislike:{message_id}",
		# 	),
		# ])

		if is_admin:
			source_chat_id = int(callback.message.chat.id)
			source_message_id = int(callback.message.message_id)
			uploader_text = await FormatUtils.get_user_hyperlink(
				bot,
				{"id": uploader_id},
				show_uid=True,
			)
			notify_text += f"\n👤 上传者：{uploader_text}"
			notify_keyboard_rows.extend(
				_build_takeoff_admin_keyboard(
					uploader_id,
					source_chat_id,
					source_message_id,
				)
			)
		notify_markup = (
			InlineKeyboardMarkup(inline_keyboard=notify_keyboard_rows)
			if notify_keyboard_rows
			else None
		)



		try:
			if file_type == "video":
				await _telegram_call_with_retry(
					"deliver peach media (video)",
					lambda: bot.send_video(
						chat_id = callback.from_user.id,
						video =file_id,
						parse_mode="HTML",
						reply_markup=notify_markup,
						caption=notify_text,
					),
					chat_id=callback.from_user.id,
				)
			elif file_type == "document":
				await _telegram_call_with_retry(
					"deliver peach media (document)",
					lambda: bot.send_document(
						chat_id = callback.from_user.id,
						document =file_id,
						parse_mode="HTML",
						reply_markup=notify_markup,
						caption=notify_text,
					),
					chat_id=callback.from_user.id,
				)

			# print(f"send_result: {send_result}")
			# if not send_result.get("ok", False):
				
			# 	await callback.answer("answer_text", show_alert=True, cache_time=0)
			# 	return

			# user_expire_cache.extend_minutes(
			# 	reader_user_id,
			# 	MEDIA_VIEW_CONSUMPTION_MINUTES,
			# )

			remember_peach_exchange_record(message_id, reader_user_id)
			PEACH_LAST_DELIVERY_AT[delivery_key] = time.monotonic()

			await callback.answer(
				url=f"https://t.me/{bot_name}?start=fly_{chat_id}_{message_id}",
				cache_time=0,
			)


		except TelegramRetryAfter as exc:
			# 闸门已重试仍被限流：回滚桃气值并明确提示限流，避免用户立刻重试加剧 flood
			await user_expire_cache.refund_minutes(reader_user_id, requested_minutes)
			print(f"[TAKEOFF] media delivery rate limited: {exc}", flush=True)
			await callback.answer("⚠️ Telegram 限流中，请稍等几秒再试", show_alert=True, cache_time=0)
			return
		except Exception as exc:
			await user_expire_cache.refund_minutes(reader_user_id, requested_minutes)
			if "Forbidden: bot can't initiate conversation with a user" in str(exc):
				await callback.answer("🤖 请先和新的桃宝机器人私信对话过一次", show_alert=True, cache_time=0)
				return
			print(f"[TAKEOFF] media delivery failed: {exc}", flush=True)
			await callback.answer("❌ 媒体发送失败，请稍后重试", show_alert=True, cache_time=0)
			return



# 删除「XXX 置顶了一条消息」服务消息
@dp.message(
	F.chat.id.in_({CHAT_SCHOOL_GROUP_ID, CHAT_PUBLIC_GROUP_ID}),
	F.pinned_message
)
async def delete_pin_service_message(message: Message) -> None:
	if message.pinned_message:
		await message.delete()
		return
	

@dp.message(F.chat.id.in_({CHAT_SCHOOL_GROUP_ID, CHAT_PUBLIC_GROUP_ID}), F.text)
async def on_reward_group_message(message: Message) -> None:

	
	if not message.from_user or message.from_user.is_bot:
		return
	text = (message.text or "").strip()
	if len(text) < 2 or text.startswith("/"):
		return

	check_result = censor.check_content(text)
	if check_result == "delete":
		print(f"[DELETE] message deleted: {text}")
		await message.delete()
		return
	elif check_result == "ban":
		print(f"[BAN] message banned: {text}")
		await message.delete()
		entry, group_ban_error = await _ban_user(
			user_id=message.from_user.id,
			reason=f"违规内容:{text} ",
			created_by=0,
			target_chats=TARGET_CHATS,
		)
		return
	elif check_result == "ignored":
		print(f"[IGNORED] message ignored: {text}")
		return
	# else:
	# 	print(f"[UNKNOWN] message with unknown check result: {text}")





	user_id = int(message.from_user.id)
	async with MESSAGE_REWARD_LOCKS.setdefault(user_id, asyncio.Lock()):
		now_timestamp = int(app_now().timestamp())
		previous_user_expire = await user_expire_cache.get(user_id)
		if (
			previous_user_expire
			and now_timestamp - previous_user_expire.group_message_timestamp < 60
		):
			return

		base_timestamp = max(
			now_timestamp,
			previous_user_expire.expire_timestamp if previous_user_expire else 0,
		)
		user_expire = await user_expire_cache.extend_minutes(
			user_id,
			MESSAGE_REWARD_MINUTES,
			group_message_timestamp=now_timestamp,
		)
		actual_added_minutes = max(
			0,
			(user_expire.expire_timestamp - base_timestamp) // 60,
		)
	# print(
	# 	f"[MESSAGE_REWARD] user {user_id} granted "
	# 	f"{actual_added_minutes}/{MESSAGE_REWARD_MINUTES} minutes",
	# 	flush=True,
	# )


@dp.chat_join_request()
async def on_join_request(join_request: ChatJoinRequest) -> None:
	if SUBSRCIBE_PREVIEW_GROUP_ID and join_request.chat.id == SUBSRCIBE_PREVIEW_GROUP_ID:
		await _handle_juhua_join_request(join_request)
		return
	if join_request.chat.id not in {CHAT_PUBLIC_GROUP_ID, CHAT_SCHOOL_GROUP_ID}:
		print(f"[JOIN_REQUEST] ignored join request from chat {join_request.chat.id}", flush=True)
		return
	print(f"[JOIN_REQUEST] {join_request.from_user.id}", flush=True)
	try:
		now_timestamp = int(app_now().timestamp())
		user_expire = await user_expire_cache.get(int(join_request.from_user.id))
		if not user_expire or user_expire.expire_timestamp <= now_timestamp:

			text = f"🚧 为避免验证您是同好身份，请入村前先交一份——传送一份资源（文件或视频）给我，确认你我是否志同道同。\n\n📤 传送完成后，再重新申请加入群组。\n\n🍑 确认完成后，方可入村。"
			try:
				await _telegram_call_with_retry(
					"join request notice dm",
					lambda: bot.send_message(chat_id=join_request.from_user.id, text=text),
					chat_id=join_request.from_user.id,
				)
			except Exception as exc:
				# DM 失败（含限流）不阻断拒绝流程，避免申请悬挂
				print(f"[JOIN_REQUEST] dm failed for user_id:{join_request.from_user.id}: {exc}", flush=True)
			await join_request.decline()

			return
		# 检查申请者的桃气值是否逾期或不存在
		
		await join_request.approve()
			
	except Exception as exc:
		print(f"[JOIN_REQUEST] failed to approve join request: {exc}", flush=True)


async def _handle_juhua_join_request(join_request: ChatJoinRequest) -> None:
	user_id = int(join_request.from_user.id)

	if await blacklist_store.is_blocked(user_id):
		# await reject("❌ 无法加入菊花台：你目前在黑名单中。")
		return

	lock = JUHUA_JOIN_LOCKS.setdefault(user_id, asyncio.Lock())
	async with lock:
		async def reject(reason: str) -> None:
			try:
				await _telegram_call_with_retry(
					"juhua join rejection notice",
					lambda: bot.send_message(chat_id=join_request.user_chat_id, text=reason),
					chat_id=join_request.user_chat_id,
				)
			except Exception as exc:
				print(f"[JUHUA_JOIN] rejection notice failed for {user_id}: {exc}", flush=True)
			await join_request.decline()



		# Ignore duplicate updates once the applicant is already a member.
		member = await bot.get_chat_member(chat_id=join_request.chat.id, user_id=user_id)
		if UserManager.is_current_chat_member(member):
			return
		user_expire = await user_expire_cache.consume_minutes(user_id, JUHUA_JOIN_COST_MINUTES)
		if user_expire is None:
			await reject(
				"❌ 加入菊花台申请已拒绝：剩余桃气不足 24 点，无法支付入群所需的 24 点桃气。\n"
				"请先在桃花村发言或分享资源，累积足够桃气后重新申请。"
			)
			return
		try:
			await join_request.approve()
		except Exception:
			await user_expire_cache.refund_minutes(user_id, JUHUA_JOIN_COST_MINUTES)
			raise


def _inactive_cutoff_timestamp(now_timestamp: int | None = None) -> int:
	now_timestamp = now_timestamp or int(app_now().timestamp())
	return now_timestamp - INACTIVE_EXPIRE_DAYS * 24 * 60 * 60


async def _is_inactive_candidate(user_id: int, now_timestamp: int) -> bool:
	user_id = int(user_id)
	if user_id in ADMIN_USER_IDS or await blacklist_store.is_blocked(user_id):
		return False
	bot_user_id = int(getattr(bot, "id", 0) or 0)
	if bot_user_id and user_id == bot_user_id:
		return False
	user_expire = await user_expire_cache.get(user_id)
	return bool(
		user_expire
		and user_expire.expire_timestamp >= _inactive_cutoff_timestamp(now_timestamp)
	)

async def _get_inactive_candidates(now_timestamp: int) -> list[tuple[int, UserExpire]]:
	candidates = [
		(user_id, user_expire)
		for user_id, user_expire in (await user_expire_cache.list_users()).items()
		if await _is_inactive_candidate(user_id, now_timestamp)
	]
	return sorted(
		candidates,
		key=lambda item: (item[1].expire_timestamp, item[0]),
	)

'''
Command
'''

@dp.message(Command("show_candidate"))
async def cmd_show_candidate(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		return

	page_text = str(command.args or "").strip()
	page = ParseUtils._parse_positive_user_id(page_text) if page_text else 1
	if page is None:
		await message.reply("用法：/show_candidate [页码]")
		return

	now_timestamp = int(app_now().timestamp())
	# 获取所有未逾期的用户（排除管理员和黑名单用户）
	active_candidates = []
	bot_user_id = int(getattr(bot, "id", 0) or 0)
	
	for user_id, user_expire in (await user_expire_cache.list_users()).items():
		# 跳过管理员
		if user_id in ADMIN_USER_IDS:
			continue
		# 跳过黑名单用户
		if await blacklist_store.is_blocked(user_id):
			continue
		# 跳过 bot 自己
		if bot_user_id and user_id == bot_user_id:
			continue
		# 只包含未逾期的用户
		if user_expire and user_expire.expire_timestamp > now_timestamp:
			active_candidates.append((user_id, user_expire))
	
	# 按过期时间排序（从早到晚）
	active_candidates = sorted(
		active_candidates,
		key=lambda item: (item[1].expire_timestamp, item[0]),
		reverse=True,
	)
	
	if not active_candidates:
		await message.reply("目前没有未逾期的用户")
		return

	# for user_id, user_expire in active_candidates:
	# 	print(f"{user_id}: {user_expire}")
	# 	remaining_seconds = user_expire.expire_timestamp - now_timestamp
	# 	now_timestamp = int(app_now().timestamp())
	# 	new_expire_timestamp  = user_expire.expire_timestamp + remaining_seconds
	# 	user_expire_cache.update(
	# 		user_id,
	# 		new_expire_timestamp,
	# 		group_message_timestamp=now_timestamp,
	# 	)

		

	# 	try:
	# 		val = remaining_seconds // (60*60)
	# 		await bot.send_message(
	# 			user_id,
	# 			f"{val} 感谢。",
	# 		)
	# 	except Exception:
	# 		pass

	# 	await asyncio.sleep(0.3)



	total = len(active_candidates)
	total_pages = (total + PER_PAGE_SIZE - 1) // PER_PAGE_SIZE
	if page > total_pages:
		await message.reply(f"❌ 页码超出范围，共 {total_pages} 页")
		return

	start = (page - 1) * PER_PAGE_SIZE
	page_candidates = active_candidates[start:start + PER_PAGE_SIZE]
	lines = [
		f"👥 未逾期用户名单（第 {page}/{total_pages} 页，共 {total} 人）",
	]
	for user_id, user_expire in page_candidates:
		remaining_seconds = user_expire.expire_timestamp - now_timestamp
		remaining_days = remaining_seconds // (24 * 60 * 60)
		remaining_hours = (remaining_seconds % (24 * 60 * 60)) // (60 * 60)
		remaining_minutes = (remaining_seconds % (60 * 60)) // 60
		
		# 格式化剩余时间
		if remaining_days > 0:
			time_text = f"{remaining_days} 天 {remaining_hours} 小时"
		elif remaining_hours > 0:
			time_text = f"{remaining_hours} 小时 {remaining_minutes} 分钟"
		else:
			time_text = f"{remaining_minutes} 分钟"
		
		lines.append(
			f"\n{user_id}｜剩余 {time_text}｜"
			f"到期: {FormatUtils.format_timestamp_utc8(user_expire.expire_timestamp)}"
		)
	await message.reply("\n".join(lines))

@dp.message(Command("inactive_candidate"))
async def cmd_inactive_candidate(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		return

	page_text = str(command.args or "").strip()
	page = ParseUtils._parse_positive_user_id(page_text) if page_text else 1
	if page is None:
		await message.reply("用法：/inactive_candidate [页码]")
		return

	now_timestamp = int(app_now().timestamp())
	candidates = await _get_inactive_candidates(now_timestamp)
	if not candidates:
		await message.reply(
			f"目前没有通行证过期超过 {INACTIVE_EXPIRE_DAYS} 天的用户"
		)
		return

	total = len(candidates)
	total_pages = (total + PER_PAGE_SIZE - 1) // PER_PAGE_SIZE
	if page > total_pages:
		await message.reply(f"❌ 页码超出范围，共 {total_pages} 页")
		return

	start = (page - 1) * PER_PAGE_SIZE
	page_candidates = candidates[start:start + PER_PAGE_SIZE]
	lines = [
		f"🧹 不活跃候选名单（第 {page}/{total_pages} 页，共 {total} 人）",
		f"条件：通行证过期超过 {INACTIVE_EXPIRE_DAYS} 天",
	]
	for user_id, user_expire in page_candidates:
		expired_days = max(
			0,
			(now_timestamp - user_expire.expire_timestamp) // (24 * 60 * 60),
		)
		lines.append(
			f"\n{user_id}｜过期 {expired_days} 天｜"
			f"{FormatUtils.format_timestamp_utc8(user_expire.expire_timestamp)}\n"
			
		)
	await message.reply("\n".join(lines))

@dp.message(F.chat.type == "private", Command("start"))
async def cmd_start(message: Message, command: CommandObject) -> None:
	args = str(command.args or "").strip()

	if "fly_" in args:
		try: 
			await message.delete()
		except Exception as exc:
			print(f"[START] failed to fly: {exc}", flush=True)
		
		return
	elif not args:
		await cmd_rule(message)
	else:			
		return



@dp.message(F.chat.type == "private", Command("admin"))
async def cmd_admin(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		await message.reply("❌ 无效指令")
		return

	lines = [
		"🛠️ 管理员命令总览",
		"",
		"/me — 查看当前飞行通行证状态与剩余可请求数量",
		"/bonus [用户id] — 给指定用户补充桃气值（默认自己，最多补至上限）",
		"/expire15 [用户id] — 直接设置 15 天桃气时限（默认自己）",
		"/ban [用户id|回复用户] [原因] — 封禁用户并从群组移除",
		"/unban [用户id] — 解除封禁",		
		"/baninfo [用户id] — 查看黑名单资料",
		"/banlist [页码] — 查看黑名单列表",		
		"/userinfo [用户id] — 查询用户时限及黑名单状态",		
		"/send_batch [batch_id] — 查看指定批次内容",
		"/rule — 查看机场规则与奖励机制",		
		"/start — 进入入口流程",		
		"/admin — 查看管理员命令说明",
	]
	await message.reply("\n".join(lines))


@dp.message(F.chat.type == "private", Command("send_batch"))
async def cmd_send_batch(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		await message.reply("❌ 无效指令")
		return

	batch_id = str(command.args or "").strip()
	if not batch_id or len(batch_id) > 64:
		await message.reply("用法：/send_batch [batch_id]")
		return

	batch = await batch_store.get(batch_id)
	if batch is None:
		await message.reply(f"❌ 找不到批次：{batch_id}")
		return

	batch_content = str(batch.get("batch_content", "") or "").strip()
	media_items = await received_media_store.get_media_by_batch_id(batch_id)
	if not media_items:
		await message.reply(f"❌ 批次没有媒体：{batch_id}")
		return

	thumb_file_id = str(media_items[0].get("thumb_file_id", "") or "").strip()
	thumb_file_unique_id = str(media_items[0].get("thumb_file_unique_id", "") or "").strip()
	if not thumb_file_id:
		await message.reply(f"❌ 批次第一笔媒体没有缩略图：{batch_id}")
		return
	recovered_thumb_file_id = None
	if bkbot is not None:
		try:
			recovered_thumb_file_id = await media_text_sender._recover_file(
				bot,
				bkbot,
				"p",
				thumb_file_id,
			)
		except Exception as exc:
			print(f"[SEND_BATCH] backup recovery failed: {exc}", flush=True)
	else:
		print("[SEND_BATCH] backup Bot is not configured", flush=True)

	if not recovered_thumb_file_id:
		if not thumb_file_unique_id:
			await message.reply(f"❌ 批次第一笔媒体没有缩略图唯一编号：{batch_id}")
			return
		print(
			f"[SEND_BATCH] requesting X Bot with "
			f"thumb_file_unique_id={thumb_file_unique_id}",
			flush=True,
		)
		recovered_thumb_file_id = await _request_x_man(thumb_file_unique_id)
		if not recovered_thumb_file_id:
			await message.reply("❌ 无法从 X Bot 取得缩略图")
			return

	print(f"recovered_thumb_file_id={recovered_thumb_file_id}", flush=True)

	await _telegram_call_with_retry(
		"send batch thumbnail",
		lambda: bot.send_photo(
			chat_id=message.chat.id,
			photo=recovered_thumb_file_id,
			caption=batch_content or None,
		),
		chat_id=message.chat.id,
	)




@dp.message(F.chat.type == "private", Command("join_juhua"))
async def cmd_join_juhua(message: Message) -> None:
	if not message.from_user:
		return
	if not SUBSRCIBE_PREVIEW_GROUP_ID:
		await message.reply("菊花台暂未开放，请稍后再试。")
		return
	if await blacklist_store.is_blocked(int(message.from_user.id)):
		# await message.reply("❌ 无法加入菊花台：你目前在黑名单中。")
		return
	invite = await bot.create_chat_invite_link(
		chat_id=SUBSRCIBE_PREVIEW_GROUP_ID,
		name="菊花台入群申请",
		creates_join_request=True,
	)




	text  = '''
	<blockquote>🌸 桃源深处有高台，正是陶公采菊处</blockquote>

	各位寻幽探秘的老司机、各位挑剔的枪手们——

	全新【预览频道】现已落成登台！

	<blockquote>✨ 登台之后，你能看到什么？</blockquote>

	1️⃣ 代码直提，不再绝版 

	以前老机器人炸号、失联、再也拿不到的心水资源，这里全给你们捞回来了！只需轻轻复制资源代码，再也不用担心炸号即绝版！

	2️⃣ 预览随心，告别盲盒 

	这里陈列的，是过去桃宝里看不到的高清预览、生动切片，身段好不好、可爱不可爱，点开一眼看光！合不合胃口，一秒见分晓～

	<blockquote>🎟 如何登台？</blockquote>

	高台虽好，但从不招待空手而来的闲人：
	消耗 24点桃气 即可解锁进入 ；只要你账上有桃气，就能在高台上一直逛！

	不过一旦桃气消耗归零，将会被自动移出频道。

	<i>想在台上长留？记得平时在群里多吹水、多投稿，保持桃气充盈，别让自己弹尽粮绝被请下台。</i>

	路已指明，秘境已开。 想闻闻真正的嫩菊清芳，就别在山脚下干瞪眼了～
	'''



	await message.reply(
		text,
		reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
			InlineKeyboardButton(text="🌼 确定加入菊花台", url=invite.invite_link),
		]]),
		parse_mode="HTML",
	)


@dp.message(F.chat.type == "private", Command("bonus"))
async def cmd_bonus(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		await message.reply("❌ 无效指令")
		return
	if not message.from_user:
		return

	args = str(command.args or "").strip()
	if not args:
		target_user_id = int(message.from_user.id)
	else:
		target_user_id = ParseUtils._parse_positive_user_id(args)
		if target_user_id is None:
			await message.reply("用法：/bonus [用户id]")
			return

	now_timestamp = int(app_now().timestamp())
	previous_user_expire = await user_expire_cache.get(target_user_id)
	base_timestamp = max(
		now_timestamp,
		previous_user_expire.expire_timestamp if previous_user_expire else 0,
	)
	user_expire = await user_expire_cache.extend_minutes(
		target_user_id,
		MAX_HP_CAPACITY_MINUTES,
		group_message_timestamp=now_timestamp,
	)
	actual_added_minutes = max(
		0, (user_expire.expire_timestamp - base_timestamp) // 60,
	)
	remaining_minutes = max(
		0, (user_expire.expire_timestamp - now_timestamp) // 60,
	)
	actual_added_text = FormatUtils.minutes_to_day_hour(actual_added_minutes)[0]
	remaining_text, remaining_view_count = FormatUtils.minutes_to_day_hour(remaining_minutes)
	expire_text = FormatUtils.format_timestamp_utc8(user_expire.expire_timestamp)

	await message.reply(
		"✅ 已发放桃气奖励\n"
		f"目标用户：{target_user_id}\n"
		f"本次增加：{actual_added_text}\n"
		f"预计耗尽：{expire_text}\n"
		f"🍑 剩余桃气值：{remaining_view_count} / {MAX_HP_CAPACITY_QUANTITY} 点（约 {remaining_text}）"
	)


@dp.message(F.chat.type == "private", Command("expire15"))
async def cmd_expire15(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		await message.reply("❌ 无效指令")
		return
	if not message.from_user:
		return

	args = str(command.args or "").strip()
	if not args:
		target_user_id = int(message.from_user.id)
	else:
		target_user_id = ParseUtils._parse_positive_user_id(args)
		if target_user_id is None:
			await message.reply("用法：/expire15 [用户id]")
			return

	expire_timestamp = int(app_now().timestamp()) + 15 * 24 * 60 * 60
	user_expire = await user_expire_cache.update(target_user_id, expire_timestamp)
	await message.reply(
		"✅ 已设置特权桃气时限\n"
		f"目标用户：{target_user_id}\n"
		"有效期限：15 天\n"
		f"预计耗尽：{FormatUtils.format_timestamp_utc8(user_expire.expire_timestamp)}"
	)


async def get_user_status(from_user_id):
	now_timestamp = int(app_now().timestamp())
	user_expire = await user_expire_cache.get(int(from_user_id))
	if not user_expire or user_expire.expire_timestamp <= now_timestamp:
		status_text = (
			"<blockquote>📊 村民状态</blockquote>\n"
			"状态：目前没有桃气\n"
			"你可以在桃花村发言或分享资源来增加桃气值。"
		)
		return status_text

	remaining_seconds = user_expire.expire_timestamp - now_timestamp
	remaining_minutes = remaining_seconds // 60
	available_view_count = remaining_minutes // HOURLY_CONSUMPTION_MINUTES
	expire_text = FormatUtils.format_timestamp_utc8(user_expire.expire_timestamp)
	hp_bar = FormatUtils.hp_bar(available_view_count, MAX_HP_CAPACITY_QUANTITY)
	status_text = (
		"<blockquote>📊 村民状态</blockquote>\n\n"
		f"🍑 桃气值：{available_view_count} / {MAX_HP_CAPACITY_QUANTITY} \n"
		f"{hp_bar}\n\n"
		f"⏳ 可维持：{FormatUtils.format_duration(remaining_seconds)}\n"
		f"🕒 预计耗尽：{expire_text}\n\n"
		f"🎈 <i>桃气值不足不能采菊，但不会被逐出桃花村</i>"
		
	)
	return status_text
@dp.message(F.chat.type == "private", Command("me"))
async def cmd_me(message: Message) -> None:
	if not message.from_user:
		return

	if await blacklist_store.is_blocked(int(message.from_user.id)):
		print("黑名单用户 {message.from_user.id}", flush=True)
		return

	status_text = await get_user_status(message.from_user.id)
	await message.reply(status_text, parse_mode="HTML")
		


# 同时监听 /home 和 /rule 命令
@dp.message(F.chat.type == "private", Command("home"))
async def cmd_home(message: Message) -> None:
	if await blacklist_store.is_blocked(int(message.from_user.id)):
		print("黑名单用户 {message.from_user.id}", flush=True)
		return
	await message.reply(
		"https://t.me/thlgohome"
	)
# 同时监听 /home 和 /rule 命令
@dp.message(F.chat.type == "private", Command("rule"))
async def cmd_rule(message: Message) -> None:
	if await blacklist_store.is_blocked(int(message.from_user.id)):
		print("黑名单用户 {message.from_user.id}", flush=True)
		return

	
	media_upload_extend_text = FormatUtils.minutes_to_day_hour(MEDIA_UPLOAD_EXTEND_MINUTES)[0]

	view_cost_text = FormatUtils.minutes_to_day_hour(MEDIA_VIEW_CONSUMPTION_MINUTES)[0]
	message_extend_text = FormatUtils.minutes_to_day_hour(MESSAGE_REWARD_MINUTES)[0]
	max_duration_text = FormatUtils.minutes_to_day_hour(MAX_HP_CAPACITY_MINUTES)[0]

	reply_markup = InlineKeyboardMarkup(
		inline_keyboard=[
			[
				InlineKeyboardButton(
					text="🌸 加入桃花林",
					url=(
						f"{CHAT_PUBLIC_LINK}"
					),
				)
			]
		]
	)


	await message.reply(
		"🌸 桃花村的传说与生存法则\n\n"
		"<i>传说，在群山深处有一座神奇的桃花村。村中天地灵气汇聚，孕育出一种特殊的能量——「桃气值」。\n\n"
		"桃气值是村民在桃花村生活、交流与探索的重要能量。村民可以通过日常交流与分享资源获得桃气值，而查看其他村民分享的资源，以及维持日常生活，都需要消耗桃气值。\n\n"
		"为了维持桃花村的秩序与能量平衡，村中流传着以下法则。</i>\n\n"

		"<blockquote expandable>🌸 一、共鸣生息\n"
		"桃花村中生长着一棵神奇的「共鸣树」。村民之间的发言交流，会让共鸣树感受到村庄的生机与活力，并将这份共鸣转化为桃气值。\n"
		"村民在桃花村（桃花林和桃花源）进行符合条件的交流，即可获得桃气值。</blockquote>"

		f"✨ 每次有效交流，可获得 {MESSAGE_REWARD_QUANTITY} 点桃气值。\n"
		"每分钟最多计算一次有效交流。重复刷屏、无意义的消息或不符合条件的内容，不会触发共鸣。\n\n"
		
		"<blockquote expandable>🌿 二、灵韵馈赠\n"
		"桃花村鼓励村民分享有价值的视频与文件，让更多村民能够发现和探索不同的内容。\n"
		"每当村民成功分享符合条件的资源，共鸣树便会感知到新的灵韵，并将部分灵韵转化为桃气值，作为对分享者的馈赠。</blockquote>"
		
		f"🎁 每次成功分享资源，可获 {MEDIA_UPLOAD_EXTEND_QUANTITY} 点桃气值。\n"
		"重复分享相同资源或发送无效文件，不会重复获得奖励。\n\n"
		
		"<blockquote expandable>🌼 三、采菊寻芳\n"
		"在桃花村，「采菊」是查看其他村民已经分享的视频或文件的专用说法。每一份资源都像藏在桃花林中的一朵菊花，等待有缘的村民前来发现。\n"
		"「采菊」探秘需要消耗桃气值。村民可以根据自己的桃气储量，决定何时采菊，以及探索多少资源。</blockquote>"
		f"🔍 每次采菊，需要消耗 {MEDIA_VIEW_CONSUMPTION_QUANTITY} 点桃气值。\n"
		"当桃气值不足时，将无法继续采菊。\n\n"

		"<blockquote expandable>⏳ 四、岁时流转\n"
		"桃花村遵循着独有的天地运行法则。日月更替，四时流转，村民即使没有进行其他活动，也需要定期消耗桃气值，以维持日常生活所需的能量。</blockquote>"
		f"⏰ 每小时需要消耗 {HOURLY_CONSUMPTION_QUANTITY} 点桃气值。\n\n"
		

		"<blockquote expandable>🌀 五、桃气上限\n"
		"桃花村的天地法则规定，每位村民能够累积的桃气值都有一定上限。桃气上限决定了村民最多能够持有多少桃气值，是规划日常活动与资源获取的重要依据。</blockquote>"
		f"📊 桃气上限：最多累积 {MAX_HP_CAPACITY_QUANTITY} 点桃气值。\n"
		"当桃气值达到上限后，超出上限的部分将不再累加。即使继续触发共鸣或分享资源，也无法使桃气值超过规定的上限。\n\n"
		

		"<blockquote>📜 六、桃花村生存指南</blockquote>\n"
		f"🌸 共鸣生息：每次有效交流，获得 {MESSAGE_REWARD_QUANTITY} 点桃气值。\n"
		f"🌿 灵韵馈赠：每次成功分享资源，获得 {MEDIA_UPLOAD_EXTEND_QUANTITY} 点桃气值。\n"
		f"🌼 采菊寻芳：每次查看资源，消耗 {MEDIA_VIEW_CONSUMPTION_QUANTITY} 点桃气值。\n"
		f"⏳ 岁时流转：每小时消耗 {HOURLY_CONSUMPTION_QUANTITY} 点桃气值。\n"
		f"🌀 桃气上限：最多累积 {MAX_HP_CAPACITY_QUANTITY} 点桃气值。\n\n"

		"<b>🌸 欢迎来到桃花村！在这里，交流能够引动共鸣，分享能够获得灵韵，而探索资源与日常生活都需要消耗桃气值。遵循村庄的天地法则，合理规划桃气值的获取与使用，才能在桃花村中持续探索，发现更多精彩内容。</b>",
		parse_mode="HTML",
		reply_markup=reply_markup,
	)


@dp.message(Command("ban"))
async def cmd_ban(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		return

	args = str(command.args or "").strip()
	parts = args.split(maxsplit=1)
	explicit_user_id = ParseUtils._parse_positive_user_id(parts[0]) if parts else None

	if explicit_user_id is not None:
		target_user_id = explicit_user_id
		reason = parts[1].strip() if len(parts) > 1 else ""
	else:
		replied_user = (
			message.reply_to_message.from_user
			if message.reply_to_message
			else None
		)
		target_user_id = int(replied_user.id) if replied_user else 0
		reason = args

	if target_user_id <= 0 or not reason:
		await message.reply(
			"用法：/ban [用户id] [原因]\n"
			"或回复用户消息：/ban [原因]"
		)
		return
	if target_user_id in ADMIN_USER_IDS:
		await message.reply("❌ 不能封禁管理员")
		return
	if len(reason) > 200:
		await message.reply("❌ 封禁原因不能超过 200 个字符")
		return

	entry, group_ban_error = await _ban_user(
		target_user_id,
		reason,
		int(message.from_user.id),
		target_chats=TARGET_CHATS,
	)

	reply_text = f"✅ 已加入黑名单\n{_format_blacklist_entry(entry)}"
	if group_ban_error:
		reply_text += f"\n\n⚠️ 群组移除失败：{group_ban_error}"
	else:
		reply_text += "\n\n✅ 已从群组移除并禁止重新加入"
	await message.reply(reply_text)

@dp.message(Command("unban"))
async def cmd_unban(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		return

	target_user_id = ParseUtils._parse_positive_user_id(str(command.args or ""))
	if target_user_id is None:
		await message.reply("用法：/unban [用户id]")
		return

	if not await blacklist_store.is_blocked(target_user_id):
		await message.reply(f"ℹ️ 用户不在黑名单中：{target_user_id}")
		return
	group_unban_error = await _unban_user(target_user_id, target_chats=TARGET_CHATS)
	if group_unban_error:
		await message.reply(f"❌ 群组解除封禁失败：{group_unban_error}")
		return

	await blacklist_store.unban(target_user_id)
	await message.reply(
		f"✅ 已从黑名单移除并解除群组封禁：{target_user_id}"
	)


@dp.message(Command("banlist"))
async def cmd_banlist(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		return

	page_text = str(command.args or "").strip()
	page = ParseUtils._parse_positive_user_id(page_text) if page_text else 1
	if page is None:
		await message.reply("用法：/banlist [页码]")
		return

	page_size = 10
	entries, total = await blacklist_store.list_page(page, page_size)
	if total == 0:
		await message.reply("黑名单目前为空")
		return

	total_pages = (total + page_size - 1) // page_size
	if page > total_pages:
		await message.reply(f"❌ 页码超出范围，共 {total_pages} 页")
		return

	lines = [f"🚫 黑名单（第 {page}/{total_pages} 页，共 {total} 人）"]
	for entry in entries:
		expiry_text = (
			FormatUtils.format_timestamp_utc8(entry.expires_at)
			if entry.expires_at > 0
			else "永久"
		)
		lines.append(
			f"{entry.user_id}｜{entry.reason}｜"
			f"{FormatUtils.format_timestamp_utc8(entry.created_at)}｜到期：{expiry_text}"
		)
	await message.reply("\n".join(lines))



@dp.message(F.chat.type == "private", Command("userinfo"))
async def cmd_userinfo(message: Message, command: CommandObject) -> None:
	if not UserManager._is_admin_message(message, ADMIN_USER_IDS):
		await message.reply("❌ 无效指令")
		return

	target_user_id = ParseUtils._parse_positive_user_id(str(command.args or ""))
	if target_user_id is None:
		await message.reply("用法：/userinfo [用户id]")
		return

	now_timestamp = int(app_now().timestamp())
	user_expire = await user_expire_cache.get(target_user_id)
	lines = [
		"👤 用户资料",
		f"用户 ID：{target_user_id}",
		"",
		"🎫 飞行通行证",
	]

	if user_expire is None:
		lines.extend([
			"状态：❌ 无记录",			
		])
	else:
		remaining_seconds = user_expire.expire_timestamp - now_timestamp
		if remaining_seconds > 0:
			remaining_minutes = remaining_seconds // 60
			available_view_count = remaining_minutes // MEDIA_VIEW_CONSUMPTION_MINUTES
			lines.extend([
				"状态：✅ 有效",
				f"剩余时限：{FormatUtils.format_duration(remaining_seconds)}",
				f"目前可请求：{available_view_count} 个资源\n",
				
			])
		else:
			lines.extend([
				"状态：⌛ 已过期",
				f"已过期：{FormatUtils.format_duration(abs(remaining_seconds))}",
			])
		lines.extend([
			f"到期时间：{FormatUtils.format_timestamp_utc8(user_expire.expire_timestamp)}",
			f"资料更新时间：{FormatUtils.format_timestamp_utc8(user_expire.update_timestamp)}",
			(
				f"最近有效发言：{FormatUtils.format_timestamp_utc8(user_expire.group_message_timestamp)}"
				if user_expire.group_message_timestamp > 0
				else "最近有效发言：无记录"
			),
		])

	blacklist_entry = await blacklist_store.get(target_user_id)
	lines.extend(["", "🚫 黑名单"])
	if blacklist_entry is None:
		lines.append("状态：✅ 不在黑名单中")
	else:
		lines.extend([
			"状态：⛔ 已列入黑名单",
			f"封禁原因：{blacklist_entry.reason}",
			f"操作管理员：{blacklist_entry.created_by}",
			f"封禁时间：{FormatUtils.format_timestamp_utc8(blacklist_entry.created_at)}",
			(
				f"到期时间：{FormatUtils.format_timestamp_utc8(blacklist_entry.expires_at)}"
				if blacklist_entry.expires_at > 0
				else "到期时间：永久"
			),
		])

	await message.reply("\n".join(lines))

media_text_sender = MediaTextSender()


@dp.message(F.chat.type == "private", F.text, ~F.text.startswith("/"))
async def on_private_text_message(message: Message) -> None:
	if not message.from_user or message.from_user.is_bot:
		return
	if await blacklist_store.is_blocked(int(message.from_user.id)):
		return
	await fetch_media_from_text(message)


async def fetch_media_from_text(message: Message) -> None:
	if not message.from_user:
		return
	text = message.text or ""
	media_count = sum(len(batch) for batch in media_batches(text))
	if not media_count:
		return
	user_id = int(message.from_user.id)
	user_lock = TAKEOFF_USER_LOCKS.setdefault(user_id, asyncio.Lock())
	async with user_lock:
		user = await user_expire_cache.get(user_id)
		required_minutes = media_count * HOURLY_CONSUMPTION_MINUTES
		now_timestamp = int(app_now().timestamp())
		if user is None or user.expire_timestamp - now_timestamp < required_minutes * 60:
			await message.reply(
				f"❌ 桃气不足：本次请求 {media_count} 个媒体，需要 {media_count} 点桃气。\n\n"
				+ await get_user_status(user_id), parse_mode="HTML",
			)
			return

		class InsufficientPeach(Exception):
			pass

		@asynccontextmanager
		async def delivery_context(count):
			minutes = count * HOURLY_CONSUMPTION_MINUTES
			# Reserve atomically against other debit paths; failed deliveries refund.
			if await user_expire_cache.consume_minutes(user_id, minutes) is None:
				raise InsufficientPeach()
			delivery = MediaDelivery()
			try:
				delivery.caption = (
					f"✅ 成功请求 {count} 个媒体，消耗 {count} 点桃气值。\n\n"
					+ await get_user_status(user_id)
				)
				delivery.parse_mode = "HTML"
				yield delivery
			finally:
				if not delivery.sent:
					await asyncio.shield(user_expire_cache.refund_minutes(user_id, minutes))

		try:
			await media_text_sender.send(
				bot, message.chat.id, text, bkbot=bkbot, delivery_context=delivery_context,
			)
		except InsufficientPeach:
			await message.reply(
				"❌ 剩余桃气不足，已停止后续媒体请求。未发送成功的媒体不会扣款。\n\n"
				+ await get_user_status(user_id), parse_mode="HTML",
			)

# 常见良性 BadRequest：重复编辑同一内容、查询过期、消息已不存在等，静默处理即可
BENIGN_BAD_REQUEST_MARKERS = (
	"message is not modified",
	"query is too old",
	"message can't be deleted",
	"message to delete not found",
	"message not found",
	"message_id_invalid",
)


@dp.errors()
async def on_telegram_error(event: ErrorEvent) -> None:
	"""全局错误兜底：限流提示、良性错误静默，并保证 callback 不悬空（按钮不转圈）。"""
	exception = event.exception
	update = event.update
	callback = update.callback_query if update else None

	if isinstance(exception, TelegramRetryAfter):
		retry_after = int(getattr(exception, "retry_after", 0) or 0)
		print(
			f"[TELEGRAM_RATE_LIMIT] unhandled flood error, "
			f"retry_after={retry_after}s: {exception}",
			flush=True,
		)
		if callback is not None:
			try:
				await callback.answer("⚠️ 操作太频繁，请稍后再试", show_alert=True, cache_time=0)
			except Exception:
				pass
		return

	if isinstance(exception, TelegramBadRequest):
		error_text = str(exception).lower()
		if any(marker in error_text for marker in BENIGN_BAD_REQUEST_MARKERS):
			return

	if isinstance(exception, TelegramNetworkError):
		method = getattr(exception, "method", None)
		print(
			f"[TG_UPDATE_NETWORK_ERROR] bot=@{bot_name} "
			f"method={type(method).__name__} "
			f"chat_id={getattr(method, 'chat_id', None)}: {exception}; "
			"請檢查執行主機連往 api.telegram.org:443 的網路、DNS 與代理設定。",
			flush=True,
		)
	else:
		method = getattr(exception, "method", None)
		print(
			f"[TG_UPDATE_ERROR] bot=@{bot_name} "
			f"method={type(method).__name__} "
			f"chat_id={getattr(method, 'chat_id', None)}: {exception}; ",
			flush=True,
		)


		
	if callback is not None:
		try:
			await callback.answer("❌ 操作失败，请稍后重试", show_alert=True, cache_time=0)
		except Exception:
			pass


def _report_backup_bot_exit(task: asyncio.Task) -> None:
	if task.cancelled():
		return
	exception = task.exception()
	if exception is not None:
		print(
			f"[BACKUP_BOT_ERROR] {type(exception).__name__}: {exception}",
			flush=True,
		)


def _next_daily_maintenance_time(now: datetime) -> datetime:
	next_run = now.replace(
		hour=DAILY_MAINTENANCE_HOUR,
		minute=DAILY_MAINTENANCE_MINUTE,
		second=0,
		microsecond=0,
	)
	if next_run <= now:
		next_run += timedelta(days=1)
	return next_run


async def _cleanup_expired_users() -> None:
	if not SUBSRCIBE_PREVIEW_GROUP_ID:
		print("[DAILY_MAINTENANCE] SUBSRCIBE_PREVIEW_GROUP_ID 未配置，跳过清理", flush=True)
		return
	cutoff = int(app_now().timestamp()) - 24 * 60 * 60
	users = await user_expire_cache.list_users()
	deleted = failed = 0
	for user_id, user in users.items():
		if user.expire_timestamp > cutoff:
			continue
		try:
			member = await _telegram_call_with_retry(
				f"lookup expired member {user_id}",
				lambda: bot.get_chat_member(chat_id=SUBSRCIBE_PREVIEW_GROUP_ID, user_id=user_id),
			)
			current = await user_expire_cache.get(user_id)
			if current is None or current.expire_timestamp > cutoff:
				continue
			if UserManager.is_current_chat_member(member):
				# One call removes the member while allowing them to rejoin.
				removed = await _telegram_call_with_retry(
					f"remove expired member {user_id}",
					lambda: bot.unban_chat_member(
						chat_id=SUBSRCIBE_PREVIEW_GROUP_ID,
						user_id=user_id,
						only_if_banned=False,
					),
				)
				if not removed:
					raise RuntimeError("Telegram did not confirm member removal")
			# Leave existing Telegram bans intact; only delete user_expire data.
			if await user_expire_cache.remove_if_expired(user_id, cutoff):
				deleted += 1
		except Exception as exc:
			failed += 1
			print(f"[DAILY_MAINTENANCE] user {user_id} cleanup failed: {exc}", flush=True)
	print(f"[DAILY_MAINTENANCE] expired users deleted={deleted}, failed={failed}", flush=True)


async def _daily_maintenance_worker() -> None:
	while True:
		now = app_now()
		next_run = _next_daily_maintenance_time(now)
		delay_seconds = max(1.0, (next_run - now).total_seconds())
		print(
			f"ℹ️ [DAILY_MAINTENANCE] next run at {next_run.isoformat()}",
			flush=True,
		)
		await asyncio.sleep(delay_seconds)

		try:
			await _cleanup_expired_users()
		except asyncio.CancelledError:
			raise
		except Exception as exc:
			print(f"[DAILY_MAINTENANCE] unexpected failure: {exc}", flush=True)


async def main() -> None:
	global bot_name
	backup_bot_task = None
	storyboard_userbot_task = None
	maintenance_worker = None
	database_keepalive_task = None
	health_runner: web.AppRunner | None = None
	try:
		health_runner, bind_address = await _start_health_server()
		print(f"HTTP 健康检查服务已启动：{bind_address}", flush=True)

		await _initialize_database()
		if database_stores.backend == "postgresql":
			database_keepalive_task = asyncio.create_task(
				database_keepalive_worker(database_stores),
				name="database_keepalive",
			)
		try:
			me = await _telegram_call_with_retry(
				"main bot get_me", bot.get_me, retry_network_errors=True
			)
		except Exception as e:
			print(f"[TELEGRAM_ERROR] {type(e).__name__}: {e}", flush=True)
			return

		bot_name = str(getattr(me, "username", "") or "")
		print(f"🤖 Bot started as @{bot_name}", flush=True)

		if os.getenv("STORYBOARD_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}:
			if os.getenv("USERBOT_ENABLED", "false").strip().lower() in {"1", "true", "yes", "on"}:
				storyboard_userbot_task = asyncio.create_task(
					_run_storyboard_userbot(), name="taohua_storyboard_userbot",
				)
				storyboard_userbot_task.add_done_callback(_report_storyboard_userbot_exit)
			else:
				print("[STORYBOARD] 未启用：需要配置 USERBOT_ENABLED=true", flush=True)

		await say_hello_to_x_man(bot_name)
		await ControlPanel(SharedConfig.get_all()).check_bot_group_admin_permissions(
			bot=bot,
			bot_name=bot_name,
			groups=(
				("CHAT_PUBLIC_GROUP_ID", CHAT_PUBLIC_GROUP_ID),
				("CHAT_SCHOOL_GROUP_ID", CHAT_SCHOOL_GROUP_ID),
				("SUBSRCIBE_PREVIEW_CHANNEL_ID", SUBSRCIBE_PREVIEW_CHANNEL_ID),
			),
			telegram_call=_telegram_call_with_retry,
		)

		await _telegram_call_with_retry(
			"main bot set_my_commands",
			lambda: bot.set_my_commands(
				[
					BotCommand(command="me", description="查询我的信息"),
					BotCommand(command="rule", description="查看村规"),
					BotCommand(command="home", description="回村")
				],
				scope=BotCommandScopeAllPrivateChats(),
			),
		)

		maintenance_worker = asyncio.create_task(_daily_maintenance_worker())

		if BACKUP_BOT_TOKEN:
			
			from backup_bot import start_backup_bot

			async def update_backup_bot_name(username: str, backup_instance=None) -> None:
				global BACKUP_BOT_NAME
				BACKUP_BOT_NAME = username
				
				await say_hello_to_x_man(username)

			backup_bot_task = asyncio.create_task(
				start_backup_bot(
					on_ready=update_backup_bot_name,
					x_man_bot_id=X_MAN_BOT_ID,
				),
				name="backup_bot",
			)
			backup_bot_task.add_done_callback(_report_backup_bot_exit)
		# try:
		# 	await asyncio.to_thread(
		# 		SharedConfig._download_from_api,
		# 		{"text": "Bot started"},
		# 	)
		# except asyncio.CancelledError:
		# 	raise
		# except Exception as exc:
		# 	print(
		# 		f"[STARTUP_NOTIFICATION_ERROR] {type(exc).__name__}: {exc}",
		# 		flush=True,
		# 	)
		await dp.start_polling(bot, close_bot_session=False)
	except Exception as exception:
		print(f"[STARTUP_ERROR] {type(exception).__name__}: {exception}", flush=True)
	
	finally:
		# 优先关闭 HTTP server，避免其他任务取消较慢时继续占用端口。
		if health_runner is not None:
			await health_runner.cleanup()
			health_runner = None
			print("HTTP 健康检查服务已关闭，监听端口已释放。", flush=True)


		if maintenance_worker is not None:
			maintenance_worker.cancel()
			await asyncio.gather(maintenance_worker, return_exceptions=True)
		# Finish rendering/sending while both Telegram clients are still open.
		if storyboard_integration is not None:
			await storyboard_integration.stop()
		if storyboard_userbot_task is not None:
			storyboard_userbot_task.cancel()
			await asyncio.gather(storyboard_userbot_task, return_exceptions=True)
		if database_keepalive_task is not None:
			database_keepalive_task.cancel()
			await asyncio.gather(database_keepalive_task, return_exceptions=True)
		if backup_bot_task is not None:
			backup_bot_task.cancel()
			await asyncio.gather(backup_bot_task, return_exceptions=True)
		if OPERATIONAL_NOTIFICATION_TASKS:
			pending_notifications = tuple(OPERATIONAL_NOTIFICATION_TASKS)
			for task in pending_notifications:
				task.cancel()
			await asyncio.gather(
				*pending_notifications,
				return_exceptions=True,
			)
		try:
			if database_stores is not None:
				await database_stores.close()
		finally:
			await bot.session.close()
			if bkbot is not None:
				await bkbot.session.close()


if __name__ == "__main__":
	asyncio.run(main())
