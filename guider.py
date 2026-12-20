"""简单的文字、媒体回复机器人。

设置 GUIDER_BOT_TOKEN 和 DATABASE_URL 后运行：python guider.py。
默认使用轮询；设置 BOT_MODE=webhook、WEBHOOK_HOST 和 WEBHOOK_PATH
以在 Render 使用 webhook。Webhook 请求不进行密钥验证。
WEBHOOK_HOST 为公网 HTTPS 来源地址，WEBHOOK_PATH 只能包含字母、数字、
下划线、连字符和斜线。PORT 默认 8080，监听地址 GUIDER_WEBHOOK_HOST
默认 0.0.0.0；GET / 可用于 Render 健康检查。
黑名单及上传批次存储通过 aiogram 的依赖注入提供给消息处理函数。
消息会查询已有的 user_blacklist 表，媒体消息还会查询 user_info、batch 表。
建立跑道机器人时新增或更新 users、managed_bots；资料表由 main_airport.py 启动时建立。
"""

import asyncio
import logging
import os
from pathlib import Path
import re
import signal
import secrets
import string
import time

from aiogram.enums import ChatAction
from aiogram.exceptions import (
    TelegramAPIError, TelegramForbiddenError, TelegramNotFound,
    TelegramUnauthorizedError,
)
from aiogram.utils.token import TokenValidationError
import asyncpg
from aiohttp import web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import (
    BotCommand, BotCommandScopeAllPrivateChats, Message,
    KeyboardButton, KeyboardButtonRequestManagedBot, ReplyKeyboardMarkup,
    InlineKeyboardButton, InlineKeyboardMarkup,
)
from aiogram.types import (
    FSInputFile,
    InputProfilePhotoStatic,
)

from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from dotenv import load_dotenv
from yarl import URL

if __name__ == "__main__":
    load_dotenv(dotenv_path=Path(__file__).resolve().parent / ".env", override=True)

from shared_config import SharedConfig
from utils.airport_async_stores import BatchStore, batch_store_from_pool
from utils.async_stores import BlacklistStore, blacklist_store_from_pool

SharedConfig.load(True)

dp = Dispatcher()


def webhook_settings() -> tuple[str, str, str, int] | None:
    mode = os.getenv("BOT_MODE", "").strip().lower()
    if mode and mode not in ("polling", "webhook"):
        raise ValueError("BOT_MODE 必须是 polling 或 webhook")
    if mode == "polling":
        return None

    public_host = os.getenv("WEBHOOK_HOST", "").strip()
    webhook_path = os.getenv("WEBHOOK_PATH", "").strip()
    if not (public_host or webhook_path or mode == "webhook"):
        return None
    if not public_host or not webhook_path:
        raise ValueError("webhook 模式必须设置 WEBHOOK_HOST 和 WEBHOOK_PATH")
    try:
        host_url = URL(public_host)
        if (
            host_url.scheme != "https" or not host_url.host
            or host_url.user is not None or host_url.password is not None
            or host_url.path not in ("", "/") or host_url.query_string or host_url.fragment
        ):
            raise ValueError
    except ValueError as exc:
        raise ValueError("WEBHOOK_HOST 必须是无路径、凭据、查询参数或片段的 HTTPS 地址") from exc
    if not re.fullmatch(r"/[A-Za-z0-9_/-]*", webhook_path) or "//" in webhook_path:
        raise ValueError("WEBHOOK_PATH 必须以 / 开头，且只能包含字母、数字、下划线、连字符和斜线")
    host = os.getenv("GUIDER_WEBHOOK_HOST", "0.0.0.0").strip()
    if not host:
        raise ValueError("GUIDER_WEBHOOK_HOST 不能为空")
    try:
        port = int(os.getenv("PORT", "8080"))
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError as exc:
        raise ValueError("PORT 必须是 1–65535 的整数") from exc
    return public_host.rstrip("/") + webhook_path, webhook_path, host, port


def webhook_app(
    bot: Bot, path: str,
    blacklist_store: BlacklistStore, batch_store: BatchStore,
    database_pool: asyncpg.Pool,
) -> web.Application:
    app = web.Application()

    async def health(request: web.Request) -> web.Response:
        return web.Response(text="OK")

    app.router.add_get("/", health)
    handler = SimpleRequestHandler(
        dispatcher=dp, bot=bot, handle_in_background=False,
        blacklist_store=blacklist_store, batch_store=batch_store,
        database_pool=database_pool,
    )
    handler.register(app, path=path)
    setup_application(app, dp, bot=bot, blacklist_store=blacklist_store, batch_store=batch_store,
                      database_pool=database_pool)
    return app


async def run_webhook(
    bot: Bot, settings: tuple[str, str, str, int],
    blacklist_store: BlacklistStore, batch_store: BatchStore,
    database_pool: asyncpg.Pool,
) -> None:
    url, path, host, port = settings
    runner = web.AppRunner(webhook_app(bot, path, blacklist_store, batch_store, database_pool))
    loop = asyncio.get_running_loop()
    stopped = asyncio.Event()
    loop.add_signal_handler(signal.SIGTERM, stopped.set)
    try:
        await runner.setup()
        await web.TCPSite(runner, host=host, port=port).start()
        registered = await bot.set_webhook(
            url=url, allowed_updates=dp.resolve_used_update_types(),
            drop_pending_updates=False,
        )
        if not registered:
            raise RuntimeError("Telegram 未确认 webhook 注册")
        logging.info("Webhook 服务已启动")
        await stopped.wait()
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        await runner.cleanup()


@dp.message(F.photo | F.video | F.document | F.audio | F.voice | F.animation | F.sticker | F.video_note)
async def on_media(
    message: Message, blacklist_store: BlacklistStore, batch_store: BatchStore,
    database_pool: asyncpg.Pool, bot: Bot,
) -> None:
    if not message.from_user:
        logging.warning("文字消息没有发送者，无法检查黑名单")
        return
    if await blacklist_store.is_blocked(message.from_user.id):
        return

    # if not await require_channel_subscription(message, bot, retry_instruction="关注后请重新发送媒体。"):
    #     return


    user_id = message.from_user.id
    group_id = await database_pool.fetchval(
        "SELECT group_id FROM users WHERE user_id = $1", user_id,
    )
    # 0 是尚未分组的默认值，也需要补齐分组。
    if group_id is None or group_id == 0:
        upload_count = await batch_store.count_by_uploader(user_id)
        group_id = 36 if upload_count >= 50 else 26
        now = int(time.time())
        group_id = await database_pool.fetchval("""
            INSERT INTO users (user_id, group_id, created_at, updated_at)
            VALUES ($1, $2, $3, $3)
            ON CONFLICT (user_id) DO UPDATE SET
                group_id = CASE WHEN users.group_id IS NULL OR users.group_id = 0
                    THEN EXCLUDED.group_id ELSE users.group_id END,
                updated_at = EXCLUDED.updated_at
            RETURNING group_id
        """, user_id, group_id, now)

    tower_info = await database_pool.fetchrow("""
        SELECT bot_id,bot_username,bot_token FROM managed_bots
        WHERE bot_group_id = $1 AND bot_status = 'used'
        ORDER BY created_at ASC, bot_id ASC
        LIMIT 1
    """, group_id)

    is_tower_available = True

    if not tower_info:
        is_tower_available = False
    else:

        if not tower_info['bot_token']:
            is_tower_available = False
            print("塔台机器人配置不完整，请联系服务站 @ztTowerServiceBOT。",flush=True)
        else:
            tower_bot = None
            try:
                async with Bot(token=tower_info['bot_token']) as tower_bot:
                    tower_user = await tower_bot.get_me(request_timeout=10)
                    if not tower_user.is_bot or not tower_user.username:
                        print("塔台机器人资料异常，请联系服务站 @ztTowerServiceBOT。", flush=True)
                        is_tower_available = False

                    
            except (TokenValidationError, TelegramUnauthorizedError, TelegramForbiddenError, TelegramNotFound) as exc:
                logging.warning(f"塔台机器人{tower_info['bot_username']}验证失败：%s", type(exc).__name__)
                await database_pool.execute("""
                    UPDATE managed_bots SET bot_status = 'ban', updated_at = $1
                    WHERE bot_id = $2 AND bot_token = $3 AND bot_status = 'used'
                """, int(time.time()), tower_info['bot_id'], tower_info['bot_token'])
                is_tower_available = False
            except (TelegramAPIError, asyncio.TimeoutError) as exc:
                logging.warning(f"暂时无法验证塔台机器人{tower_info['bot_username']}：%s", type(exc).__name__)
                await message.reply("暂时无法验证塔台状态，请稍后重新发送媒体。")
                return
            except Exception as exc:
                logging.error(f"验证塔台机器人{tower_info['bot_username']}时发生未知错误：%s", type(exc).__name__)
                is_tower_available = False

            if tower_bot is None:
                is_tower_available = False
            else:
                try:
                    
                    await tower_bot.send_chat_action(
                        chat_id=f"{user_id}",
                        action=ChatAction.TYPING
                    )

                    await tower_bot.send_message(
                        chat_id=f"{user_id}",
                        text="塔台机器人已准备就绪。"
                    )
                except Exception as exc:
                    logging.error(f"{tower_info['bot_username']}发送打字状态时发生未知错误：%s", type(exc).__name__)
                    is_tower_available = False




    if not is_tower_available:
        notify_text = (
            "📢 机场广播\n\n"
            "塔台已炸毁（电报官方封禁），请等待善心人捐号后重建。😭\n\n"
            "每次封禁都意味着损失一个善心旅客捐献的账号。"
            "曾捐献账号的旅客可获得专属「专机」，不受公共塔台停运影响。\n\n"
            "诚盼各位旅客协助捐献账号协助重建塔台，"
            "有意者请联系 @ztTowerServiceBOT。"

        )
        await message.reply(notify_text)
        return

    # guider.py, table : server / chatgroup

    # [26]101.日光機場頻道 : zttatai5bot 9096564398 => zttower22bot (9041770820) 
    # [36]104.黃金機場 : di5k31bot 8921915102 ==> @zttower14bot ( 8842350008 ) ==> zttatai325bot ( 9047534558 )
    # [35]109.夜間機場 : zttower14bot 8842350008. ==> ztrunway2bot ( 9039040482 ) ==> luzai30303bot ( 8803459056 )

    text = (
        "📢 各位旅客请注意：\n\n"
        "⚠️ 鉴于近期战事频繁，为确保飞行安全，请各位旅客改由指定塔台进行起飞作业。✈️\n\n"
        "🔒 为避免塔台位置及相关设施遭受攻击，请勿对外泄露、传播或讨论任何塔台相关信息。\n\n"
        "🛡️ 感谢各位旅客的理解与配合，祝您飞行平安！\n\n"
        f"🗼 @{tower_user.username}"
    )
    await message.reply(text, protect_content=True)


@dp.message(Command("service"))
async def on_service(message: Message, blacklist_store: BlacklistStore) -> None:
    if not message.from_user:
        return
    if await blacklist_store.is_blocked(message.from_user.id):
        return
    await message.reply("服务站: @ztTowerServiceBOT")



async def require_channel_subscription(
    message: Message, bot: Bot, *, retry_instruction: str = "关注后请重新发送 /newbot。",
) -> bool:
    if not message.from_user:
        return False
    try:
        member = await bot.get_chat_member(
            chat_id=-1004416276422, user_id=message.from_user.id,
        )
    except TelegramAPIError as exc:
        logging.warning("频道关注检查失败：%s", type(exc).__name__)
        await message.reply("暂时无法检查频道关注状态，请稍后再试或联系服务站。")
        return False
    if member.status in {"member", "administrator", "creator"} or (
        member.status == "restricted" and member.is_member
    ):
        return True
    await message.reply(
        f"请先关注频道，再使用本服务。{retry_instruction}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="📢 关注频道", url="https://t.me/+OIGMLJeWcpg4Mjll"),
        ]]),
    )
    return False


@dp.message(Command("newbot"), F.chat.type == "private")
@dp.message(Command("start", magic=F.args == "newbot"), F.chat.type == "private")
async def on_newbot(
    message: Message, bot: Bot, blacklist_store: BlacklistStore,
    database_pool: asyncpg.Pool,
) -> None:
    if not message.from_user:
        return
    if await blacklist_store.is_blocked(message.from_user.id):
        return


    existing_bot_username = await database_pool.fetchval(
        "SELECT bot_username FROM managed_bots WHERE user_id = $1 AND bot_status = 'used' "
        "ORDER BY created_at ASC, bot_id ASC LIMIT 1",
        message.from_user.id,
    )
    if existing_bot_username:
        main_bot = await bot.get_me()
        await message.reply(
            "你已有专属机器人",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(
                    text="🛫 申请入群",
                    url=f"https://t.me/{main_bot.username}?start=request",
                ),
            ]]),
        )
        return

    if not (await bot.get_me()).can_manage_bots:
        await message.reply("机器人建立服务暂未开启，请联系服务站。")
        await bot.set_my_settings(
            can_manage_bots=True
        )
        return

    # 取一个五位数的随机数，再加上用户的末一码，组成六位数的数字

    bot_number = (secrets.randbelow(90000) + 10000) * 10 + message.from_user.id % 10

    # 随机三个小写英文字母
    bot_title_header = "".join(secrets.choice(string.ascii_lowercase) for _ in range(3))

    keyboard = ReplyKeyboardMarkup(
        keyboard=[[
            KeyboardButton(
                text="🤖 设置跑道机器人",
                request_managed_bot=KeyboardButtonRequestManagedBot(
                    request_id=secrets.randbelow(2**31 - 1) + 1,
                    suggested_name="跑道",
                    suggested_username=f"{bot_title_header}{bot_number}Bot",
                ),
            )
        ]],
        resize_keyboard=True,
        one_time_keyboard=True,
    )

    reply_text = (
        "🤖 请点击下方按钮，按照 Telegram 的提示设置跑道机器人。\n\n"
        "设置时可以直接使用默认选项，只需点击「创建（Create）」即可。\n\n"
        "完成后，我会发送跑道启用链接给你！\n\n"
        "🎈 需要更新到最新版的 telegram 客户端才能顺利创建跑道机器人。"
    )

    await message.reply(
        reply_text,
        reply_markup=keyboard,
    )



async def save_managed_bot(
    database_pool: asyncpg.Pool, *, owner_id: int, bot_id: int,
    token: str, username: str,
) -> None:
    now = int(time.time())
    async with database_pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("""
                INSERT INTO users (user_id, created_at, updated_at)
                VALUES ($1, $2, $2)
                ON CONFLICT (user_id) DO UPDATE SET updated_at = EXCLUDED.updated_at
            """, owner_id, now)
            await conn.execute("""
                INSERT INTO managed_bots (
                    bot_id, user_id, bot_token, bot_username, bot_status,
                    bot_category, created_at, updated_at, bot_group_id
                ) VALUES ($1, $2, $3, $4, 'used', 'runway', $5, $5, $6)
                ON CONFLICT (bot_id) DO UPDATE SET
                    user_id = EXCLUDED.user_id,
                    bot_token = EXCLUDED.bot_token,
                    bot_username = EXCLUDED.bot_username,
                    bot_status = EXCLUDED.bot_status,
                    bot_category = EXCLUDED.bot_category,
                    bot_group_id = EXCLUDED.bot_group_id,
                    updated_at = EXCLUDED.updated_at
            """, bot_id, owner_id, token, username, now, owner_id % 10)


@dp.message(F.managed_bot_created, F.chat.type == "private")
async def on_managed_bot_created(
    message: Message, bot: Bot, blacklist_store: BlacklistStore,
    database_pool: asyncpg.Pool,
) -> None:
    # 只处理建立按钮生成的服务消息，Token/所有者更新不会触发启用通知。
    if not message.from_user or not message.managed_bot_created:
        return
    if message.from_user.id != message.chat.id:
        return
    owner_id = message.from_user.id
    if await blacklist_store.is_blocked(owner_id):
        return


    bot_id = message.managed_bot_created.bot_user.id
    token = await bot.get_managed_bot_token(user_id=bot_id)
    async with Bot(token=token) as child_bot:
        me = await child_bot.get_me()



        description = (
            "这是机场的跑道机器人。当您通过塔台申请起飞时，塔台会指派您的「班机」到这里起飞。\n\n"
            "请注意：本机器人仅负责班机起飞，不会回应其他指令或请求。"
        )

        # 设置长描述
        await child_bot.set_my_description(
            description=description
        )

        # 设置个人简介
        await child_bot.set_my_short_description(
            short_description=description
        )

        await child_bot.set_my_name(
            name="跑道"
        )

        await child_bot.set_my_profile_photo(
            photo=InputProfilePhotoStatic(
                photo=FSInputFile("runway_avatar.jpg")
            )
        )



    if me.id != bot_id or not me.username:
        logging.warning("Managed Bot 身份验证失败：bot_id=%s", bot_id)
        return

    await save_managed_bot(
        database_pool, owner_id=owner_id, bot_id=bot_id,
        token=token, username=me.username,
    )

    keyboard = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(
            text="🚀 启用我的机器人",
            url=f"https://t.me/{me.username}?start=activate",
        )
    ]])

    try:
        await bot.send_message(
            chat_id=owner_id,
            text=(
                "✅ 你的跑道机器人已准备好！\n\n"
                f"🤖 名称：{me.first_name}\n"
                f"👤 用户名：@{me.username}\n"
                f"🆔 Bot ID：{bot_id}\n\n"
                "请点击下方按钮设置你的专属跑道，设置完成后，在你的机器人内点击「开始 / START」。"
                "完成后，它就可以向你发送消息。\n"
                "机器人不会自动回复，无需在其中等待回应。"
            ),
            reply_markup=keyboard,
        )
    except TelegramForbiddenError:
        logging.warning("申请人无法接收启用通知：bot_id=%s", bot_id)


@dp.message(F.text)
async def on_text(message: Message, blacklist_store: BlacklistStore) -> None:
    if not message.from_user:
        logging.warning("文字消息没有发送者，无法检查黑名单")
        return
    if await blacklist_store.is_blocked(message.from_user.id):
        return




    text = '''
📢 各位旅客请注意：

✈️ 您的起飞机场信息尚未解锁。请先提供一份资源，即可获取起飞机场的相关情报。🔓

💺 感谢您的理解与配合，祝您旅途愉快！🌤️
'''
    await message.reply(
        text,
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="📢 关注频道", url="https://t.me/+OIGMLJeWcpg4Mjll"),
        ]]),
    )


async def main() -> None:
    token = os.getenv("GUIDER_BOT_TOKEN", SharedConfig.get("my_bot_token")).strip()
    database_url = os.getenv("DATABASE_URL", "").strip()
    if not token:
        raise RuntimeError("请设置 GUIDER_BOT_TOKEN")
    if not database_url:
        raise RuntimeError("请设置 DATABASE_URL")
    settings = webhook_settings()

    bot = Bot(token=token)
    try:

        await bot.set_my_commands(
			[
				BotCommand(command="start", description="获取塔台"),
				BotCommand(command="service", description="连络地勤大叔"),
				BotCommand(command="newbot", description="建立专属机器人"),
			],
			scope=BotCommandScopeAllPrivateChats(),
		)


        db = await asyncpg.create_pool(dsn=database_url, min_size=1, max_size=5)
        try:
            await db.fetchval("SELECT 1")
            logging.info("PostgreSQL 已连接，机器人开始运行")
            blacklist_store = blacklist_store_from_pool(db)
            batch_store = batch_store_from_pool(db)

            if settings:
                await run_webhook(bot, settings, blacklist_store, batch_store, db)
            else:
                await bot.delete_webhook(drop_pending_updates=False)
                await dp.start_polling(
                    bot, blacklist_store=blacklist_store, batch_store=batch_store,
                    database_pool=db,
                    close_bot_session=False,
                )
        finally:
            await db.close()
    finally:
        await bot.session.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
