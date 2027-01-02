"""Paced forwarding of incoming private media by the user account."""

import asyncio
import logging

from telethon.errors import ChannelPrivateError, ChatForwardsRestrictedError, FloodWaitError


logger = logging.getLogger(__name__)


async def reply_with_stored_media(event, file_unique_id, userbot, store, tower_id, tower_username):
    """Look up a private request in this account's backups and deliver one copy."""
    destination = event.input_chat or event.sender_id
    request_message_id = getattr(event, "id", None)
    if request_message_id is None:
        request_message_id = getattr(getattr(event, "message", None), "id", None)
    failed_copy = False
    try:
        locations = await store.get_backup_locations(file_unique_id, userbot.user_id)
        for chat_id, message_id in locations:
            try:
                await userbot.forward_stored_message(
                    chat_id, message_id, destination, require_media=True,
                    source_username=tower_username if chat_id == tower_id else None,
                    reply_to_message_id=request_message_id,
                )
                return
            except FileNotFoundError:
                continue
            except (ValueError, ChannelPrivateError, ChatForwardsRestrictedError):
                logger.warning("Cannot forward stored media from chat=%s message=%s",
                               chat_id, message_id, exc_info=True)
                failed_copy = True
    except Exception:
        logger.exception("Userbot media request failed for %s", file_unique_id)
        failed_copy = True
    await event.reply("暫時無法取得媒體，請稍後再試" if failed_copy else "不存在")


class PrivateMediaForwardQueue:
    def __init__(self, client, destination="", interval=3.0):
        self.client = client
        self.destination = destination.strip() if isinstance(destination, str) else ""
        self.interval = interval
        self.queue = asyncio.Queue()
        self._destination_peer = None

    def enqueue(self, event):
        if not self.destination:
            return
        message = event.message
        if (not event.is_private or event.chat_id is None
                or message.media is None or getattr(message, "out", False)):
            return
        self.queue.put_nowait((event.chat_id, event.id, event.input_chat or event.chat_id))

    async def run(self):
        if not self.destination:
            return
        while True:
            chat_id, message_id, source_peer = await self.queue.get()
            try:
                while True:
                    try:
                        if self._destination_peer is None:
                            self._destination_peer = await self.client.get_input_entity(self.destination)
                        # A bot may reply with media. Never forward its replies back to it.
                        if chat_id == getattr(self._destination_peer, "user_id", None):
                            break
                        await self.client.forward_messages(
                            entity=self._destination_peer,
                            messages=message_id,
                            from_peer=source_peer,
                        )
                        break
                    except FloodWaitError as exc:
                        await asyncio.sleep(max(self.interval, exc.seconds))
            except Exception:
                logger.exception("Userbot media forwarding failed (chat=%s, message=%s, destination=%s)",
                                 chat_id, message_id, self.destination)
            finally:
                self.queue.task_done()
            await asyncio.sleep(self.interval)
