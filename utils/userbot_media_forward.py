"""Paced forwarding of incoming private media by the user account."""

import asyncio
import logging

from telethon.errors import FloodWaitError


logger = logging.getLogger(__name__)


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
