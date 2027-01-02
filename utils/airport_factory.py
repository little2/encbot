"""Keep one media item's factory requests alive until the batch retry."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass, field


def factory_targets(preferred_id, primary_id, terminal_channels):
    """Keep configured order and the channels that can identify each private account."""
    targets = {}
    if preferred_id > 0:
        targets[preferred_id] = []
    if not isinstance(terminal_channels, dict):
        if primary_id > 0:
            targets.setdefault(primary_id, [])
        return targets
    for channel in terminal_channels.values():
        if not isinstance(channel, dict):
            continue
        name = str(channel.get("admin_bot") or "").strip().removeprefix("@").lower()
        if re.fullmatch(r"[0-9]+", name):
            target = int(name)
            if target > 0 and target not in (preferred_id, primary_id):
                targets.setdefault(target, [])
        elif re.fullmatch(r"[a-z][a-z0-9_]*", name):
            channels = targets.setdefault(name, [])
            chat_id = channel.get("chat_id")
            if chat_id and chat_id not in channels:
                channels.append(chat_id)
    if primary_id > 0:
        targets.setdefault(primary_id, [])
    return targets


async def resolve_factory_id(username, channel_ids, userbot, lookup_bots):
    """Resolve bot or user accounts to the numeric ID used by incoming messages."""
    last_error = None
    if userbot is not None and userbot.user_id:
        try:
            peer = await userbot.client.get_entity(f"@{username}")
            peer_id = await userbot.client.get_peer_id(peer)
            if peer_id > 0:
                return peer_id
        except Exception as exc:
            last_error = exc
    for channel_id in channel_ids:
        for lookup_bot in lookup_bots:
            if lookup_bot is None:
                continue
            try:
                admins = await lookup_bot.get_chat_administrators(chat_id=channel_id)
            except Exception as exc:
                last_error = exc
                continue
            for admin in admins:
                if (admin.user.username or "").lower() == username:
                    return admin.user.id
    raise ValueError(f"無法取得製造廠 @{username} 的私人帳號 ID") from last_error


@dataclass(eq=False)
class FactoryRecovery:
    needs_retry: bool = False
    retrying: bool = False
    late_file_id: str | None = None
    backup_job: dict | None = None
    checked_locations: set[tuple[int, int]] = field(default_factory=set)
    waiter: asyncio.Future | None = None
    _requests: list = field(default_factory=list)
    _renewal: asyncio.Task | None = None
    _stop: asyncio.Event = field(default_factory=asyncio.Event)

    def hold_backup(self, store, job, locations):
        self.backup_job = job
        self.checked_locations.update(locations)
        # A ten-item batch can outlast the backup worker's 300-second lease.
        async def renew():
            while not self._stop.is_set():
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=120)
                except TimeoutError:
                    try:
                        if not await store.renew_factory_retry(job):
                            return
                    except Exception as exc:
                        print(f"[TAKEOFF] 補取工作續期失敗 ({type(exc).__name__})", flush=True)

        self._renewal = asyncio.create_task(renew())

    async def stop_renewal(self):
        if self._renewal is not None:
            self._stop.set()
            await self._renewal
            self._renewal = None

    def watch(self, active_bot, sender_id, message_id, uid):
        if message_id is None:
            return
        # Telegram message IDs are only unique within a conversation.
        requests = getattr(active_bot, "_airport_late_requests", None)
        if requests is None:
            requests = active_bot._airport_late_requests = {}
        key = (sender_id, message_id, uid)
        requests[key] = self
        self._requests.append((requests, key))

    @staticmethod
    def pending_request(active_bot, message):
        requests = getattr(active_bot, "_airport_late_requests", None)
        if not requests or not message.from_user or not message.reply_to_message:
            return None
        original = message.reply_to_message
        uid = str(original.text or original.caption or "").strip()
        key = (message.from_user.id, original.message_id, uid)
        return requests.get(key)

    @classmethod
    def capture(cls, active_bot, message, extract_file_id):
        item = cls.pending_request(active_bot, message)
        if item is None:
            return None
        original = message.reply_to_message
        uid = str(original.text or original.caption or "").strip()
        file_id = extract_file_id(message, uid)
        if file_id and file_id != "na" and not item.late_file_id:
            item.late_file_id = file_id
            if item.waiter is not None and not item.waiter.done():
                item.waiter.set_result(file_id)
        return item

    def close(self):
        self.waiter = None
        for requests, key in self._requests:
            if requests.get(key) is self:
                del requests[key]
        self._requests.clear()
