"""Prepare replacement references without sending album members to the recipient."""

import asyncio
import re


class AlbumRecovery:
    def __init__(self):
        self.prepared = {}
        self.retries = []
        self._store = None
        self._keys = {}
        self._renewal = None
        self._stop = asyncio.Event()

    async def rejected_items(self, group, error, runway, bad_request, invalid_reference, logs):
        # Telegram's message number refers to the current (possibly reduced) group.
        match = re.search(r"\bmessage\s*#(\d+)\b", str(getattr(error, "message", error)), re.I)
        position = int(match.group(1)) if match else 0
        rejected = set()
        if 1 <= position <= len(group):
            rejected.add(group[position - 1]["_item_index"])
        unknown = set()
        for item in group:
            index = item["_item_index"]
            if index in rejected or (rejected and index in self.prepared):
                continue
            # getFile is only a diagnostic. A size limit or network error does
            # not mean Telegram cannot reuse the file in a media group.
            try:
                await runway.get_file(item["file_id"])
            except bad_request as exc:
                if invalid_reference(exc):
                    rejected.add(index)
                    await logs[index].add("跑道查詢相簿檔案遭拒", exc)
                else:
                    unknown.add(index)
            except Exception:
                unknown.add(index)
        # Some servers omit the position. Only recover uncertain references if
        # no specific culprit could be identified; each is replaced at most once.
        return rejected or unknown or {item["_item_index"] for item in group}

    def hold(self, store, index, key):
        self._keys[index] = key
        self._store = store
        if self._renewal is None:
            self._renewal = asyncio.create_task(self._renew())

    async def _renew(self):
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=120)
            except TimeoutError:
                try:
                    await self._store.update_album_deliveries(list(self._keys.values()), "album", "album")
                except Exception as exc:
                    print(f"[TAKEOFF] 相簿送達工作續期失敗 ({type(exc).__name__})", flush=True)

    async def claim(self, group):
        keys = {item["_item_index"]: self._keys[item["_item_index"]] for item in group
                if item["_item_index"] in self._keys}
        if not keys:
            return set()
        claimed = await self._store.update_album_deliveries(list(keys.values()), "album", "sending")
        return {index for index, key in keys.items() if key not in claimed}

    async def restore(self, group):
        keys = [self._keys[item["_item_index"]] for item in group if item["_item_index"] in self._keys]
        if keys:
            await self._store.update_album_deliveries(keys, "sending", "album")

    async def close(self):
        if self._renewal is not None:
            self._stop.set()
            await self._renewal
            # Unconfirmed backup receipts can still be handled by the worker.
            await self._store.update_album_deliveries(list(self._keys.values()), "album", "waiting")
