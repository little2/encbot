"""Async airport stores sharing the database lifecycle from ``async_stores``.

``main_airport.py`` initializes this bundle once at startup. The airport's six
tables share one SQLite/PostgreSQL contract and one database lifecycle.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import secrets
import time
from typing import Protocol, runtime_checkable
from asyncpg import Pool

from utils.async_stores import DatabaseStores, _BorrowedPostgresDatabase, create_stores
from utils.invite_link_utils import SharedInviteLink


@runtime_checkable
class BatchStore(Protocol):
    async def upsert_channel_location(
        self, batch_id: str, channel_chat_id: int, channel_message_id: int,
        batch_content: str = "", tag: str = "", uploader_user_id: int = 0,
        no_forward: bool = False, if_spoiler: bool = False,
        anonymous: bool = True, flash_seconds: int = 0,
        valid_until: str = "99991231235959",
    ) -> None: ...
    async def update_discussion_location(
        self, channel_chat_id: int, channel_message_id: int,
        discussion_chat_id: int, discussion_message_id: int,
    ) -> bool: ...
    async def get(self, batch_id: str) -> dict | None: ...
    async def count_by_uploader(self, uploader_user_id: int) -> int: ...
    async def get_discussion_location(
        self, channel_chat_id: int, channel_message_id: int,
    ) -> tuple[int | None, int | None] | None: ...


@runtime_checkable
class BatchViewStore(Protocol):
    async def record(self, batch_id: str, user_id: int) -> bool: ...
    async def get_hot_batches(
        self, days: int = 7, limit: int = 10,
    ) -> list[tuple[str, str, int]]: ...


@runtime_checkable
class ReceivedMediaStore(Protocol):
    async def save_submission(self, batch_id: str, state: dict) -> None: ...
    async def get_submission(self, batch_id: str) -> dict | None: ...
    async def count_accepted_batch(self, batch_id: str) -> int: ...
    async def update_storage_location(self, media_type: str, media_id: int,
                                      chat_id: int, message_id: int) -> int: ...
    async def update_storage_location_by_file_id(
        self, file_id: str, chat_id: int, message_id: int,
    ) -> int: ...
    async def update_storage_location_by_file_unique_id(
        self, file_unique_id: str, chat_id: int, message_id: int,
    ) -> int: ...
    async def get_by_media_identity(
        self, media_type: str, media_id: int,
    ) -> list[dict]: ...
    async def get_by_file_id(self, file_id: str) -> list[dict]: ...
    async def get_by_file_unique_id(self, file_unique_id: str) -> list[dict]: ...
    async def update_media_identity(self, file_unique_id: str, metadata: dict) -> None: ...
    async def cleanup_stale_pending(self) -> int: ...
    async def claim(
        self, file_unique_id: str, file_id: str, file_type: str, user_id: int,
        source_chat_id: int, source_message_id: int,
    ) -> bool: ...
    async def is_accepted(self, file_unique_id: str) -> bool: ...
    async def claim_batch(
        self, items: list[dict], user_id: int, batch_id: str, *,
        backup_route: tuple[int, int] | None = None,
    ) -> list[str]: ...
    async def reserve_backup(self, tower_id: int, userbot_id: int, item: dict | None = None,
                             *, prefer_user_deliveries: bool = True) -> dict | None: ...
    async def begin_backup_send(self, job: dict) -> bool: ...
    async def defer_factory_retry(self, job: dict) -> bool: ...
    async def renew_factory_retry(self, job: dict) -> bool: ...
    async def next_delivery(self, tower_id: int, userbot_id: int) -> dict | None: ...
    async def claim_delivery(self, key: str) -> bool: ...
    async def update_album_deliveries(self, keys: list[str], expected: str, target: str) -> set[str]: ...
    async def settle_delivery(self, key: str, outcome: str, expected: str) -> bool: ...
    async def append_recovery_attempt(self, step: str, *, delivery_id: str | None = None,
                                      receipt_tag: str | None = None) -> None: ...
    async def record_recovery_progress(self, key: str, chat_id: int, message_id: int,
                                       total_items: int, outcome: str = "pending") -> None: ...
    async def get_recovery_progress(self, key: str) -> dict | None: ...
    async def complete_backup(self, job: dict, chat_id: int, message_id: int) -> None: ...
    async def find_backup_receipt(self, tower_id: int, userbot_id: int, caption: str, sticker_uid: str) -> dict | None: ...
    async def release_rejected_backup(self, job: dict) -> bool: ...
    async def get_backup_receipt(self, tag: str) -> tuple[int, int] | None: ...
    async def save_backup_file(self, tag: str, file_id: str) -> None: ...
    async def get_backup_locations(self, file_unique_id: str, userbot_id: int) -> list[tuple[int, int]]: ...
    async def release_pending(
        self, file_unique_id: str, source_chat_id: int, source_message_id: int,
    ) -> bool: ...
    async def release_pending_many(self, file_unique_ids: list[str]) -> int: ...
    async def release_pending_batch(self, batch_id: str) -> int: ...
    async def accept_batch(self, file_unique_ids: list[str], batch_id: str) -> int: ...
    async def update_thumbnail(
        self, file_unique_id: str, batch_id: str,
        thumb_file_id: str = "", thumb_file_unique_id: str = "",
    ) -> bool: ...
    async def get_batch_ids(self, file_unique_ids: list[str]) -> dict[str, str | None]: ...
    async def get_media_by_batch_id(self, batch_id: str) -> list[dict[str, str | int]]: ...


@runtime_checkable
class SharedInviteLinkStore(Protocol):
    async def get(self, link_key: str) -> SharedInviteLink | None: ...
    async def save(
        self, link_key: str, chat_id: int, invite_link: str, name: str,
        created_at: int | None = None,
    ) -> SharedInviteLink: ...
    async def mark_validated(self, link_key: str) -> None: ...
    async def set_chat_id(self, link_key: str, chat_id: int) -> SharedInviteLink: ...
    async def delete(self, link_key: str) -> bool: ...


def _placeholders(start: int, count: int) -> str:
    return ", ".join(f"${index}" for index in range(start, start + count))


def _batch(row) -> dict | None:
    if row is None:
        return None
    return {
        "batch_id": str(row["batch_id"]),
        "channel_chat_id": int(row["channel_chat_id"]),
        "channel_message_id": int(row["channel_message_id"]),
        "discussion_chat_id": int(row["discussion_chat_id"]) if row["discussion_chat_id"] is not None else None,
        "discussion_message_id": int(row["discussion_message_id"]) if row["discussion_message_id"] is not None else None,
        "batch_content": str(row["batch_content"] or ""),
        "tag": str(row["tag"] or ""),
        "uploader_user_id": int(row["uploader_user_id"]),
        "no_forward": bool(row["no_forward"]),
        "if_spoiler": bool(row["if_spoiler"]),
        "anonymous": bool(row["anonymous"]),
        "flash_seconds": int(row["flash_seconds"]),
        "valid_until": str(row["valid_until"]),
        "created_at": int(row["created_at"]),
        "updated_at": int(row["updated_at"]),
    }


def _invite(row) -> SharedInviteLink | None:
    if row is None:
        return None
    return SharedInviteLink(
        link_key=str(row["link_key"]), chat_id=int(row["chat_id"]),
        invite_link=str(row["invite_link"]), name=str(row["name"]),
        created_at=int(row["created_at"]), validated_at=int(row["validated_at"]),
    )


def batch_store_from_pool(pool: Pool) -> BatchStore:
    """Query existing batch data without initializing schema or owning the pool."""
    return _BatchStore(_BorrowedPostgresDatabase(pool))


class _BatchStore:
    def __init__(self, database):
        self.database = database

    async def upsert_channel_location(
        self, batch_id, channel_chat_id, channel_message_id, batch_content="",
        tag="", uploader_user_id=0, no_forward=False, if_spoiler=False,
        anonymous=True, flash_seconds=0, valid_until="99991231235959",
    ):
        batch_id = str(batch_id or "").strip()
        if not batch_id:
            raise ValueError("batch_id is required")
        now = int(time.time())
        async with self.database.transaction(write=True) as conn:
            await conn.execute("""
                INSERT INTO batch (
                    batch_id, channel_chat_id, channel_message_id,
                    discussion_chat_id, discussion_message_id, batch_content,
                    tag, uploader_user_id, no_forward, if_spoiler, anonymous,
                    flash_seconds, valid_until, created_at, updated_at
                ) VALUES ($1, $2, $3, NULL, NULL, $4, $5, $6, $7, $8,
                          $9, $10, $11, $12, $12)
                ON CONFLICT(batch_id) DO UPDATE SET
                    discussion_chat_id = CASE
                        WHEN batch.channel_chat_id = excluded.channel_chat_id
                         AND batch.channel_message_id = excluded.channel_message_id
                        THEN batch.discussion_chat_id ELSE NULL END,
                    discussion_message_id = CASE
                        WHEN batch.channel_chat_id = excluded.channel_chat_id
                         AND batch.channel_message_id = excluded.channel_message_id
                        THEN batch.discussion_message_id ELSE NULL END,
                    channel_chat_id = excluded.channel_chat_id,
                    channel_message_id = excluded.channel_message_id,
                    batch_content = excluded.batch_content, tag = excluded.tag,
                    uploader_user_id = excluded.uploader_user_id,
                    no_forward = excluded.no_forward, if_spoiler = excluded.if_spoiler,
                    anonymous = excluded.anonymous, flash_seconds = excluded.flash_seconds,
                    valid_until = excluded.valid_until, updated_at = excluded.updated_at
            """, batch_id, int(channel_chat_id), int(channel_message_id),
                 str(batch_content or "").strip(), str(tag or "").strip(),
                 int(uploader_user_id), int(bool(no_forward)), int(bool(if_spoiler)),
                 int(bool(anonymous)), max(0, int(flash_seconds)),
                 str(valid_until or "99991231235959"), now)

    async def update_discussion_location(
        self, channel_chat_id, channel_message_id,
        discussion_chat_id, discussion_message_id,
    ) -> bool:
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                UPDATE batch SET discussion_chat_id = $1,
                    discussion_message_id = $2, updated_at = $3
                WHERE channel_chat_id = $4 AND channel_message_id = $5
                RETURNING batch_id
            """, int(discussion_chat_id), int(discussion_message_id), int(time.time()),
                 int(channel_chat_id), int(channel_message_id))
            return row is not None

    async def get(self, batch_id: str) -> dict | None:
        async with self.database.transaction() as conn:
            return _batch(await conn.fetchrow(
                "SELECT * FROM batch WHERE batch_id = $1", str(batch_id or "").strip()
            ))

    async def count_by_uploader(self, uploader_user_id: int) -> int:
        async with self.database.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT COUNT(*) AS total FROM batch WHERE uploader_user_id = $1",
                int(uploader_user_id),
            )
            return int(row["total"])

    async def get_discussion_location(self, channel_chat_id, channel_message_id):
        async with self.database.transaction() as conn:
            row = await conn.fetchrow("""
                SELECT discussion_chat_id, discussion_message_id FROM batch
                WHERE channel_chat_id = $1 AND channel_message_id = $2
            """, int(channel_chat_id), int(channel_message_id))
            if row is None:
                return None
            return (
                int(row["discussion_chat_id"]) if row["discussion_chat_id"] is not None else None,
                int(row["discussion_message_id"]) if row["discussion_message_id"] is not None else None,
            )


class _BatchViewStore:
    def __init__(self, database):
        self.database = database

    async def record(self, batch_id: str, user_id: int) -> bool:
        batch_id = str(batch_id or "").strip()
        if not batch_id:
            raise ValueError("batch_id is required")
        if int(user_id) <= 0:
            raise ValueError("user_id must be positive")
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                INSERT INTO batch_view (batch_id, user_id, timestamp)
                VALUES ($1, $2, $3) ON CONFLICT(batch_id, user_id) DO NOTHING
                RETURNING batch_id
            """, batch_id, int(user_id), int(time.time()))
            return row is not None

    async def get_hot_batches(self, days=7, limit=10):
        cutoff = int(time.time()) - max(1, int(days)) * 24 * 60 * 60
        limit = min(100, max(1, int(limit)))
        async with self.database.transaction() as conn:
            rows = await conn.fetch("""
                SELECT batch_view.batch_id, COALESCE(batch.batch_content, '') AS batch_content,
                       COUNT(*) AS view_count
                FROM batch_view INNER JOIN batch ON batch.batch_id = batch_view.batch_id
                WHERE batch_view.timestamp >= $1
                GROUP BY batch_view.batch_id, batch.batch_content
                ORDER BY view_count DESC, batch_view.batch_id ASC LIMIT $2
            """, cutoff, limit)
            return [(str(row["batch_id"]), str(row["batch_content"]), int(row["view_count"]))
                    for row in rows]


class _ClaimConflict(Exception):
    def __init__(self, conflicts):
        super().__init__("media already claimed")
        self.conflicts = conflicts


class _ReceivedMediaStore:
    async def get_by_file_unique_id(self, file_unique_id: str) -> list[dict]:
        normalized_unique_id = str(file_unique_id or "").strip()
        if not normalized_unique_id:
            return []
        async with self.database.transaction() as conn:
            rows = await conn.fetch("""
                SELECT file_unique_id, file_id, file_type, media_type, media_id,
                       bot_id, storage_chat_id, storage_message_id
                FROM received_media
                WHERE file_unique_id = $1
                ORDER BY created_at DESC
            """, normalized_unique_id)
        return [dict(row) for row in rows]

    async def get_by_file_id(self, file_id: str) -> list[dict]:
        normalized_file_id = str(file_id or "").strip()
        if not normalized_file_id:
            return []
        async with self.database.transaction() as conn:
            rows = await conn.fetch("""
                SELECT file_unique_id, file_id, file_type, media_type, media_id,
                       bot_id, storage_chat_id, storage_message_id
                FROM received_media
                WHERE file_id = $1
                ORDER BY created_at DESC
            """, normalized_file_id)
        return [dict(row) for row in rows]

    async def get_by_media_identity(
        self, media_type: str, media_id: int,
    ) -> list[dict]:
        normalized_media_type = str(media_type or "").strip().lower()
        if normalized_media_type not in {"document", "photo"}:
            return []
        async with self.database.transaction() as conn:
            rows = await conn.fetch("""
                SELECT file_unique_id, file_id, file_type, media_type, media_id,
                       bot_id, storage_chat_id, storage_message_id
                FROM received_media
                WHERE media_type = $1 AND media_id = $2
                ORDER BY created_at DESC
            """, normalized_media_type, int(media_id))
        return [dict(row) for row in rows]

    async def update_storage_location(self, media_type: str, media_id: int,
                                      chat_id: int, message_id: int) -> int:
        if media_type not in {"document", "photo"}:
            print(
                f"[USERBOT_MEDIA] ignored unsupported media: "
                f"type={media_type}, media_id={media_id}",
                flush=True,
            )
            return 0

        print(
            f"[USERBOT_MEDIA] updating storage location: "
            f"type={media_type}, media_id={media_id}, "
            f"chat_id={chat_id}, message_id={message_id}",
            flush=True,
        )
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch("""
                UPDATE received_media SET storage_chat_id=$1, storage_message_id=$2
                WHERE media_type=$3 AND media_id=$4
                RETURNING file_unique_id
            """, int(chat_id), int(message_id), media_type, int(media_id))
            updated_count = len(rows)

        if updated_count:
            file_unique_ids = [str(row["file_unique_id"]) for row in rows]
            print(
                f"[USERBOT_MEDIA] storage location updated: "
                f"count={updated_count}, file_unique_ids={file_unique_ids}",
                flush=True,
            )
        else:
            print(
                f"[USERBOT_MEDIA] no matching record: "
                f"type={media_type}, media_id={media_id}",
                flush=True,
            )
        return updated_count

    async def update_storage_location_by_file_id(
        self, file_id: str, chat_id: int, message_id: int,
    ) -> int:
        normalized_file_id = str(file_id or "").strip()
        if not normalized_file_id:
            return 0
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch("""
                UPDATE received_media
                SET storage_chat_id=$1, storage_message_id=$2
                WHERE file_id=$3
                RETURNING file_unique_id
            """, int(chat_id), int(message_id), normalized_file_id)
        file_unique_ids = [str(row["file_unique_id"]) for row in rows]
        if file_unique_ids:
            print(
                "[USERBOT_MEDIA] storage location updated by caption: "
                f"file_unique_ids={file_unique_ids}",
                flush=True,
            )
        else:
            print("[USERBOT_MEDIA] no matching record for caption file_id", flush=True)
        return len(rows)

    async def update_storage_location_by_file_unique_id(
        self, file_unique_id: str, chat_id: int, message_id: int,
    ) -> int:
        normalized_unique_id = str(file_unique_id or "").strip()
        if not normalized_unique_id:
            return 0
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch("""
                UPDATE received_media
                SET storage_chat_id=$1, storage_message_id=$2
                WHERE file_unique_id=$3
                RETURNING file_unique_id
            """, int(chat_id), int(message_id), normalized_unique_id)
        if rows:
            print(
                "[USERBOT_MEDIA] storage location updated by caption: "
                f"file_unique_id={normalized_unique_id}",
                flush=True,
            )
        else:
            print(
                f"[USERBOT_MEDIA] no matching record for caption file_unique_id={normalized_unique_id}",
                flush=True,
            )
        return len(rows)

    async def update_media_identity(self, file_unique_id: str, metadata: dict) -> None:
        if not metadata.get("media_type") or metadata.get("media_id") is None:
            return
        async with self.database.transaction(write=True) as conn:
            await conn.execute("""
                UPDATE received_media SET media_type=$1, media_id=$2,
                    bot_id=COALESCE($3, bot_id) WHERE file_unique_id=$4
            """, metadata["media_type"], metadata["media_id"],
                 metadata.get("bot_id"), str(file_unique_id))

    PENDING_RETENTION_SECONDS = 24 * 60 * 60

    def __init__(self, database):
        self.database = database

    async def cleanup_stale_pending(self) -> int:
        cutoff = int(time.time()) - self.PENDING_RETENTION_SECONDS
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch("""
                DELETE FROM received_media WHERE status = 'pending' AND created_at < $1
                RETURNING file_unique_id
            """, cutoff)
            return len(rows)

    async def claim(self, file_unique_id, file_id, file_type, user_id,
                    source_chat_id, source_message_id, *, bot_id=None) -> bool:
        unique_id, reusable_file_id = str(file_unique_id or "").strip(), str(file_id or "").strip()
        if not unique_id:
            raise ValueError("file_unique_id is required")
        if not reusable_file_id:
            raise ValueError("file_id is required")
        

        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                INSERT INTO received_media (
                    file_unique_id, file_id, file_type, first_user_id,
                    source_chat_id, source_message_id, status, created_at, accepted_at
                ) VALUES ($1, $2, $3, $4, $5, $6, 'pending', $7, NULL)
                ON CONFLICT(file_unique_id) DO NOTHING RETURNING file_unique_id
            """, unique_id, reusable_file_id, str(file_type), int(user_id),
                 int(source_chat_id), int(source_message_id), int(time.time()))
            if row is None:
                await conn.execute("""
                    UPDATE received_media SET file_id = $1
                    WHERE file_unique_id = $2 AND file_id = '' AND status <> 'accepted'
                """, reusable_file_id, unique_id)
            
            return row is not None

    async def is_accepted(self, file_unique_id: str) -> bool:
        cutoff = int(time.time()) - 30 * 24 * 60 * 60
        async with self.database.transaction() as conn:
            row = await conn.fetchrow("""
                SELECT 1 AS found FROM received_media
                WHERE file_unique_id = $1 AND status = 'accepted'
                    AND accepted_at >= $2 LIMIT 1
            """, str(file_unique_id), cutoff)
            return row is not None

    @staticmethod
    def _batch_rows(items, user_id, batch_id):
        rows, seen = [], set()
        for item in items:
            unique_id = str(item.get("file_unique_id", "")).strip()
            if not unique_id or unique_id in seen:
                continue
            seen.add(unique_id)
            rows.append((
                unique_id, str(item.get("file_id", "")), str(item.get("file_type", "")),
                max(0, int(item.get("duration", 0) or 0)), int(user_id),
                int(item.get("source_chat_id", 0)), int(item.get("source_message_id", 0)),
                batch_id, str(item.get("thumb_file_id", "") or "") or None,
                str(item.get("thumb_file_unique_id", "") or "") or None,
                str(item.get("thumb_phash", "") or "") or None, int(time.time()),
                "pending",
                item.get("media_type"), item.get("media_id"), item.get("bot_id"),
            ))
        return rows

    async def count_accepted_batch(self, batch_id):
        async with self.database.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT COUNT(*) AS count FROM received_media WHERE batch_id=$1 AND status='accepted'", batch_id)
            return int(row["count"])

    async def save_submission(self, batch_id, state):
        payload = {key: value for key, value in state.items()
                   if key not in {"send_task", "parsed"}}
        async with self.database.transaction(write=True) as conn:
            await conn.execute("""
                INSERT INTO media_submission (batch_id, payload) VALUES ($1, $2)
                ON CONFLICT(batch_id) DO UPDATE SET payload=excluded.payload
            """, batch_id, json.dumps(payload, ensure_ascii=False))

    async def get_submission(self, batch_id):
        async with self.database.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT payload FROM media_submission WHERE batch_id=$1", batch_id)
            return json.loads(row["payload"]) if row else None

    async def claim_batch(self, items, user_id, batch_id, *, backup_route=None):
        batch_id = str(batch_id or "").strip()
        if not batch_id:
            raise ValueError("batch_id is required")
        if len(batch_id) > 64:
            raise ValueError("batch_id cannot exceed 64 characters")
        rows = self._batch_rows(items, user_id, batch_id)
        if not rows:
            raise ValueError("media items are required")
        unique_ids = [row[0] for row in rows]
        try:
            async with self.database.transaction(write=True) as conn:
                ids_sql = _placeholders(1, len(unique_ids))
                await conn.execute(f"""
                    DELETE FROM received_media WHERE status = 'pending'
                      AND batch_id IS NULL AND file_unique_id IN ({ids_sql})
                """, *unique_ids)

                values, params = [], []
                for row in rows:
                    start = len(params) + 1
                    values.append(
                        f"({_placeholders(start, 16)}, NULL)"
                    )
                    params.extend(row)
                inserted = await conn.fetch(f"""
                    INSERT INTO received_media (
                        file_unique_id, file_id, file_type, duration, first_user_id,
                        source_chat_id, source_message_id, batch_id, thumb_file_id,
                        thumb_file_unique_id, thumb_phash, created_at, status,
                        media_type, media_id, bot_id, accepted_at
                    ) VALUES {', '.join(values)}
                    ON CONFLICT(file_unique_id) DO UPDATE SET
                        file_id=excluded.file_id, file_type=excluded.file_type,
                        duration=excluded.duration, first_user_id=excluded.first_user_id,
                        source_chat_id=excluded.source_chat_id,
                        source_message_id=excluded.source_message_id,
                        batch_id=excluded.batch_id, thumb_file_id=excluded.thumb_file_id,
                        thumb_file_unique_id=excluded.thumb_file_unique_id,
                        thumb_phash=excluded.thumb_phash, created_at=excluded.created_at,
                        status='pending', accepted_at=NULL,
                        media_type=COALESCE(excluded.media_type, received_media.media_type),
                        media_id=COALESCE(excluded.media_id, received_media.media_id),
                        bot_id=COALESCE(excluded.bot_id, received_media.bot_id)
                    WHERE (received_media.status='accepted'
                      AND received_media.accepted_at < ${len(params) + 1})
                       OR (received_media.status='pending'
                           AND received_media.batch_id=excluded.batch_id)
                    RETURNING file_unique_id
                """, *params, int(time.time()) - 30 * 24 * 60 * 60)
                inserted_ids = {str(row["file_unique_id"]) for row in inserted}
                conflicts = [value for value in unique_ids if value not in inserted_ids]
                if conflicts:
                    raise _ClaimConflict(conflicts)
                if backup_route is not None:
                    for item in items:
                        await self._queue_backup(conn, *backup_route, item, required=True)
        except _ClaimConflict as exc:
            return exc.conflicts
        return []

    async def _queue_backup(self, conn, tower_id, userbot_id, item, *, required):
        await conn.execute("""
            INSERT INTO userbot_backup_job
                (tower_id, userbot_id, file_unique_id, file_id, file_type,
                 receipt_tag, required, first_attempt, retry_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,0,0)
            ON CONFLICT(tower_id, userbot_id, file_unique_id) DO UPDATE SET
                required=CASE WHEN excluded.required=1 THEN 1 ELSE userbot_backup_job.required END
        """, tower_id, userbot_id, item["file_unique_id"], item["file_id"],
             item["file_type"], secrets.token_urlsafe(18), int(required))

    async def reserve_backup(self, tower_id, userbot_id, item=None, *, prefer_user_deliveries=True):
        """Lease one upload. An expired lease survives a worker/process restart."""
        now = int(time.time())
        async with self.database.transaction(write=True) as conn:
            if item is not None:
                await self._queue_backup(conn, tower_id, userbot_id, item, required=False)
                row = await conn.fetchrow("""
                    SELECT * FROM userbot_backup_job WHERE tower_id=$1 AND userbot_id=$2 AND file_unique_id=$3
                """, tower_id, userbot_id, item["file_unique_id"])
                if delivery := item.get("_delivery"):
                    await conn.execute("""
                        INSERT INTO userbot_delivery (delivery_id, tower_id, userbot_id, receipt_tag,
                            runway_id, receiver_id, file_unique_id, file_type, no_forward, if_spoiler,
                            flash_seconds, minutes, deadline, status, updated_at, attempt_history)
                        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
                        ON CONFLICT(delivery_id) DO NOTHING
                    """, delivery["id"], tower_id, userbot_id, row["receipt_tag"], delivery["runway_id"],
                         delivery["receiver_id"], item["file_unique_id"], item["file_type"],
                         int(bool(item.get("no_forward"))), int(bool(item.get("if_spoiler"))),
                         int(item.get("flash_seconds", 0)), delivery["minutes"], delivery["deadline"],
                         "album" if delivery.get("album") else "waiting", now,
                         delivery.get("attempt_history", ""))
                if row["retry_at"] > now:
                    return {**dict(row), "since": row["first_attempt"], "lookup_only": True}
            else:
                row = await conn.fetchrow("""
                    SELECT userbot_backup_job.*, EXISTS (
                        SELECT 1 FROM userbot_delivery d WHERE d.receipt_tag=userbot_backup_job.receipt_tag
                        AND d.status='waiting') AS has_waiting_delivery
                    FROM userbot_backup_job WHERE tower_id=$1 AND userbot_id=$2
                        AND retry_at <= $3 AND (required=1 OR EXISTS (
                            SELECT 1 FROM userbot_delivery d WHERE d.receipt_tag=userbot_backup_job.receipt_tag
                            AND d.status='waiting'))
                    ORDER BY CASE WHEN EXISTS (
                        SELECT 1 FROM userbot_delivery d WHERE d.receipt_tag=userbot_backup_job.receipt_tag
                        AND d.status='waiting') THEN CAST($4 AS INTEGER) ELSE CAST($5 AS INTEGER) END,
                        retry_at, file_unique_id LIMIT 1
                """, tower_id, userbot_id, now,
                     0 if prefer_user_deliveries else 1, 1 if prefer_user_deliveries else 0)
                if row is None:
                    return None
            leased = await conn.fetchrow("""
                UPDATE userbot_backup_job SET retry_at=$1
                WHERE receipt_tag=$2 AND retry_at=$3 RETURNING receipt_tag
            """, now + 300, row["receipt_tag"], row["retry_at"])
            if leased is None:
                if item is not None:
                    return {**dict(row), "since": row["first_attempt"], "lookup_only": True}
                return None
            return {**dict(row), "since": row["first_attempt"] or now, "retry_at": now + 300,
                    "lookup_only": bool(item is None and not row["required"] and row["first_attempt"]
                                        and not row["factory_retry"])}

    async def defer_factory_retry(self, job):
        # Keep the original delivery, debit and receipt tag live. If the process
        # stops before the second pass the backup worker can resume this job.
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                UPDATE userbot_backup_job SET factory_retry=1, retry_at=$1
                WHERE receipt_tag=$2 AND retry_at=$3 AND factory_retry=0 RETURNING retry_at
            """, int(time.time()) + 300, job["receipt_tag"], job["retry_at"])
        if row:
            job.update(factory_retry=1, retry_at=row["retry_at"])
        return bool(row)

    async def renew_factory_retry(self, job):
        # Only the current lease owner may make the extra factory request.
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                UPDATE userbot_backup_job SET retry_at=$1
                WHERE receipt_tag=$2 AND retry_at=$3 AND factory_retry=1 RETURNING retry_at
            """, max(int(time.time()) + 300, job["retry_at"] + 1), job["receipt_tag"], job["retry_at"])
        if row:
            job["retry_at"] = row["retry_at"]
        return bool(row)

    async def begin_backup_send(self, job):
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                UPDATE userbot_backup_job SET first_attempt=CASE WHEN first_attempt=0 THEN $1 ELSE first_attempt END,
                    factory_retry=0
                WHERE receipt_tag=$2 AND retry_at=$3 RETURNING first_attempt
            """, int(time.time()), job["receipt_tag"], job["retry_at"])
            if row:
                job["since"] = row["first_attempt"]
            return bool(row)

    async def next_delivery(self, tower_id, userbot_id):
        now = int(time.time())
        async with self.database.transaction() as conn:
            row = await conn.fetchrow("""
                SELECT d.*, c.chat_id, c.message_id FROM userbot_delivery d
                LEFT JOIN userbot_media_copy c ON c.receipt_tag=d.receipt_tag
                LEFT JOIN userbot_backup_job j ON j.receipt_tag=d.receipt_tag
                WHERE d.tower_id=$1 AND d.userbot_id=$2 AND (
                    (d.status='waiting' AND (c.chat_id IS NOT NULL OR d.deadline <= $3 OR j.receipt_tag IS NULL))
                    OR (d.status='album' AND d.updated_at <= $4)
                    OR (d.status='sending' AND d.updated_at <= $4))
                ORDER BY d.updated_at, d.delivery_id LIMIT 1
            """, tower_id, userbot_id, now, now - 300)
        if row and row["status"] == "album":
            # The foreground process may have stopped while preparing a group.
            # Recheck the lease in case it was renewed since the SELECT.
            async with self.database.transaction(write=True) as conn:
                await conn.execute("""
                    UPDATE userbot_delivery SET status='waiting', updated_at=$1
                    WHERE delivery_id=$2 AND status='album' AND updated_at <= $3
                """, now, row["delivery_id"], now - 300)
            return None
        return dict(row) if row else None

    async def update_album_deliveries(self, keys, expected, target):
        """Hold a group during recovery and claim only live items for the actual send."""
        if not keys:
            return set()
        if (expected, target) not in {("album", "album"), ("album", "sending"),
                                      ("sending", "album"), ("album", "waiting")}:
            raise ValueError("Invalid album delivery transition")
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch(f"""
                UPDATE userbot_delivery SET status=$1, updated_at=$2
                WHERE status=$3 AND delivery_id IN ({_placeholders(4, len(keys))})
                  AND ($1 != 'sending' OR deadline > $2)
                RETURNING delivery_id
            """, target, int(time.time()), expected, *keys)
        return {row["delivery_id"] for row in rows}

    async def append_recovery_attempt(self, step, *, delivery_id=None, receipt_tag=None):
        column, key = ("delivery_id", delivery_id) if delivery_id is not None else ("receipt_tag", receipt_tag)
        async with self.database.transaction(write=True) as conn:
            # A background worker may poll the same receipt for the lifetime of a flight.
            # Keep each distinct observation once, in the order it first occurred.
            await conn.execute(f"""
                UPDATE userbot_delivery SET attempt_history=attempt_history || $1
                WHERE {column}=$2 AND status IN ('waiting','album','sending')
                  AND REPLACE($3 || attempt_history || $3, $1 || $3, '') = $3 || attempt_history || $3
            """, "\n" + step, key, "\n")

    async def claim_delivery(self, key):
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                UPDATE userbot_delivery SET status='sending', updated_at=$1
                WHERE delivery_id=$2 AND status='waiting' AND deadline>$1 RETURNING delivery_id
            """, int(time.time()), key)
            return bool(row)

    async def settle_delivery(self, key, outcome, expected):
        """Only the winning transition can release the original takeoff debit."""
        if outcome not in {"sent", "failed", "uncertain"}:
            raise ValueError("Invalid delivery outcome")
        now = int(time.time())
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                UPDATE userbot_delivery SET status=$1, updated_at=$2
                WHERE delivery_id=$3 AND status=$4 RETURNING receiver_id, minutes, receipt_tag
            """, outcome, now, key, expected)
            if row and outcome != "sent":
                await conn.execute("""
                    UPDATE user_expire SET expire_timestamp=expire_timestamp+$1, update_timestamp=$2
                    WHERE user_id=$3
                """, row["minutes"] * 60, now, row["receiver_id"])
            if row:
                await conn.execute("""
                    UPDATE media_recovery_progress SET status=$1 WHERE recovery_id=$2
                """, outcome, key)
                # A newly discovered stored copy can satisfy a deferred request
                # without another upload. Other waiters still own their job.
                await conn.execute("""
                    DELETE FROM userbot_backup_job
                    WHERE receipt_tag=$1 AND required=0 AND factory_retry=1
                      AND NOT EXISTS (SELECT 1 FROM userbot_delivery WHERE receipt_tag=$1 AND status IN ('waiting','album'))
                """, row["receipt_tag"])
            return bool(row)

    async def record_recovery_progress(self, key, chat_id, message_id, total_items, outcome="pending"):
        if outcome not in {"pending", "waiting", "prepared", "sent", "failed", "uncertain"}:
            raise ValueError("Invalid recovery outcome")
        request_id = key.rsplit(".", 1)[0]
        async with self.database.transaction(write=True) as conn:
            await conn.execute("""
                INSERT INTO media_recovery_progress
                    (recovery_id, request_id, notice_chat_id, notice_message_id, total_items, status)
                VALUES ($1,$2,$3,$4,$5,$6)
                ON CONFLICT(recovery_id) DO UPDATE SET status=excluded.status
                WHERE media_recovery_progress.status IN ('pending','waiting','prepared')
                    AND excluded.status != 'pending'
            """, key, request_id, chat_id, message_id, total_items, outcome)

    async def get_recovery_progress(self, key):
        async with self.database.transaction() as conn:
            row = await conn.fetchrow("""
                SELECT MIN(notice_chat_id) AS notice_chat_id,
                    MIN(notice_message_id) AS notice_message_id, MAX(total_items) AS total_items,
                    SUM(CASE WHEN status='prepared' THEN 1 ELSE 0 END) AS prepared,
                    SUM(CASE WHEN status='sent' THEN 1 ELSE 0 END) AS succeeded,
                    SUM(CASE WHEN status IN ('failed','uncertain') THEN 1 ELSE 0 END) AS failed,
                    SUM(CASE WHEN status IN ('pending','waiting','prepared') THEN 1 ELSE 0 END) AS pending
                FROM media_recovery_progress WHERE request_id=$1
            """, key.rsplit(".", 1)[0])
            return dict(row) if row and row["notice_message_id"] is not None else None

    async def find_backup_receipt(self, tower_id, userbot_id, caption, sticker_uid):
        async with self.database.transaction() as conn:
            row = await conn.fetchrow("""
                SELECT * FROM userbot_backup_job WHERE tower_id=$1 AND userbot_id=$2
                    AND first_attempt>0 AND (receipt_tag=$3 OR (file_type='sticker' AND file_unique_id=$4))
            """, tower_id, userbot_id, caption, sticker_uid)
        return dict(row) if row else None

    async def release_rejected_backup(self, job):
        async with self.database.transaction(write=True) as conn:
            owned = await conn.fetchrow("""
                UPDATE userbot_backup_job SET first_attempt=0, factory_retry=0
                WHERE receipt_tag=$1 AND retry_at=$2 RETURNING receipt_tag
            """, job["receipt_tag"], job["retry_at"])
            if not owned:
                return False
            await conn.execute("""
                UPDATE userbot_delivery SET deadline=$1 WHERE receipt_tag=$2 AND status IN ('waiting','album')
            """, int(time.time()), job["receipt_tag"])
            await conn.execute("DELETE FROM userbot_backup_job WHERE receipt_tag=$1 AND required=0",
                               job["receipt_tag"])
            return True

    async def get_backup_receipt(self, tag):
        async with self.database.transaction() as conn:
            row = await conn.fetchrow("""
                SELECT chat_id, message_id FROM userbot_media_copy WHERE receipt_tag=$1
            """, tag)
        return (row["chat_id"], row["message_id"]) if row else None

    async def save_backup_file(self, tag, file_id):
        async with self.database.transaction(write=True) as conn:
            await conn.execute("UPDATE userbot_backup_job SET file_id=$1 WHERE receipt_tag=$2", file_id, tag)

    async def complete_backup(self, job, chat_id, message_id):
        async with self.database.transaction(write=True) as conn:
            # Preserve the previous pointer, including pre-upgrade rows.
            await conn.execute("""
                INSERT INTO userbot_media_copy (userbot_id, file_unique_id, chat_id, message_id)
                SELECT COALESCE(storage_userbot_id,0), file_unique_id, storage_chat_id, storage_message_id
                FROM received_media WHERE file_unique_id=$1
                    AND storage_chat_id IS NOT NULL AND storage_message_id IS NOT NULL
                ON CONFLICT DO NOTHING
            """, job["file_unique_id"])
            await conn.execute("""
                INSERT INTO userbot_media_copy (userbot_id, file_unique_id, chat_id, message_id, receipt_tag)
                VALUES ($1,$2,$3,$4,$5) ON CONFLICT(file_unique_id,userbot_id,chat_id,message_id)
                DO UPDATE SET receipt_tag=COALESCE(excluded.receipt_tag,userbot_media_copy.receipt_tag)
            """, job["userbot_id"], job["file_unique_id"], chat_id, message_id, job["receipt_tag"])
            await conn.execute("""
                UPDATE received_media SET storage_userbot_id=$1, storage_chat_id=$2,
                    storage_message_id=$3 WHERE file_unique_id=$4
            """, job["userbot_id"], chat_id, message_id, job["file_unique_id"])
            await conn.execute("DELETE FROM userbot_backup_job WHERE receipt_tag=$1", job["receipt_tag"])

    async def get_backup_locations(self, file_unique_id, userbot_id):
        async with self.database.transaction() as conn:
            rows = await conn.fetch("""
                SELECT storage_chat_id AS chat_id, storage_message_id AS message_id
                FROM received_media WHERE file_unique_id=$1 AND
                    (storage_userbot_id IS NULL OR storage_userbot_id=$2)
                    AND storage_chat_id IS NOT NULL AND storage_message_id IS NOT NULL
                UNION ALL
                SELECT chat_id, message_id FROM userbot_media_copy
                WHERE file_unique_id=$1 AND userbot_id IN (0,$2)
            """, file_unique_id, userbot_id)
        return list(dict.fromkeys((row["chat_id"], row["message_id"]) for row in rows))

    async def release_pending(self, file_unique_id, source_chat_id, source_message_id):
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                DELETE FROM received_media WHERE file_unique_id = $1
                  AND source_chat_id = $2 AND source_message_id = $3
                  AND status = 'pending' RETURNING file_unique_id
            """, str(file_unique_id), int(source_chat_id), int(source_message_id))
            return row is not None

    async def release_pending_many(self, file_unique_ids):
        unique_ids = list(dict.fromkeys(str(value).strip() for value in file_unique_ids if str(value).strip()))
        if not unique_ids:
            return 0
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch(f"""
                DELETE FROM received_media WHERE status = 'pending'
                  AND file_unique_id IN ({_placeholders(1, len(unique_ids))})
                RETURNING file_unique_id
            """, *unique_ids)
            return len(rows)

    async def release_pending_batch(self, batch_id):
        batch_id = str(batch_id or "").strip()
        if not batch_id:
            return 0
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch("""
                DELETE FROM received_media WHERE status = 'pending' AND batch_id = $1
                RETURNING file_unique_id
            """, batch_id)
            return len(rows)

    async def accept_batch(self, file_unique_ids, batch_id):
        unique_ids = list(dict.fromkeys(str(value).strip() for value in file_unique_ids if str(value).strip()))
        if not unique_ids:
            return 0
        batch_id = str(batch_id or "").strip()
        if not batch_id:
            raise ValueError("batch_id is required")
        if len(batch_id) > 64:
            raise ValueError("batch_id cannot exceed 64 characters")
        params = [int(time.time()), batch_id, *unique_ids]
        async with self.database.transaction(write=True) as conn:
            rows = await conn.fetch(f"""
                UPDATE received_media SET status = 'accepted', accepted_at = $1, batch_id = $2
                WHERE status = 'pending' AND batch_id = $2
                  AND file_unique_id IN ({_placeholders(3, len(unique_ids))})
                RETURNING file_unique_id
            """, *params)
            return len(rows)

    async def update_thumbnail(
        self, file_unique_id, batch_id,
        thumb_file_id="", thumb_file_unique_id="",
    ):
        unique_id = str(file_unique_id or "").strip()
        normalized_batch_id = str(batch_id or "").strip()
        reusable_thumb_id = str(thumb_file_id or "").strip()
        unique_thumb_id = str(thumb_file_unique_id or "").strip()
        if not unique_id or not normalized_batch_id:
            return False
        if not reusable_thumb_id and not unique_thumb_id:
            return False
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                UPDATE received_media SET
                    thumb_file_id = CASE
                        WHEN $1 <> '' THEN $1 ELSE thumb_file_id END,
                    thumb_file_unique_id = CASE
                        WHEN $2 <> '' THEN $2 ELSE thumb_file_unique_id END
                WHERE file_unique_id = $3 AND batch_id = $4
                RETURNING file_unique_id
            """, reusable_thumb_id, unique_thumb_id, unique_id,
                 normalized_batch_id)
            return row is not None

    async def get_batch_ids(self, file_unique_ids):
        unique_ids = list(dict.fromkeys(str(value).strip() for value in file_unique_ids if str(value).strip()))
        if not unique_ids:
            return {}
        async with self.database.transaction() as conn:
            rows = await conn.fetch(f"""
                SELECT file_unique_id, batch_id FROM received_media
                WHERE file_unique_id IN ({_placeholders(1, len(unique_ids))})
            """, *unique_ids)
            return {str(row["file_unique_id"]): str(row["batch_id"]) if row["batch_id"] is not None else None
                    for row in rows}

    async def get_media_by_batch_id(self, batch_id):
        batch_id = str(batch_id or "").strip()
        if not batch_id:
            return []
        async with self.database.transaction() as conn:
            rows = await conn.fetch("""
                SELECT file_id, file_unique_id, file_type, duration,
                       thumb_file_id, thumb_file_unique_id
                FROM received_media WHERE batch_id = $1
                  AND status IN ('pending', 'accepted') AND file_id <> ''
                ORDER BY source_message_id, file_unique_id
            """, batch_id)
            return [{
                "file_id": str(row["file_id"]), "file_unique_id": str(row["file_unique_id"]),
                "file_type": str(row["file_type"]), "duration": max(0, int(row["duration"] or 0)),
                "thumb_file_id": str(row["thumb_file_id"] or ""),
                "thumb_file_unique_id": str(row["thumb_file_unique_id"] or ""),
            } for row in rows]


class _SharedInviteLinkStore:
    def __init__(self, database):
        self.database = database

    async def get(self, link_key):
        async with self.database.transaction() as conn:
            return _invite(await conn.fetchrow(
                "SELECT * FROM shared_invite_link WHERE link_key = $1", str(link_key)
            ))

    async def save(self, link_key, chat_id, invite_link, name, created_at=None):
        now = int(time.time())
        async with self.database.transaction(write=True) as conn:
            return _invite(await conn.fetchrow("""
                INSERT INTO shared_invite_link (
                    link_key, chat_id, invite_link, name, created_at, validated_at
                ) VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT(link_key) DO UPDATE SET chat_id = excluded.chat_id,
                    invite_link = excluded.invite_link, name = excluded.name,
                    created_at = excluded.created_at, validated_at = excluded.validated_at
                RETURNING *
            """, str(link_key), int(chat_id), str(invite_link), str(name),
                 int(created_at or now), now))

    async def mark_validated(self, link_key):
        async with self.database.transaction(write=True) as conn:
            await conn.execute("""
                UPDATE shared_invite_link SET validated_at = $1 WHERE link_key = $2
            """, int(time.time()), str(link_key))

    async def set_chat_id(self, link_key, chat_id):
        now = int(time.time())
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow("""
                INSERT INTO shared_invite_link (
                    link_key, chat_id, invite_link, name, created_at, validated_at
                ) VALUES ($1, $2, '', $1, $3, $3)
                ON CONFLICT(link_key) DO UPDATE SET chat_id = excluded.chat_id,
                    validated_at = excluded.validated_at RETURNING *
            """, str(link_key), int(chat_id), now)
            result = _invite(row)
            if result is None:
                raise RuntimeError(f"failed to set chat_id for link_key={link_key!r}")
            return result

    async def delete(self, link_key):
        async with self.database.transaction(write=True) as conn:
            row = await conn.fetchrow(
                "DELETE FROM shared_invite_link WHERE link_key = $1 RETURNING link_key",
                str(link_key),
            )
            return row is not None


@dataclass
class AirportDatabaseStores(DatabaseStores):
    batches: BatchStore
    batch_views: BatchViewStore
    received_media: ReceivedMediaStore
    shared_invite_links: SharedInviteLinkStore

    async def delete_expired_passes(self, cutoff: int) -> list[int]:
        async with self._database.transaction(write=True) as conn:
            rows = await conn.fetch("""
                DELETE FROM user_expire WHERE expire_timestamp <= $1 RETURNING user_id
            """, int(cutoff))
        return [int(row["user_id"]) for row in rows]

    async def list_active_tower_usernames(self) -> list[str]:
        table = "public.managed_bots" if self.backend == "postgresql" else "managed_bots"
        async with self._database.transaction() as conn:
            rows = await conn.fetch(f"""
                SELECT bot_username FROM {table}
                WHERE bot_status = 'used' AND bot_category = 'tower'
                ORDER BY created_at DESC
            """)
        return [row["bot_username"] for row in rows]

    async def _initialize_restored_schema(self, conn) -> None:
        await super()._initialize_restored_schema(conn)
        await _initialize_airport_schema_on_connection(conn, self.backend)

    async def finalize_taohua_upload(
        self,
        *,
        batch_id: str,
        file_unique_id: str,
        channel_chat_id: int,
        channel_message_id: int,
        batch_content: str = "",
        tag: str = "",
        uploader_user_id: int = 0,
        thumb_file_id: str = "",
        thumb_file_unique_id: str = "",
    ) -> None:
        """Atomically save a 桃花 batch and accept its claimed media."""
        normalized_batch_id = str(batch_id or "").strip()
        normalized_unique_id = str(file_unique_id or "").strip()
        if not normalized_batch_id:
            raise ValueError("batch_id is required")
        if not normalized_unique_id:
            raise ValueError("file_unique_id is required")

        now = int(time.time())
        reusable_thumb_id = str(thumb_file_id or "").strip()
        unique_thumb_id = str(thumb_file_unique_id or "").strip()
        async with self._database.transaction(write=True) as conn:
            await conn.execute("""
                INSERT INTO batch (
                    batch_id, channel_chat_id, channel_message_id,
                    discussion_chat_id, discussion_message_id, batch_content,
                    tag, uploader_user_id, no_forward, if_spoiler, anonymous,
                    flash_seconds, valid_until, created_at, updated_at
                ) VALUES ($1, $2, $3, NULL, NULL, $4, $5, $6, 0, 0,
                          1, 0, '99991231235959', $7, $7)
                ON CONFLICT(batch_id) DO UPDATE SET
                    discussion_chat_id = CASE
                        WHEN batch.channel_chat_id = excluded.channel_chat_id
                         AND batch.channel_message_id = excluded.channel_message_id
                        THEN batch.discussion_chat_id ELSE NULL END,
                    discussion_message_id = CASE
                        WHEN batch.channel_chat_id = excluded.channel_chat_id
                         AND batch.channel_message_id = excluded.channel_message_id
                        THEN batch.discussion_message_id ELSE NULL END,
                    channel_chat_id = excluded.channel_chat_id,
                    channel_message_id = excluded.channel_message_id,
                    batch_content = excluded.batch_content,
                    tag = excluded.tag,
                    uploader_user_id = excluded.uploader_user_id,
                    updated_at = excluded.updated_at
            """, normalized_batch_id, int(channel_chat_id),
                 int(channel_message_id), str(batch_content or "").strip(),
                 str(tag or "").strip(), int(uploader_user_id), now)

            row = await conn.fetchrow("""
                UPDATE received_media SET
                    status = 'accepted', accepted_at = $1,
                    thumb_file_id = CASE
                        WHEN $2 <> '' THEN $2 ELSE thumb_file_id END,
                    thumb_file_unique_id = CASE
                        WHEN $3 <> '' THEN $3 ELSE thumb_file_unique_id END
                WHERE status = 'pending' AND batch_id = $4
                  AND file_unique_id = $5
                RETURNING file_unique_id
            """, now, reusable_thumb_id, unique_thumb_id,
                 normalized_batch_id, normalized_unique_id)
            if row is None:
                raise RuntimeError(
                    "claimed received_media row was not found during finalization"
                )


async def _ensure_columns(conn, backend, table, columns):
    if backend == "sqlite":
        existing = {row["name"] for row in await conn.fetch(f"PRAGMA table_info({table})")}
        for name, definition in columns.items():
            if name not in existing:
                await conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
    else:
        for name, definition in columns.items():
            await conn.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {name} {definition}")


async def _initialize_airport_schema_on_connection(conn, backend):
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id BIGINT PRIMARY KEY,
            credit INTEGER NOT NULL DEFAULT 10 CHECK (credit >= 0),
            group_id INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        )
    """)
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_users_group_id ON users (group_id)")
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS managed_bots (
            bot_id BIGINT PRIMARY KEY,
            user_id BIGINT DEFAULT NULL,
            bot_token TEXT NOT NULL,
            bot_username VARCHAR(64) NOT NULL,
            bot_status VARCHAR(20) NOT NULL DEFAULT 'free'
                CHECK (bot_status IN ('free', 'used', 'ban', 'frozen', 'miss', 'owner_missing')),
            bot_category VARCHAR(30) DEFAULT NULL,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            bot_group_id INTEGER NOT NULL DEFAULT 0 CHECK (bot_group_id BETWEEN 0 AND 1000),
            CONSTRAINT fk_managed_bots_user
                FOREIGN KEY (user_id) REFERENCES users (user_id)
                ON DELETE SET NULL ON UPDATE CASCADE
        )
    """)
    # Rename the former bot grouping column without touching users.group_id.
    if backend == "sqlite":
        bot_columns = {row["name"] for row in await conn.fetch("PRAGMA table_info(managed_bots)")}
    else:
        bot_columns = {row["name"] for row in await conn.fetch("""
            SELECT attname AS name FROM pg_attribute
            WHERE attrelid = 'managed_bots'::regclass AND attnum > 0 AND NOT attisdropped
        """)}
    if "group_id" in bot_columns and "bot_group_id" not in bot_columns:
        await conn.execute("ALTER TABLE managed_bots RENAME COLUMN group_id TO bot_group_id")
    await _ensure_columns(conn, backend, "managed_bots", {
        "bot_group_id": "INTEGER NOT NULL DEFAULT 0 CHECK (bot_group_id BETWEEN 0 AND 1000)",
    })
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_managed_bots_user_id ON managed_bots (user_id)")
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_managed_bots_user_status ON managed_bots (user_id, bot_status)")
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_managed_bots_status ON managed_bots (bot_status)")
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_managed_bots_category ON managed_bots (bot_category)")
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_managed_bots_username ON managed_bots (bot_username)")
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS media_submission (
            batch_id TEXT PRIMARY KEY, payload TEXT NOT NULL
        )
    """)
    await conn.execute("""
            CREATE TABLE IF NOT EXISTS batch (
                batch_id TEXT PRIMARY KEY, channel_chat_id BIGINT NOT NULL,
                channel_message_id BIGINT NOT NULL, discussion_chat_id BIGINT,
                discussion_message_id BIGINT, batch_content TEXT, tag TEXT,
                uploader_user_id BIGINT NOT NULL DEFAULT 0,
                no_forward BIGINT NOT NULL DEFAULT 0, if_spoiler BIGINT NOT NULL DEFAULT 0,
                anonymous BIGINT NOT NULL DEFAULT 1, flash_seconds BIGINT NOT NULL DEFAULT 0,
                valid_until TEXT NOT NULL DEFAULT '99991231235959',
                created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL,
                UNIQUE(channel_chat_id, channel_message_id)
            )
        """)
    await _ensure_columns(conn, backend, "batch", {
        "batch_content": "TEXT", "tag": "TEXT",
        "uploader_user_id": "BIGINT NOT NULL DEFAULT 0",
        "no_forward": "BIGINT NOT NULL DEFAULT 0",
        "if_spoiler": "BIGINT NOT NULL DEFAULT 0",
        "anonymous": "BIGINT NOT NULL DEFAULT 1",
        "flash_seconds": "BIGINT NOT NULL DEFAULT 0",
        "valid_until": "TEXT NOT NULL DEFAULT '99991231235959'",
    })
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_batch_channel_message ON batch(channel_chat_id, channel_message_id)")
    await conn.execute("""
            CREATE TABLE IF NOT EXISTS batch_view (
                batch_id TEXT NOT NULL, user_id BIGINT NOT NULL, timestamp BIGINT NOT NULL,
                PRIMARY KEY(batch_id, user_id)
            )
        """)
    await conn.execute("""
            CREATE TABLE IF NOT EXISTS received_media (
                file_unique_id TEXT PRIMARY KEY, file_id TEXT NOT NULL DEFAULT '',
                file_type TEXT NOT NULL, duration BIGINT NOT NULL DEFAULT 0,
                first_user_id BIGINT NOT NULL, source_chat_id BIGINT NOT NULL,
                source_message_id BIGINT NOT NULL, status TEXT NOT NULL DEFAULT 'pending'
                    CHECK(status IN ('pending', 'accepted')),
                batch_id TEXT, thumb_file_id TEXT, thumb_file_unique_id TEXT,
                thumb_phash TEXT, created_at BIGINT NOT NULL, accepted_at BIGINT
            )
        """)
    await _ensure_columns(conn, backend, "received_media", {
        "file_id": "TEXT NOT NULL DEFAULT ''", "duration": "BIGINT NOT NULL DEFAULT 0",
        "batch_id": "TEXT", "accepted_at": "BIGINT", "thumb_file_id": "TEXT",
        "thumb_file_unique_id": "TEXT", "thumb_phash": "TEXT",
        "media_type": "TEXT CHECK (media_type IN ('document', 'photo'))",
        "media_id": "BIGINT", "bot_id": "BIGINT",
        "storage_chat_id": "BIGINT", "storage_message_id": "BIGINT",
        "storage_userbot_id": "BIGINT",
    })
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS userbot_backup_job (
            tower_id BIGINT NOT NULL, userbot_id BIGINT NOT NULL, file_unique_id TEXT NOT NULL,
            file_id TEXT NOT NULL, file_type TEXT NOT NULL, receipt_tag TEXT NOT NULL UNIQUE,
            required BIGINT NOT NULL, first_attempt BIGINT NOT NULL, retry_at BIGINT NOT NULL,
            PRIMARY KEY(tower_id, userbot_id, file_unique_id)
        )
    """)
    await _ensure_columns(conn, backend, "userbot_backup_job", {"factory_retry": "BIGINT NOT NULL DEFAULT 0"})
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS userbot_media_copy (
            userbot_id BIGINT NOT NULL, file_unique_id TEXT NOT NULL,
            chat_id BIGINT NOT NULL, message_id BIGINT NOT NULL, receipt_tag TEXT,
            PRIMARY KEY(file_unique_id, userbot_id, chat_id, message_id)
        )
    """)
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_userbot_receipt ON userbot_media_copy(receipt_tag)")
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS userbot_delivery (
            delivery_id TEXT PRIMARY KEY, tower_id BIGINT NOT NULL, userbot_id BIGINT NOT NULL,
            receipt_tag TEXT NOT NULL, runway_id BIGINT NOT NULL, receiver_id BIGINT NOT NULL,
            file_unique_id TEXT NOT NULL, file_type TEXT NOT NULL, no_forward BIGINT NOT NULL,
            if_spoiler BIGINT NOT NULL, flash_seconds BIGINT NOT NULL, minutes BIGINT NOT NULL,
            deadline BIGINT NOT NULL, status TEXT NOT NULL, updated_at BIGINT NOT NULL
        )
    """)
    await _ensure_columns(conn, backend, "userbot_delivery", {"attempt_history": "TEXT NOT NULL DEFAULT ''"})
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_delivery_ready ON userbot_delivery(tower_id,userbot_id,status,updated_at)")
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_delivery_receipt ON userbot_delivery(receipt_tag,status)")
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS media_recovery_progress (
            recovery_id TEXT PRIMARY KEY, request_id TEXT NOT NULL,
            notice_chat_id BIGINT NOT NULL, notice_message_id BIGINT NOT NULL,
            total_items BIGINT NOT NULL, status TEXT NOT NULL
        )
    """)
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_recovery_request ON media_recovery_progress(request_id)")
    await conn.execute("""
        INSERT INTO userbot_media_copy (userbot_id, file_unique_id, chat_id, message_id)
        SELECT 0, file_unique_id, storage_chat_id, storage_message_id FROM received_media
        WHERE storage_userbot_id IS NULL AND storage_chat_id IS NOT NULL AND storage_message_id IS NOT NULL
        ON CONFLICT DO NOTHING
    """)
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_received_media_batch_id ON received_media(batch_id)")
    await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_received_media_identity
            ON received_media(media_type, media_id)
        """)
    await conn.execute("""
            CREATE TABLE IF NOT EXISTS shared_invite_link (
                link_key TEXT PRIMARY KEY, chat_id BIGINT NOT NULL,
                invite_link TEXT NOT NULL, name TEXT NOT NULL,
                created_at BIGINT NOT NULL, validated_at BIGINT NOT NULL
            )
        """)


async def _initialize_airport_schema(database):
    async with database.transaction(write=True) as conn:
        await _initialize_airport_schema_on_connection(conn, database.backend)


async def create_airport_stores(*, backend=None, sqlite_path=None, database_url=None):
    """Create all six airport stores sharing one database lifecycle."""
    core = await create_stores(
        backend=backend, sqlite_path=sqlite_path, database_url=database_url
    )
    try:
        await _initialize_airport_schema(core._database)
        stores = AirportDatabaseStores(
            core.users, core.blacklist, core.backend, core._database,
            _BatchStore(core._database), _BatchViewStore(core._database),
            _ReceivedMediaStore(core._database), _SharedInviteLinkStore(core._database),
        )
        await stores.received_media.cleanup_stale_pending()
        return stores
    except BaseException:
        await core.close()
        raise
