import asyncio
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import uuid4

from utils.batch_utils import BatchStore as LegacyBatchStore
from utils.batch_view_utils import BatchViewStore as LegacyBatchViewStore
from utils.invite_link_utils import SharedInviteLinkStore as LegacyInviteLinkStore
from utils.received_media_utils import ReceivedMediaStore as LegacyReceivedMediaStore
from utils.airport_async_stores import (
    BatchStore,
    BatchViewStore,
    ReceivedMediaStore,
    SharedInviteLinkStore,
    create_airport_stores,
)


NOW = 1_700_000_000
TEST_POSTGRES_DSN = os.getenv("ASYNC_STORES_TEST_POSTGRES_DSN", "")


def media(unique_id, message_id, *, file_id=None):
    return {
        "file_unique_id": unique_id,
        "file_id": file_id or f"file-{unique_id}",
        "file_type": "video",
        "duration": 12,
        "source_chat_id": -1001,
        "source_message_id": message_id,
        "thumb_file_id": f"thumb-{unique_id}",
        "thumb_file_unique_id": f"thumb-unique-{unique_id}",
        "thumb_phash": "abcd",
    }


class AirportStoreContract:
    async def test_album_reservations_block_individual_delivery_until_released_or_stale(self):
        store = self.stores.received_media
        keys = ["album.1", "album.2"]
        with patch("utils.airport_async_stores.time.time", return_value=NOW):
            for i, key in enumerate(keys, 1):
                item = media(key, i)
                item["_delivery"] = dict(id=key, runway_id=33, receiver_id=7, minutes=5,
                                         deadline=NOW + 3600, album=True)
                job = await store.reserve_backup(33, 44, item)
                await store.complete_backup(job, 33, i)
            self.assertIsNone(await store.next_delivery(33, 44))
            self.assertFalse(await store.claim_delivery(keys[0]))
            self.assertEqual(await store.update_album_deliveries(keys, "album", "sending"), set(keys))
            self.assertEqual(await store.update_album_deliveries(keys, "sending", "album"), set(keys))
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 120):
            self.assertEqual(await store.update_album_deliveries(keys, "album", "album"), set(keys))
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 301):
            self.assertIsNone(await store.next_delivery(33, 44))
            self.assertEqual(await store.update_album_deliveries(keys[:1], "album", "sending"), {keys[0]})
            self.assertTrue(await store.settle_delivery(keys[0], "sent", "sending"))
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 421):
            # An interrupted group returns to the normal worker after lease expiry.
            self.assertIsNone(await store.next_delivery(33, 44))
            self.assertEqual((await store.next_delivery(33, 44))["delivery_id"], keys[1])
            self.assertFalse(await store.update_album_deliveries(keys, "album", "sending"))
            self.assertTrue(await store.claim_delivery(keys[1]))
            self.assertTrue(await store.settle_delivery(keys[1], "sent", "sending"))
            self.assertIsNone(await store.next_delivery(33, 44))

    async def test_factory_retry_survives_lease_expiry_and_keeps_one_delivery(self):
        store = self.stores.received_media
        item = media("factory", 1)
        item["_delivery"] = dict(id="request.1", runway_id=33, receiver_id=7,
                                 minutes=5, deadline=NOW + 3600)
        with patch("utils.airport_async_stores.time.time", return_value=NOW):
            job = await store.reserve_backup(33, 44, item)
            self.assertTrue(await store.begin_backup_send(job))
            self.assertTrue(await store.defer_factory_retry(job))
            self.assertIsNone(await store.next_delivery(33, 44))
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 120):
            self.assertTrue(await store.renew_factory_retry(job))
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 301):
            self.assertIsNone(await store.reserve_backup(33, 44))
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 421):
            retry = await store.reserve_backup(33, 44)
            self.assertEqual(retry["receipt_tag"], job["receipt_tag"])
            self.assertTrue(retry["factory_retry"])
            self.assertFalse(retry["lookup_only"])
            self.assertFalse(await store.renew_factory_retry(job))
            self.assertFalse(await store.release_rejected_backup(job))
            self.assertIsNone(await store.next_delivery(33, 44))
            self.assertTrue(await store.release_rejected_backup(retry))
            row = await store.next_delivery(33, 44)
            self.assertEqual(row["delivery_id"], "request.1")
            self.assertTrue(await store.settle_delivery("request.1", "failed", "waiting"))
            self.assertIsNone(await store.next_delivery(33, 44))

    async def test_waiting_user_backup_has_priority_and_background_can_get_a_turn(self):
        store = self.stores.received_media
        ordinary, requested = media("a-ordinary", 1), media("z-requested", 2)
        await store.claim_batch([ordinary, requested], 7, "priority", backup_route=(33, 44))
        requested["_delivery"] = dict(id="request.1", runway_id=33, receiver_id=7,
                                      minutes=5, deadline=NOW + 3600)
        await store.reserve_backup(33, 44, requested)
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("UPDATE userbot_backup_job SET retry_at=0")
        first = await store.reserve_backup(33, 44)
        self.assertEqual(first["file_unique_id"], "z-requested")
        self.assertTrue(first["has_waiting_delivery"])
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("UPDATE userbot_backup_job SET retry_at=0")
        ordinary_turn = await store.reserve_backup(33, 44, prefer_user_deliveries=False)
        self.assertEqual(ordinary_turn["file_unique_id"], "a-ordinary")
        self.assertFalse(ordinary_turn["has_waiting_delivery"])

    async def test_recovery_progress_is_per_request_and_terminal_outcomes_do_not_regress(self):
        store = self.stores.received_media
        await store.record_recovery_progress("request.1", 7, 99, 3)
        await store.record_recovery_progress("request.2", 7, 99, 3, "sent")
        await store.record_recovery_progress("request.3", 7, 99, 3, "uncertain")
        await store.record_recovery_progress("other.1", 7, 100, 1, "failed")
        await store.record_recovery_progress("request.3", 7, 99, 3, "waiting")
        await store.record_recovery_progress("request.2", 7, 99, 3, "sent")
        progress = await store.get_recovery_progress("request.1")
        self.assertEqual((progress["succeeded"], progress["failed"], progress["pending"]), (1, 1, 1))
        self.assertEqual(progress["notice_message_id"], 99)
        self.assertEqual(progress["total_items"], 3)
        self.assertIsNone(await store.get_recovery_progress("missing.1"))

    async def test_delivery_settlement_updates_progress_once(self):
        store = self.stores.received_media
        for index, outcome in enumerate(("failed", "uncertain", "sent"), 1):
            key = f"settlement.{index}"
            await store.record_recovery_progress(key, 7, 99, 3)
            item = media(f"settle-{index}", index)
            item["_delivery"] = dict(id=key, runway_id=33, receiver_id=7, minutes=5, deadline=NOW + 3600)
            await store.reserve_backup(33, 44, item)
            self.assertTrue(await store.settle_delivery(key, outcome, "waiting"))
            self.assertFalse(await store.settle_delivery(key, outcome, "waiting"))
        progress = await store.get_recovery_progress("settlement.1")
        self.assertEqual((progress["succeeded"], progress["failed"], progress["pending"]), (1, 2, 0))

    async def test_exposes_all_six_store_contracts(self):
        self.assertIsInstance(self.stores.batches, BatchStore)
        self.assertIsInstance(self.stores.batch_views, BatchViewStore)
        self.assertIsInstance(self.stores.received_media, ReceivedMediaStore)
        self.assertIsInstance(self.stores.shared_invite_links, SharedInviteLinkStore)
        self.assertIsNone(await self.stores.users.get(1))
        self.assertFalse(await self.stores.blacklist.is_blocked(1))

    async def test_batch_upsert_and_discussion_location(self):
        batches = self.stores.batches
        await batches.upsert_channel_location(
            "batch-a", -100, 10, "first", "tag", 99,
            no_forward=True, if_spoiler=True, anonymous=False,
            flash_seconds=30, valid_until="20270101000000",
        )
        self.assertTrue(await batches.update_discussion_location(-100, 10, -200, 20))
        first = await batches.get("batch-a")
        self.assertEqual(first["discussion_chat_id"], -200)
        self.assertTrue(first["no_forward"])
        self.assertFalse(first["anonymous"])

        await batches.upsert_channel_location("batch-a", -100, 10, "updated")
        self.assertEqual(await batches.get_discussion_location(-100, 10), (-200, 20))
        await batches.upsert_channel_location("batch-a", -101, 11, "moved")
        self.assertEqual(await batches.get_discussion_location(-101, 11), (None, None))
        self.assertFalse(await batches.update_discussion_location(-999, 1, -200, 1))

    async def test_batch_count_by_uploader(self):
        batches = self.stores.batches
        await batches.upsert_channel_location("batch-a", -100, 1, uploader_user_id=42)
        await batches.upsert_channel_location("batch-b", -100, 2, uploader_user_id=42)
        await batches.upsert_channel_location("batch-c", -100, 3, uploader_user_id=7)

        self.assertEqual(await batches.count_by_uploader(42), 2)
        self.assertEqual(await batches.count_by_uploader(7), 1)
        self.assertEqual(await batches.count_by_uploader(99), 0)

    async def test_batch_views_are_unique_and_hot_query_joins_batch(self):
        await self.stores.batches.upsert_channel_location("popular", -100, 1, "Popular")
        await self.stores.batches.upsert_channel_location("other", -100, 2, "Other")
        self.assertTrue(await self.stores.batch_views.record("popular", 1))
        self.assertFalse(await self.stores.batch_views.record("popular", 1))
        self.assertTrue(await self.stores.batch_views.record("popular", 2))
        self.assertTrue(await self.stores.batch_views.record("other", 1))
        self.assertEqual(
            await self.stores.batch_views.get_hot_batches(days=7, limit=10),
            [("popular", "Popular", 2), ("other", "Other", 1)],
        )

    async def test_single_media_claim_updates_empty_reusable_id(self):
        store = self.stores.received_media
        self.assertTrue(await store.claim("one", "file-one", "video", 1, -100, 10))
        self.assertFalse(await store.claim("one", "new-file", "video", 2, -100, 11))
        self.assertFalse(await store.is_accepted("one"))
        self.assertTrue(await store.release_pending("one", -100, 10))
        self.assertFalse(await store.release_pending("one", -100, 10))

    async def test_get_media_record_by_identity_includes_storage_location(self):
        store = self.stores.received_media
        await store.claim("stored", "stored-file-id", "video", 1, -100, 10)
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("""
                UPDATE received_media
                SET media_type=$1, media_id=$2, bot_id=$3,
                    storage_chat_id=$4, storage_message_id=$5
                WHERE file_unique_id=$6
            """, "document", 123, 456, 789, 1011, "stored")

        records = await store.get_by_media_identity("document", 123)

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["file_unique_id"], "stored")
        self.assertEqual(records[0]["storage_chat_id"], 789)
        self.assertEqual(records[0]["storage_message_id"], 1011)
        self.assertEqual(await store.get_by_media_identity("document", 999), [])

    async def test_batch_claim_conflict_rolls_back_all_new_rows(self):
        store = self.stores.received_media
        self.assertEqual(await store.claim_batch([media("taken", 1)], 1, "old"), [])
        conflicts = await store.claim_batch(
            [media("fresh", 2), media("taken", 3)], 2, "new"
        )
        self.assertEqual(conflicts, ["taken"])
        self.assertEqual(await store.get_batch_ids(["fresh", "taken"]), {"taken": "old"})

    async def test_concurrent_batch_claim_has_one_winner(self):
        store = self.stores.received_media
        results = await asyncio.gather(
            store.claim_batch([media("race", 1)], 1, "batch-a"),
            store.claim_batch([media("race", 1)], 2, "batch-b"),
        )
        self.assertEqual(sorted(results), [[], ["race"]])
        self.assertIn((await store.get_batch_ids(["race"]))["race"], {"batch-a", "batch-b"})

    async def test_accept_lookup_and_release_batch(self):
        store = self.stores.received_media
        self.assertEqual(
            await store.claim_batch([media("a", 2), media("b", 1)], 1, "batch"), []
        )
        self.assertEqual(await store.accept_batch(["a"], "batch"), 1)
        self.assertTrue(await store.is_accepted("a"))
        items = await store.get_media_by_batch_id("batch")
        self.assertEqual([item["file_unique_id"] for item in items], ["b", "a"])
        self.assertEqual(await store.release_pending_batch("batch"), 1)
        self.assertEqual(await store.get_batch_ids(["a", "b"]), {"a": "batch"})

    async def test_accepted_lookup_expires_after_thirty_days(self):
        store = self.stores.received_media
        await store.claim_batch([media("recent", 1)], 1, "batch")
        await store.accept_batch(["recent"], "batch")
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 30 * 24 * 60 * 60):
            self.assertTrue(await store.is_accepted("recent"))
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 30 * 24 * 60 * 60 + 1):
            self.assertFalse(await store.is_accepted("recent"))

    async def test_expired_accepted_media_can_be_reaccepted_with_new_timestamp(self):
        store = self.stores.received_media
        await store.claim_batch([media("repeat", 1)], 1, "old")
        await store.accept_batch(["repeat"], "old")
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 30 * 24 * 60 * 60):
            self.assertEqual(await store.claim_batch([media("repeat", 2)], 2, "boundary"), ["repeat"])
        renewed_at = NOW + 30 * 24 * 60 * 60 + 1
        with patch("utils.airport_async_stores.time.time", return_value=renewed_at):
            self.assertEqual(await store.claim_batch([media("repeat", 2)], 2, "new"), [])
            self.assertEqual(await store.claim_batch([media("repeat", 3)], 3, "concurrent"), ["repeat"])
            self.assertEqual(await store.accept_batch(["repeat"], "new"), 1)
            self.assertTrue(await store.is_accepted("repeat"))
        async with self.stores._database.transaction() as conn:
            row = await conn.fetchrow("SELECT * FROM received_media WHERE file_unique_id=$1", "repeat")
        self.assertEqual(row["accepted_at"], renewed_at)
        self.assertEqual(row["batch_id"], "new")

    async def test_conflict_rolls_back_expired_media_reclaim(self):
        store = self.stores.received_media
        await store.claim_batch([media("expired", 1)], 1, "old")
        await store.accept_batch(["expired"], "old")
        with patch("utils.airport_async_stores.time.time", return_value=NOW + 31 * 24 * 60 * 60):
            await store.claim_batch([media("recent", 2)], 2, "recent-batch")
            await store.accept_batch(["recent"], "recent-batch")
            self.assertEqual(await store.claim_batch(
                [media("expired", 3), media("recent", 4)], 3, "mixed"), ["recent"])
        async with self.stores._database.transaction() as conn:
            row = await conn.fetchrow("SELECT * FROM received_media WHERE file_unique_id=$1", "expired")
        self.assertEqual((row["batch_id"], row["accepted_at"], row["status"]), ("old", NOW, "accepted"))

    async def test_taohua_finalization_is_atomic_when_claim_is_missing(self):
        store = self.stores.received_media
        self.assertEqual(
            await store.claim_batch([media("actual", 1)], 7, "atomic"), []
        )

        with self.assertRaisesRegex(RuntimeError, "claimed received_media"):
            await self.stores.finalize_taohua_upload(
                batch_id="atomic",
                file_unique_id="missing",
                channel_chat_id=-100,
                channel_message_id=10,
                batch_content="content",
                uploader_user_id=7,
            )

        self.assertIsNone(await self.stores.batches.get("atomic"))
        self.assertFalse(await store.is_accepted("actual"))
        self.assertEqual(
            await store.get_batch_ids(["actual"]), {"actual": "atomic"}
        )

    async def test_release_pending_many_and_stale_cleanup(self):
        store = self.stores.received_media
        await store.claim_batch([media("a", 1), media("b", 2)], 1, "batch")
        self.assertEqual(await store.release_pending_many(["a", "a", "missing"]), 1)
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute(
                "UPDATE received_media SET created_at = $1 WHERE file_unique_id = $2",
                NOW - store.PENDING_RETENTION_SECONDS - 1, "b",
            )
        self.assertEqual(await store.cleanup_stale_pending(), 1)

    async def test_shared_invite_link_lifecycle(self):
        links = self.stores.shared_invite_links
        self.assertIsNone(await links.get("airport"))
        saved = await links.save("airport", -100, "https://t.me/+one", "Airport", 123)
        self.assertEqual(saved.created_at, 123)
        self.assertEqual(saved.validated_at, NOW)
        updated = await links.set_chat_id("airport", -200)
        self.assertEqual(updated.chat_id, -200)
        self.assertEqual(updated.invite_link, "https://t.me/+one")
        await links.mark_validated("airport")
        self.assertTrue(await links.delete("airport"))
        self.assertFalse(await links.delete("airport"))

    async def test_backup_claim_is_atomic_and_receipts_preserve_all_locations(self):
        store = self.stores.received_media
        item = media("a", 12)
        await store.claim_batch([item], 7, "old")
        self.assertEqual(await store.claim_batch([media("b", 3), item], 7, "new", backup_route=(33, 44)), ["a"])
        self.assertIsNone(await store.reserve_backup(33, 44))
        async with self.stores._database.transaction(write=True) as conn:
            await conn.execute("UPDATE received_media SET storage_chat_id=33, storage_message_id=9")
        job = await store.reserve_backup(33, 44, item)
        self.assertTrue((await store.reserve_backup(33, 44, item))["lookup_only"])
        await store.complete_backup(job, 33, 12)
        self.assertEqual(await store.get_backup_receipt(job["receipt_tag"]), (33, 12))
        second = await store.reserve_backup(33, 44, item)
        await store.complete_backup(second, 33, 22)
        await store.complete_backup(second, 33, 22)
        self.assertEqual(set(await store.get_backup_locations("a", 44)), {(33, 9), (33, 12), (33, 22)})
        self.assertNotIn((33, 22), await store.get_backup_locations("a", 55))

    async def test_closed_bundle_rejects_every_store(self):
        await self.stores.close()
        with self.assertRaisesRegex(RuntimeError, "closed"):
            await self.stores.batches.get("x")
        with self.assertRaisesRegex(RuntimeError, "closed"):
            await self.stores.received_media.is_accepted("x")


class SQLiteAirportStoreTests(AirportStoreContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.clock = patch("utils.airport_async_stores.time.time", return_value=NOW)
        self.clock.start()
        self.addCleanup(self.clock.stop)
        self.path = Path(self.directory.name) / "airport.sqlite3"
        self.stores = await create_airport_stores(backend="sqlite", sqlite_path=self.path)
        self.addAsyncCleanup(self.stores.close)

    async def test_startup_repairs_missing_bot_tables_and_indexes(self):
        await self.stores.close()
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("INSERT INTO users (user_id, created_at, updated_at) VALUES (1, 1, 1)")
            conn.execute("DROP TABLE managed_bots")
            conn.execute("DROP INDEX idx_users_group_id")
        async with await create_airport_stores(backend="sqlite", sqlite_path=self.path):
            pass
        # A second startup must preserve existing data and succeed without conflicts.
        async with await create_airport_stores(backend="sqlite", sqlite_path=self.path):
            pass
        with closing(sqlite3.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT credit, group_id FROM users WHERE user_id=1").fetchone(), (10, 0))
            for table, expected in (
                ("users", {"idx_users_group_id"}),
                ("managed_bots", {"idx_managed_bots_user_id", "idx_managed_bots_user_status",
                                  "idx_managed_bots_status", "idx_managed_bots_category",
                                  "idx_managed_bots_username"}),
            ):
                indexes = {row[1] for row in conn.execute(f"PRAGMA index_list({table})")}
                self.assertTrue(expected <= indexes)

    async def test_startup_adds_missing_managed_bot_group_id(self):
        await self.stores.close()
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("ALTER TABLE managed_bots DROP COLUMN bot_group_id")
            conn.execute("""INSERT INTO managed_bots
                (bot_id, bot_token, bot_username, created_at, updated_at)
                VALUES (2, 'test-token', 'test_bot', 1, 1)""")
        async with await create_airport_stores(backend="sqlite", sqlite_path=self.path):
            pass
        with closing(sqlite3.connect(self.path)) as conn, conn:
            self.assertEqual(conn.execute("SELECT bot_group_id FROM managed_bots").fetchone(), (0,))
            conn.execute("UPDATE managed_bots SET bot_group_id=1000")
        async with await create_airport_stores(backend="sqlite", sqlite_path=self.path):
            pass
        with closing(sqlite3.connect(self.path)) as conn:
            self.assertEqual(conn.execute("SELECT bot_group_id FROM managed_bots").fetchone(), (1000,))
            for invalid in (-1, 1001, None):
                with self.subTest(invalid=invalid), self.assertRaises(sqlite3.IntegrityError):
                    conn.execute("UPDATE managed_bots SET bot_group_id=?", (invalid,))

    async def test_startup_renames_bot_group_without_changing_user_group(self):
        await self.stores.close()
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("INSERT INTO users (user_id, group_id, created_at, updated_at) VALUES (1, 8, 1, 1)")
            conn.execute("""INSERT INTO managed_bots
                (bot_id, user_id, bot_token, bot_username, created_at, updated_at, bot_group_id)
                VALUES (2, 1, 'test-token', 'test_bot', 1, 1, 42)""")
            conn.execute("ALTER TABLE managed_bots RENAME COLUMN bot_group_id TO group_id")
        for _ in range(2):
            async with await create_airport_stores(backend="sqlite", sqlite_path=self.path):
                pass
        with closing(sqlite3.connect(self.path)) as conn:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(managed_bots)")}
            self.assertNotIn("group_id", columns)
            self.assertEqual(conn.execute("SELECT bot_group_id FROM managed_bots").fetchone(), (42,))
            self.assertEqual(conn.execute("SELECT group_id FROM users").fetchone(), (8,))
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE managed_bots SET bot_group_id=1001")

    async def test_managed_bot_schema_defaults_checks_and_foreign_key(self):
        with closing(sqlite3.connect(self.path)) as conn, conn:
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("INSERT INTO users (user_id, created_at, updated_at) VALUES (1, 1, 1)")
            conn.execute("""INSERT INTO managed_bots
                (bot_id, user_id, bot_token, bot_username, created_at, updated_at)
                VALUES (2, 1, 'test-token', 'test_bot', 1, 1)""")
            self.assertEqual(conn.execute("SELECT bot_status, bot_category FROM managed_bots").fetchone(), ('free', None))
            self.assertEqual(conn.execute("SELECT bot_group_id FROM managed_bots").fetchone(), (0,))
            for invalid in (-1, 1001, None):
                with self.subTest(invalid=invalid), self.assertRaises(sqlite3.IntegrityError):
                    conn.execute("UPDATE managed_bots SET bot_group_id=?", (invalid,))
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE users SET credit=-1")
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute("UPDATE managed_bots SET bot_status='invalid'")
            conn.execute("UPDATE users SET user_id=3 WHERE user_id=1")
            self.assertEqual(conn.execute("SELECT user_id FROM managed_bots").fetchone(), (3,))
            conn.execute("DELETE FROM users WHERE user_id=3")
            self.assertEqual(conn.execute("SELECT user_id FROM managed_bots").fetchone(), (None,))

    async def test_confirmed_backup_survives_restart_and_expired_lease(self):
        store = self.stores.received_media
        await store.claim_batch([media("a", 12)], 7, "batch", backup_route=(33, 44))
        await store.accept_batch(["a"], "batch")
        job = await store.reserve_backup(33, 44)
        await self.stores.close()
        async with await create_airport_stores(backend="sqlite", sqlite_path=self.path) as reopened:
            store = reopened.received_media
            self.assertIsNone(await store.reserve_backup(33, 44))
            with patch("utils.airport_async_stores.time.time", return_value=NOW + 301):
                self.assertIsNone(await store.reserve_backup(33, 55))
                retry = await store.reserve_backup(33, 44)
                self.assertEqual((retry["receipt_tag"], retry["first_attempt"]), (job["receipt_tag"], 0))
                self.assertFalse(await store.begin_backup_send(job))
                self.assertTrue(await store.begin_backup_send(retry))
                await store.complete_backup(retry, 33, 99)
                self.assertIsNone(await store.reserve_backup(33, 44))
                self.assertEqual(await store.get_backup_locations("a", 44), [(33, 99)])

    async def test_reopens_legacy_airport_schema_and_adds_optional_columns(self):
        await self.stores.close()
        legacy = Path(self.directory.name) / "legacy.sqlite3"
        with closing(sqlite3.connect(legacy)) as conn, conn:
            conn.execute("CREATE TABLE batch (batch_id TEXT PRIMARY KEY, channel_chat_id INTEGER NOT NULL, channel_message_id INTEGER NOT NULL, discussion_chat_id INTEGER, discussion_message_id INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE(channel_chat_id, channel_message_id))")
            conn.execute("CREATE TABLE received_media (file_unique_id TEXT PRIMARY KEY, file_type TEXT NOT NULL, first_user_id INTEGER NOT NULL, source_chat_id INTEGER NOT NULL, source_message_id INTEGER NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL)")
        async with await create_airport_stores(backend="sqlite", sqlite_path=legacy) as stores:
            await stores.batches.upsert_channel_location("legacy", -100, 1, "works")
            self.assertEqual((await stores.batches.get("legacy"))["batch_content"], "works")
            self.assertTrue(await stores.received_media.claim("file", "id", "video", 1, -100, 1))

    async def test_restore_repairs_all_six_table_schemas(self):
        snapshot = Path(self.directory.name) / "snapshot.sqlite3"
        with closing(sqlite3.connect(snapshot)) as conn, conn:
            conn.execute("CREATE TABLE user_expire (user_id INTEGER PRIMARY KEY, expire_timestamp INTEGER NOT NULL, update_timestamp INTEGER NOT NULL)")
            conn.execute("INSERT INTO user_expire VALUES (1, ?, ?)", (NOW + 60, NOW))
            conn.execute("CREATE TABLE batch (batch_id TEXT PRIMARY KEY, channel_chat_id INTEGER NOT NULL, channel_message_id INTEGER NOT NULL, discussion_chat_id INTEGER, discussion_message_id INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, UNIQUE(channel_chat_id, channel_message_id))")
            conn.execute("CREATE TABLE received_media (file_unique_id TEXT PRIMARY KEY, file_type TEXT NOT NULL, first_user_id INTEGER NOT NULL, source_chat_id INTEGER NOT NULL, source_message_id INTEGER NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL)")
        async with self.stores.sqlite_restore_session() as restore:
            await restore(snapshot)
        self.assertEqual((await self.stores.users.get(1)).group_message_timestamp, 0)
        await self.stores.batches.upsert_channel_location("restored", -100, 1, "works")
        self.assertEqual((await self.stores.batches.get("restored"))["batch_content"], "works")
        self.assertTrue(await self.stores.received_media.claim("file", "id", "video", 1, -100, 1))

    async def test_async_sqlite_schema_remains_readable_by_legacy_stores(self):
        await self.stores.batches.upsert_channel_location("batch", -100, 1, "content")
        await self.stores.batch_views.record("batch", 1)
        await self.stores.received_media.claim_batch([media("file", 1)], 1, "batch")
        await self.stores.shared_invite_links.save("airport", -100, "link", "Airport")
        await self.stores.close()

        batches = LegacyBatchStore(self.path)
        views = LegacyBatchViewStore(self.path)
        received = LegacyReceivedMediaStore(self.path)
        links = LegacyInviteLinkStore(self.path)
        try:
            self.assertEqual(batches.get("batch")["batch_content"], "content")
            self.assertEqual(views.get_hot_batches(), [("batch", "content", 1)])
            self.assertEqual(received.get_batch_ids(["file"]), {"file": "batch"})
            self.assertEqual(links.get("airport").chat_id, -100)
        finally:
            batches.close()
            views.close()
            received.close()
            links.close()


@unittest.skipUnless(
    TEST_POSTGRES_DSN,
    "Set ASYNC_STORES_TEST_POSTGRES_DSN to run PostgreSQL airport contract tests",
)
class PostgresAirportStoreTests(AirportStoreContract, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        import asyncpg

        self.clock = patch("utils.airport_async_stores.time.time", return_value=NOW)
        self.clock.start()
        self.addCleanup(self.clock.stop)
        schema = "airport_stores_test_" + uuid4().hex
        admin = await asyncpg.connect(TEST_POSTGRES_DSN)
        self.addAsyncCleanup(admin.close)

        async def drop_schema():
            await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')

        await admin.execute(f'CREATE SCHEMA "{schema}"')
        self.addAsyncCleanup(drop_schema)
        url = urlsplit(TEST_POSTGRES_DSN)
        query = [(key, value) for key, value in parse_qsl(url.query) if key != "search_path"]
        query.append(("search_path", schema))
        dsn = urlunsplit(url._replace(query=urlencode(query)))
        self.stores = await create_airport_stores(
            backend="postgresql", database_url=dsn
        )
        self.addAsyncCleanup(self.stores.close)


if __name__ == "__main__":
    unittest.main()
