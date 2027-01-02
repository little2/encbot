import asyncio
from datetime import datetime, timezone
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telethon import errors, functions, types

import telethon_userbot
from telethon_userbot import TelethonUserbot
from utils.chat_membership import BotKickedError, UserbotRestrictedError


class TelethonUserbotTests(unittest.TestCase):
    def test_first_private_chat_sends_start_once_across_concurrent_checks(self):
        async def run_case():
            history = []
            peer = types.InputPeerUser(201, 999)

            async def send(destination, text):
                await asyncio.sleep(0)
                history.append(text)

            with patch.object(telethon_userbot, "TelegramClient"):
                userbot = TelethonUserbot(1, "hash", "./test.session", AsyncMock())
            userbot.client.get_input_entity = AsyncMock(return_value=peer)
            userbot.client.get_messages = AsyncMock(side_effect=lambda *args, **kwargs: history.copy())
            userbot.client.send_message = AsyncMock(side_effect=send)
            results = await asyncio.gather(
                userbot.start_bot_if_needed(201, "tower_bot"),
                userbot.start_bot_if_needed(201, "tower_bot"),
            )
            self.assertCountEqual(results, [True, False])
            userbot.client.send_message.assert_awaited_once_with(peer, "/start")
            userbot.client.get_messages.assert_awaited_with(peer, limit=1)

            history[:] = ["an earlier private message"]
            self.assertFalse(await userbot.start_bot_if_needed(201, "tower_bot"))
            userbot.client.get_messages.side_effect = ConnectionError("offline")
            with self.assertRaises(ConnectionError):
                await userbot.start_bot_if_needed(201, "tower_bot")
            userbot.client.send_message.assert_awaited_once()

        asyncio.run(run_case())

    def test_configured_bot_username_resolves_to_verified_bot_id(self):
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        userbot.client = SimpleNamespace(get_entity=AsyncMock(return_value=types.User(id=201, bot=True)))
        self.assertEqual(asyncio.run(userbot.resolve_bot_id("@example_bot")), 201)
        userbot.client.get_entity.assert_awaited_once_with("@example_bot")
        userbot.client.get_entity.return_value = types.User(id=202, bot=False)
        with self.assertRaisesRegex(ValueError, "is not a bot"):
            asyncio.run(userbot.resolve_bot_id("human"))

    def test_serialized_session_uses_string_session(self):
        resolved = object()
        with patch.object(telethon_userbot, "StringSession", return_value=resolved) as factory:
            result = TelethonUserbot._resolve_session("serialized-session-value")

        self.assertIs(result, resolved)
        factory.assert_called_once_with("serialized-session-value")

    def test_file_session_creates_parent_directory(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            session_path = Path(temp_dir) / "sessions" / "userbot"

            result = TelethonUserbot._resolve_session(str(session_path))

            self.assertEqual(result, str(session_path))
            self.assertTrue(session_path.parent.is_dir())

    def test_user_id_is_available_even_if_startup_notification_fails(self):
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        userbot.phone = ""
        userbot.user_id = None
        userbot.client = SimpleNamespace(
            start=AsyncMock(),
            get_me=AsyncMock(return_value=SimpleNamespace(id=123, bot=False, username="test_user")),
            send_message=AsyncMock(side_effect=RuntimeError("unavailable")),
            run_until_disconnected=AsyncMock(),
            disconnect=AsyncMock(),
        )

        login_state = []

        async def observe():
            login_state.append((userbot.user_id, userbot.client.send_message.await_count))

        ready = AsyncMock(side_effect=observe)
        asyncio.run(userbot.run(notify_bot="@example_bot", on_ready=ready))

        ready.assert_awaited_once_with()
        userbot.client.send_message.assert_awaited_once_with("@example_bot", "/start")
        userbot.client.run_until_disconnected.assert_awaited_once_with()
        self.assertEqual(login_state, [(123, 0)])
        self.assertIsNone(userbot.user_id)
        self.assertEqual(userbot.account_user_id, 123)
        userbot.client.disconnect.assert_awaited_once_with()

    def test_forward_stored_message_returns_destination_message_id(self):
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        userbot.client = SimpleNamespace(
            get_input_entity=AsyncMock(return_value=-100123),
            forward_messages=AsyncMock(return_value=SimpleNamespace(id=987)),
        )

        result = asyncio.run(
            userbot.forward_stored_message(-100123, 456, "@receiving_bot")
        )

        self.assertEqual(result, 987)
        userbot.client.forward_messages.assert_awaited_once_with(
            entity="@receiving_bot",
            messages=456,
            from_peer=-100123,
        )

    def test_forward_stored_message_can_reply_to_original_request_with_media(self):
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        document = types.Document(id=987, access_hash=1, file_reference=b"", date=None,
                                 mime_type="video/mp4", size=50, dc_id=1, attributes=[])
        source_message = SimpleNamespace(
            id=456,
            media=types.MessageMediaDocument(document=document),
        )
        userbot.client = SimpleNamespace(
            get_input_entity=AsyncMock(return_value=-100123),
            get_messages=AsyncMock(return_value=source_message),
            forward_messages=AsyncMock(),
            send_message=AsyncMock(return_value=SimpleNamespace(id=988)),
        )

        result = asyncio.run(
            userbot.forward_stored_message(
                -100123,
                456,
                "@receiving_bot",
                require_media=True,
                reply_to_message_id=123,
            )
        )

        self.assertEqual(result, 988)
        userbot.client.send_message.assert_awaited_once_with(
            "@receiving_bot",
            file=source_message,
            reply_to=123,
        )
        userbot.client.forward_messages.assert_not_awaited()

    def test_group_member_ids_exclude_bots_deleted_accounts_and_duplicates(self):
        async def run_case():
            userbot = TelethonUserbot.__new__(TelethonUserbot)
            userbot.user_id = 3

            async def participants(peer):
                self.assertEqual(peer, "resolved-group")
                for participant in (
                    SimpleNamespace(id=3, bot=False, deleted=False),
                    SimpleNamespace(id=1, bot=False, deleted=False),
                    SimpleNamespace(id=3, bot=False, deleted=False),
                    SimpleNamespace(id=4, bot=True, deleted=False),
                    SimpleNamespace(id=5, bot=False, deleted=True),
                ):
                    yield participant

            userbot._resolve_chat = AsyncMock(return_value="resolved-group")
            userbot.client = SimpleNamespace(iter_participants=participants)

            self.assertEqual(
                await userbot.get_group_member_ids(-100123, "test_group"),
                [1],
            )
            userbot._resolve_chat.assert_awaited_once_with(-100123, "test_group")

        asyncio.run(run_case())

    def test_join_chat_imports_generated_private_invite(self):
        async def run_case():
            userbot = TelethonUserbot.__new__(TelethonUserbot)
            userbot.client = AsyncMock()

            await userbot.join_chat("https://t.me/+temporary-hash")

            request = userbot.client.await_args.args[0]
            self.assertIsInstance(
                request,
                telethon_userbot.functions.messages.ImportChatInviteRequest,
            )
            self.assertEqual(request.hash, "temporary-hash")

        asyncio.run(run_case())

    def test_bot_promotion_in_groups_and_channels(self):
        bot = types.InputPeerUser(101, 99)
        basic_group = types.InputPeerChat(42)
        channel = types.InputPeerChannel(42, 77)
        cases = (
            (basic_group, False, "missing", functions.messages.AddChatUserRequest),
            (channel, False, "missing", functions.channels.InviteToChannelRequest),
            (channel, False, "member", None),
            (channel, True, "missing", None),
            (channel, False, "admin", None),
        )
        for chat, broadcast, status, invite_type in cases:
            with self.subTest(chat=type(chat).__name__, broadcast=broadcast, status=status):
                userbot = TelethonUserbot.__new__(TelethonUserbot)
                userbot._resolve_chat = AsyncMock(side_effect=[chat, bot])
                client = userbot.client = AsyncMock()
                if status == "missing":
                    client.get_permissions.side_effect = errors.UserNotParticipantError(None)
                else:
                    client.get_permissions.return_value = SimpleNamespace(
                        is_admin=status == "admin", has_left=False, participant=None,
                    )
                client.get_entity.return_value = SimpleNamespace(
                    creator=False, broadcast=broadcast,
                    admin_rights=types.ChatAdminRights(add_admins=True, invite_users=True, post_messages=True),
                )

                asyncio.run(userbot.ensure_bot_admin(-42, 101, "example_bot"))

                requests = [call.args[0] for call in client.await_args_list]
                if invite_type is not None:
                    invite = requests.pop(0)
                    self.assertIsInstance(invite, invite_type)
                    if isinstance(chat, types.InputPeerChat):
                        self.assertEqual((invite.chat_id, invite.user_id), (chat.chat_id, bot))
                    else:
                        self.assertEqual((invite.channel, invite.users), (chat, [bot]))
                if status == "admin":
                    self.assertFalse(requests)
                    client.edit_admin.assert_not_awaited()
                elif isinstance(chat, types.InputPeerChat):
                    self.assertFalse(requests)
                    client.edit_admin.assert_awaited_once_with(chat, bot, is_admin=True)
                else:
                    promote, = requests
                    self.assertIsInstance(promote, functions.channels.EditAdminRequest)
                    self.assertEqual((promote.channel, promote.user_id), (chat, bot))
                    self.assertEqual(bool(promote.admin_rights.post_messages), broadcast)
                    self.assertTrue(promote.admin_rights.invite_users)
                    self.assertFalse(promote.admin_rights.add_admins)
                    self.assertFalse(promote.admin_rights.ban_users)

    def test_userbot_without_promotion_rights_reports_failure(self):
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        userbot._resolve_chat = AsyncMock(side_effect=[
            types.InputPeerChannel(42, 77), types.InputPeerUser(101, 99),
        ])
        client = userbot.client = AsyncMock()
        client.get_permissions.side_effect = errors.UserNotParticipantError(None)
        client.get_entity.return_value = SimpleNamespace(creator=False, admin_rights=None)
        with self.assertRaises(PermissionError):
            asyncio.run(userbot.ensure_bot_admin(-1000000000042, 101, "example_bot"))
        client.assert_not_awaited()

    def test_spam_restriction_during_invite_or_promotion_has_actionable_error(self):
        for needs_invite in (True, False):
            with self.subTest(needs_invite=needs_invite):
                userbot = TelethonUserbot.__new__(TelethonUserbot)
                userbot._resolve_chat = AsyncMock(side_effect=[
                    types.InputPeerChannel(42, 77), types.InputPeerUser(101, 99),
                ])
                client = userbot.client = AsyncMock()
                if needs_invite:
                    client.get_permissions.side_effect = errors.UserNotParticipantError(None)
                else:
                    client.get_permissions.return_value = SimpleNamespace(
                        is_admin=False, has_left=False, participant=None,
                    )
                client.get_entity.return_value = SimpleNamespace(
                    creator=True, admin_rights=None, broadcast=False,
                )
                restricted = errors.UserRestrictedError(None)
                client.side_effect = restricted
                with self.assertRaises(UserbotRestrictedError) as caught:
                    asyncio.run(userbot.ensure_bot_admin(-1000000000042, 101, "example_bot"))
                self.assertIs(caught.exception.__cause__, restricted)
                self.assertIn("@SpamBot", str(caught.exception))
                client.assert_awaited_once()

    def test_userbot_stops_when_membership_or_invitation_reports_a_ban(self):
        chat = types.InputPeerChannel(42, 77)
        bot = types.InputPeerUser(101, 99)
        banned = types.ChannelParticipantBanned(
            peer=types.PeerUser(bot.user_id), kicked_by=1, date=datetime.now(timezone.utc),
            banned_rights=types.ChatBannedRights(until_date=None, view_messages=True),
        )
        for ban_visible in (True, False):
            with self.subTest(ban_visible=ban_visible):
                userbot = TelethonUserbot.__new__(TelethonUserbot)
                userbot._resolve_chat = AsyncMock(side_effect=[chat, bot])
                client = userbot.client = AsyncMock()
                if ban_visible:
                    client.get_permissions.return_value = SimpleNamespace(is_admin=False, participant=banned)
                else:
                    client.get_permissions.side_effect = errors.UserNotParticipantError(None)
                    client.get_entity.return_value = SimpleNamespace(creator=True, admin_rights=None, broadcast=False)
                    client.side_effect = errors.UserKickedError(None)
                with self.assertRaisesRegex(BotKickedError, "機器人已被封鎖，需要更換機器人"):
                    asyncio.run(userbot.ensure_bot_admin(-1000000000042, 101, "example_bot"))
                if ban_visible:
                    client.assert_not_awaited()
                else:
                    client.assert_awaited_once()
                    self.assertIsInstance(client.await_args.args[0], functions.channels.InviteToChannelRequest)

    def test_history_reconciliation_uses_only_matching_incoming_media_since_upload(self):
        async def run():
            userbot = TelethonUserbot.__new__(TelethonUserbot)
            async def history(peer):
                self.assertEqual(peer, 101)
                for sender, outgoing, caption, timestamp, message_id in (
                    (101, True, "tag", 110, 6), (102, False, "tag", 109, 5),
                    (101, False, "other", 108, 4), (101, False, "tag", 102, 3),
                ):
                    yield SimpleNamespace(date=datetime.fromtimestamp(timestamp, timezone.utc), out=outgoing,
                                          sender_id=sender, raw_text=caption, media=object(), chat_id=101, id=message_id)
            userbot.client = SimpleNamespace(get_input_entity=AsyncMock(return_value=101), iter_messages=history)
            self.assertEqual(await userbot.find_bot_upload(101, "tower", "tag", None, 100), (101, 3))
            self.assertIsNone(await userbot.find_bot_upload(101, "tower", "tag", None, 106))
        asyncio.run(run())


    def test_deleted_message_is_distinct_from_forwarding_errors(self):
        userbot = TelethonUserbot.__new__(TelethonUserbot)
        forward = AsyncMock(side_effect=telethon_userbot.errors.MessageIdInvalidError(request=None))
        userbot.client = SimpleNamespace(
            get_input_entity=AsyncMock(return_value=101), forward_messages=forward,
        )
        with self.assertRaises(FileNotFoundError):
            asyncio.run(userbot.forward_stored_message(101, 17, "@receiving_bot"))
        forward.side_effect = ConnectionError("offline")
        with self.assertRaises(ConnectionError):
            asyncio.run(userbot.forward_stored_message(101, 17, "@receiving_bot"))

    def test_missing_source_entity_is_resolved_from_dialogs(self):
        async def run_case():
            peer = telethon_userbot.types.InputPeerUser(101, 999)
            userbot = TelethonUserbot.__new__(TelethonUserbot)

            async def dialogs():
                yield SimpleNamespace(id=42, input_entity=object())
                yield SimpleNamespace(id=101, input_entity=peer)

            userbot.client = SimpleNamespace(
                get_input_entity=AsyncMock(side_effect=ValueError("not cached")),
                iter_dialogs=dialogs,
                forward_messages=AsyncMock(return_value=SimpleNamespace(id=987)),
            )
            result = await userbot.forward_stored_message(101, 17, "@receiving_bot")
            self.assertEqual(result, 987)
            userbot.client.forward_messages.assert_awaited_once_with(
                entity="@receiving_bot", messages=17, from_peer=peer,
            )

        asyncio.run(run_case())

    def test_missing_source_entity_can_use_current_bot_username(self):
        async def run_case():
            peer = telethon_userbot.types.InputPeerUser(101, 999)
            userbot = TelethonUserbot.__new__(TelethonUserbot)
            userbot.client = SimpleNamespace(
                get_input_entity=AsyncMock(side_effect=[ValueError("not cached"), peer]),
                forward_messages=AsyncMock(return_value=SimpleNamespace(id=987)),
            )
            result = await userbot.forward_stored_message(
                101, 17, "@receiving_bot", source_username="example_bot",
            )
            self.assertEqual(result, 987)
            userbot.client.forward_messages.assert_awaited_once_with(
                entity="@receiving_bot", messages=17, from_peer=peer,
            )

        asyncio.run(run_case())

    def test_missing_source_entity_without_dialog_is_explicit(self):
        async def run_case():
            userbot = TelethonUserbot.__new__(TelethonUserbot)

            async def dialogs():
                if False:
                    yield

            userbot.client = SimpleNamespace(
                get_input_entity=AsyncMock(side_effect=ValueError("not cached")),
                iter_dialogs=dialogs,
                forward_messages=AsyncMock(),
            )
            with self.assertRaisesRegex(ValueError, "cannot resolve chat ID 101"):
                await userbot.forward_stored_message(101, 17, "@receiving_bot")
            userbot.client.forward_messages.assert_not_awaited()

        asyncio.run(run_case())

    def test_missing_bot_entity_can_be_resolved_by_username(self):
        async def run_case():
            peer = telethon_userbot.types.InputPeerUser(101, 999)
            userbot = TelethonUserbot.__new__(TelethonUserbot)
            userbot.client = SimpleNamespace(
                get_input_entity=AsyncMock(side_effect=[ValueError("not cached"), peer]),
            )
            self.assertEqual(await userbot._resolve_chat(101, "example_bot"), peer)
            self.assertEqual(
                userbot.client.get_input_entity.await_args_list,
                [unittest.mock.call(101), unittest.mock.call("@example_bot")],
            )

        asyncio.run(run_case())

    def test_wrong_username_does_not_resolve_another_bot(self):
        async def run_case():
            userbot = TelethonUserbot.__new__(TelethonUserbot)
            userbot.client = SimpleNamespace(
                get_input_entity=AsyncMock(side_effect=[
                    ValueError("not cached"), telethon_userbot.types.InputPeerUser(102, 999),
                ]),
            )
            with self.assertRaisesRegex(ValueError, "101"):
                await userbot._resolve_chat(101, "wrong_bot")

        asyncio.run(run_case())

    def test_observe_upload_matches_the_message_in_the_userbots_private_chat(self):
        async def run_case(sticker_id):
            userbot = TelethonUserbot.__new__(TelethonUserbot)
            unrelated = SimpleNamespace(media=object(), raw_text="other", sticker=SimpleNamespace(id=99))
            incoming = SimpleNamespace(media=object(), raw_text="tag" if sticker_id is None else "",
                                       sticker=SimpleNamespace(id=42), chat_id=101, id=222)
            userbot.client = SimpleNamespace(
                add_event_handler=Mock(), remove_event_handler=Mock(),
                get_input_entity=AsyncMock(side_effect=ValueError("unresolvable old chat")),
                forward_messages=AsyncMock(return_value=SimpleNamespace(id=901)),
            )
            sticker_uid = telethon_userbot.TelegramFileId.document_unique_id(sticker_id) if sticker_id else None
            async with userbot.observe_bot_upload(101, "tag", sticker_uid) as receipt:
                receive = userbot.client.add_event_handler.call_args.args[0]
                event = SimpleNamespace(is_private=True, chat_id=101, sender_id=101, message=unrelated,
                                        id=222, input_chat=telethon_userbot.types.InputPeerUser(101, 900))
                await receive(event)
                self.assertFalse(receipt.done())
                event.message = incoming
                event.sender_id = 999
                await receive(event)
                self.assertFalse(receipt.done())
                event.sender_id = 101
                await receive(event)
                self.assertEqual(await receipt, (101, 222))
                await userbot.forward_stored_message(101, 222, "@runway")
                userbot.client.forward_messages.assert_awaited_once_with(
                    entity="@runway", messages=222, from_peer=event.input_chat,
                )
            userbot.client.remove_event_handler.assert_called_once_with(receive)
            userbot.client.get_input_entity.assert_not_awaited()

        for sticker_id in (None, 42):
            with self.subTest(sticker_id=sticker_id):
                asyncio.run(run_case(sticker_id))


if __name__ == "__main__":
    unittest.main()
