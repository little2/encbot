import ast
import asyncio
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, call
from utils.airport_recovery_log import RecoveryLog
from utils.airport_factory import FactoryRecovery, factory_targets, resolve_factory_id

SOURCE = Path(__file__).resolve().parents[1] / 'main_airport.py'


def load(name, ns):
    ns.setdefault("RecoveryLog", RecoveryLog)
    ns.setdefault("FactoryRecovery", FactoryRecovery)
    ns.setdefault("factory_targets", factory_targets)
    ns.setdefault("resolve_factory_id", resolve_factory_id)
    if name == '_request_x_man':
        ns.update(nullcontext=nullcontext, RUNWAY_POLL_LOCKS={})
        helper = next(n for n in ast.parse(SOURCE.read_text()).body
                      if isinstance(n, ast.FunctionDef) and n.name == '_runway_poll_lock')
        exec(compile(ast.Module(body=[helper], type_ignores=[]), str(SOURCE), 'exec'), ns)
    tree = ast.parse(SOURCE.read_text())
    node = next(n for n in tree.body if isinstance(n, (ast.AsyncFunctionDef, ast.ClassDef)) and n.name == name)
    if isinstance(node, ast.AsyncFunctionDef):
        node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), 'exec'), ns)
    return ns[name]


class XManFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_terminal_factories_used_after_preferred_before_primary(self):
        names = ["dadobini736", "pofalana9649", "turesilo1975220"]
        channels = {name: {"admin_bot": name} for name in names}
        channels.update(duplicate={"admin_bot": " @DADOBINI736 "}, invalid=None)
        for use_runway in (False, True):
            with self.subTest(use_runway=use_runway):
                tower = SimpleNamespace(id=100, send_message=AsyncMock())
                runway = SimpleNamespace(id=200, send_message=AsyncMock(), get_updates=AsyncMock())
                active = runway if use_runway else tower
                ids = dict(zip(names, (31, 32, 33)))
                client = SimpleNamespace(get_entity=AsyncMock(side_effect=lambda name: ids[name[1:]]),
                                         get_peer_id=AsyncMock(side_effect=int))
                ns = dict(asyncio=asyncio, Bot=object, Message=object, BaseFilter=object,
                          bot=tower, active_userbot=SimpleNamespace(user_id=900, client=client), shadow_bot=None,
                          SharedConfig=dict(x_man_bot_id="11", x_man_bot_id2=22, terminal_channels=channels),
                          X_MAN_REQUEST_LOCK=asyncio.Lock(), X_MAN_REPLY_TIMEOUT_SECONDS=2,
                          _get_x_man_reply_file_id=lambda msg, uid: msg.file_id)
                handle = load("on_x_man_reply", ns)
                reply_filter = load("XManReplyFilter", ns)()
                load("_runway_messages", ns)
                load("_wait_for_x_man_reply_with_bot", ns)
                request = load("_request_x_man", ns)

                async def send(target, uid):
                    original = SimpleNamespace(message_id=500, text=uid)
                    reply = SimpleNamespace(message_id=501, from_user=SimpleNamespace(id=target),
                                            reply_to_message=original, file_id="found" if target == 33 else "na")
                    if use_runway:
                        runway.get_updates.return_value = [SimpleNamespace(update_id=target, message=reply)]
                    else:
                        self.assertTrue(await reply_filter(reply))
                        await handle(reply)
                    return original

                active.send_message.side_effect = send
                self.assertEqual(await request("uid", active), "found")
                self.assertEqual(active.send_message.await_args_list, [call(i, "uid") for i in (22, 31, 32, 33, 11)])
                self.assertEqual(client.get_entity.await_args_list, [call(f"@{name}") for name in names])

    async def test_admin_lookup_without_userbot_skips_missing_self_and_duplicate_ids(self):
        members = {"known": 22, "self": 100, "last": 33}
        bot = SimpleNamespace(id=100, send_message=AsyncMock(), get_chat_administrators=AsyncMock(
            return_value=[SimpleNamespace(user=SimpleNamespace(id=i, username=name.upper()))
                          for name, i in members.items()]))
        channels = {name: {"admin_bot": name, "chat_id": -1000} for name in ("22", "missing", "known", "self", "last")}
        ns = dict(asyncio=asyncio, Bot=object, bot=bot, active_userbot=None, shadow_bot=None,
                  SharedConfig={"terminal_channels": channels},
                  X_MAN_REQUEST_LOCK=asyncio.Lock(), X_MAN_REPLY_TIMEOUT_SECONDS=1)
        request = load("_request_x_man", ns)

        async def send(target, uid):
            ns["X_MAN_PENDING_REPLY"].set_result("found" if target == 33 else "na")
            return SimpleNamespace(message_id=100)

        bot.send_message.side_effect = send
        self.assertEqual(await request("uid"), "found")
        self.assertEqual(bot.send_message.await_args_list, [call(22, "uid"), call(33, "uid")])
        bot.get_chat_administrators.assert_awaited_with(chat_id=-1000)

    async def test_extra_factory_late_reply_is_routed_after_switch(self):
        tower = SimpleNamespace()
        recovery = FactoryRecovery()
        recovery.watch(tower, 33, 50, "uid")
        ns = dict(bot=tower, Message=object, BaseFilter=object, SharedConfig={},
                  X_MAN_PENDING_REPLY=None, _get_x_man_reply_file_id=lambda msg, uid: "late-file")
        reply_filter = load("XManReplyFilter", ns)()
        handle = load("on_x_man_reply", ns)
        original = SimpleNamespace(message_id=51, text="uid")
        reply = SimpleNamespace(from_user=SimpleNamespace(id=33), reply_to_message=original)
        self.assertFalse(await reply_filter(reply))
        original.message_id = 50
        self.assertTrue(await reply_filter(reply))
        await handle(reply)
        self.assertEqual(recovery.late_file_id, "late-file")
        recovery.close()
        self.assertFalse(await reply_filter(reply))

    async def test_later_candidates_get_a_turn_within_backup_deadline(self):
        bot = SimpleNamespace(id=100, send_message=AsyncMock())
        channels = {str(i): {"admin_bot": str(i)} for i in (31, 32, 33)}
        ns = dict(asyncio=asyncio, Bot=object, bot=bot, SharedConfig={"terminal_channels": channels},
                  X_MAN_REQUEST_LOCK=asyncio.Lock(), X_MAN_REPLY_TIMEOUT_SECONDS=60)
        request = load("_request_x_man", ns)

        async def send(target, uid):
            if target == 33:
                ns["X_MAN_PENDING_REPLY"].set_result("found")
            return SimpleNamespace(message_id=99)

        bot.send_message.side_effect = send
        deadline = asyncio.get_running_loop().time() + .6
        async with asyncio.timeout_at(deadline):
            self.assertEqual(await request("uid", deadline=deadline), "found")
        self.assertEqual(bot.send_message.await_args_list, [call(i, "uid") for i in (31, 32, 33)])

    async def run_case(self, preferred_reply, fallback_reply='file', custom=False,
                       preferred=22, primary=11, backfill_error=False, report_progress=None,
                       terminal_channels=None):
        default = SimpleNamespace(send_message=AsyncMock(), forward_message=AsyncMock())
        active = SimpleNamespace(id=202, send_message=AsyncMock(), forward_message=AsyncMock()) if custom else default
        ns = dict(asyncio=asyncio, Bot=object, Message=object, bot=default,
                  SharedConfig={'x_man_bot_id': primary, 'x_man_bot_id2': preferred,
                                'terminal_channels': terminal_channels},
                  X_MAN_REQUEST_LOCK=asyncio.Lock(), X_MAN_REPLY_TIMEOUT_SECONDS=.005,
                  _get_x_man_reply_file_id=lambda message, uid: message.file_id)
        handler = load('on_x_man_reply', ns)
        request = load('_request_x_man', ns)
        async def receive(target, request_id=100):
            reply = preferred_reply if target == preferred else fallback_reply
            if isinstance(reply, Exception):
                raise reply
            if reply is None:
                if custom:
                    raise TimeoutError()
                return
            message = SimpleNamespace(message_id=200, from_user=SimpleNamespace(id=target),
                                      file_id=reply, reply_to_message=SimpleNamespace(
                                          message_id=request_id, text='uid', caption=None))
            if custom:
                ns['X_MAN_REPLY_MESSAGE_ID'] = message.message_id
                return None if reply == 'na' else reply
            await handler(message)
        async def send(target, uid):
            if not custom:
                await receive(target)
            return SimpleNamespace(message_id=100)
        active.send_message.side_effect = send
        async def poll(active_bot, request_id, uid, target, *, recovery):
            return await receive(target, request_id)
        ns['_wait_for_x_man_reply_with_bot'] = poll
        if backfill_error:
            active.forward_message.side_effect = RuntimeError('forward rejected')
        result = await request('uid', active if custom else None, report_progress=report_progress)
        for key in ('X_MAN_PENDING_REPLY', 'X_MAN_PENDING_BOT_ID', 'X_MAN_REPLY_MESSAGE_ID'):
            self.assertIsNone(ns[key])
        return result, active

    async def test_preferred_success_skips_primary(self):
        for custom in (False, True):
            result, active = await self.run_case('preferred-file', custom=custom)
            self.assertEqual(result, 'preferred-file')
            active.send_message.assert_awaited_once_with(22, 'uid')
            active.forward_message.assert_not_awaited()

    async def test_failure_falls_back_and_backfills_media(self):
        for custom in (False, True):
            for failure in ('na', None, RuntimeError('request failed')):
                with self.subTest(custom=custom, failure=failure):
                    result, active = await self.run_case(failure, custom=custom)
                    self.assertEqual(result, 'file')
                    self.assertEqual(active.send_message.await_args_list, [call(22, 'uid'), call(11, 'uid')])
                    active.forward_message.assert_awaited_once_with(chat_id=22, from_chat_id=11, message_id=200)

    async def test_terminal_success_backfills_media(self):
        channels = {'terminal': {'admin_bot': '33', 'chat_id': -100}}
        for custom in (False, True):
            with self.subTest(custom=custom):
                result, active = await self.run_case(
                    'na', custom=custom, primary=11, terminal_channels=channels,
                )
                self.assertEqual(result, 'file')
                self.assertEqual(active.send_message.await_args_list, [call(22, 'uid'), call(33, 'uid')])
                active.forward_message.assert_awaited_once_with(chat_id=22, from_chat_id=33, message_id=200)

    async def test_backfill_error_keeps_successful_result(self):
        result, _ = await self.run_case('na', backfill_error=True)
        self.assertEqual(result, 'file')

    async def test_progress_reports_fallback_and_backfill_in_order(self):
        progress = AsyncMock()
        result, _ = await self.run_case('na', report_progress=progress)
        self.assertEqual(result, 'file')
        stages = [args.args[0] for args in progress.await_args_list]
        expected = [
            '🛠 向第二制造厂请求媒体', '⚠️ 第二制造厂未找到媒体',
            '🔄 切换至原制造厂', '🛠 向原制造厂请求媒体',
            '✅ 原制造厂已返回媒体', '📦 向第二制造厂补发媒体',
            '✅ 已向第二制造厂补发媒体',
        ]
        positions = [stages.index(stage) for stage in expected]
        self.assertEqual(positions, sorted(positions))

    async def test_progress_failure_does_not_interrupt_recovery(self):
        progress = AsyncMock(side_effect=RuntimeError('edit failed'))
        result, _ = await self.run_case('file', report_progress=progress)
        self.assertEqual(result, 'file')

    async def test_both_fail_without_backfill(self):
        result, active = await self.run_case('na', fallback_reply='na')
        self.assertIsNone(result)
        active.forward_message.assert_not_awaited()

    async def test_single_configured_target_and_duplicate_ids(self):
        for preferred, primary in ((0, 11), (22, 0), (22, 22)):
            result, active = await self.run_case('file', preferred=preferred, primary=primary)
            self.assertEqual(result, 'file')
            active.send_message.assert_awaited_once_with(preferred or primary, 'uid')
            active.forward_message.assert_not_awaited()

    async def test_late_reply_from_previous_target_is_ignored(self):
        future = asyncio.get_running_loop().create_future()
        ns = dict(Message=object, X_MAN_PENDING_BOT_ID=11, X_MAN_PENDING_REPLY=future,
                  bot=SimpleNamespace(), _get_x_man_reply_file_id=lambda message, uid: message.file_id)
        handler = load('on_x_man_reply', ns)
        await handler(SimpleNamespace(from_user=SimpleNamespace(id=22)))
        self.assertFalse(future.done())
        future.cancel()

    async def test_poll_matches_selected_sender_and_retains_message_id(self):
        request = SimpleNamespace(message_id=100, text='uid', caption=None)
        messages = [SimpleNamespace(from_user=SimpleNamespace(id=sender),
                                    reply_to_message=request, message_id=sender)
                    for sender in (11, 22)]
        active = SimpleNamespace(get_updates=AsyncMock(return_value=[
            SimpleNamespace(update_id=index, message=message)
            for index, message in enumerate(messages, 1)
        ]))
        ns = dict(asyncio=asyncio, Bot=object, X_MAN_REPLY_TIMEOUT_SECONDS=1,
                  _get_x_man_reply_file_id=lambda message, uid: 'file')
        load('_runway_messages', ns)
        poll = load('_wait_for_x_man_reply_with_bot', ns)
        self.assertEqual(await poll(active, 100, 'uid', 22), 'file')
        self.assertEqual(ns['X_MAN_REPLY_MESSAGE_ID'], 22)

    async def test_poll_saves_only_valid_late_media_for_the_matching_request(self):
        def reply(sender, request_id, uid, media_uid, file_id):
            return SimpleNamespace(from_user=SimpleNamespace(id=sender), message_id=300,
                                   reply_to_message=SimpleNamespace(message_id=request_id, text=uid),
                                   media_uid=media_uid, file_id=file_id)

        messages = [
            reply(11, 10, "first", "first", "other factory"),
            reply(22, 9, "first", "first", "wrong request"),
            reply(22, 10, "first", "wrong", "wrong attachment"),
            reply(22, 10, "first", "first", "late media"),
            reply(11, 20, "second", "second", "current media"),
        ]
        runway = SimpleNamespace(get_updates=AsyncMock(return_value=[
            SimpleNamespace(update_id=index, message=message) for index, message in enumerate(messages)
        ]))
        first = FactoryRecovery()
        first.watch(runway, 22, 10, "first")
        ns = dict(asyncio=asyncio, Bot=object, X_MAN_REPLY_TIMEOUT_SECONDS=1,
                  _get_x_man_reply_file_id=lambda msg, uid: msg.file_id if msg.media_uid == uid else None)
        load("_runway_messages", ns)
        poll = load("_wait_for_x_man_reply_with_bot", ns)
        self.assertEqual(await poll(runway, 20, "second", 11), "current media")
        self.assertEqual(first.late_file_id, "late media")
        first.close()
        self.assertFalse(runway._airport_late_requests)

    async def test_filter_accepts_both_configured_targets(self):
        ns = dict(BaseFilter=object, Message=object,
                  SharedConfig={'x_man_bot_id': 11, 'x_man_bot_id2': 22})
        reply_filter = load('XManReplyFilter', ns)()
        for sender, expected in ((11, True), (22, True), (33, False)):
            self.assertEqual(await reply_filter(SimpleNamespace(
                from_user=SimpleNamespace(id=sender), reply_to_message=None)), expected)
