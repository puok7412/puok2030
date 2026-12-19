"""Offline focused checks; no token, Telegram connection, or production data."""
import ast
import asyncio
import logging
import os
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]


def extracted_class(path, class_name, methods, namespace):
    tree = ast.parse((ROOT / path).read_text(encoding="utf-8"))
    original = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == class_name)
    selected = [n for n in original.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in methods]
    node = ast.ClassDef(name=class_name, bases=[], keywords=[], body=selected, decorator_list=[])
    exec(compile(ast.fix_missing_locations(ast.Module(body=[node], type_ignores=[])), path, "exec"), namespace)
    return namespace[class_name]


class NetworkError(Exception):
    pass


class RetryAfter(Exception):
    pass


class Clock:
    value = 1000
    def monotonic(self):
        return self.value


clock = Clock()
Protection = extracted_class("group_protection.py", "GroupProtection",
    {"mode", "restore_configured_protection", "active_group_ids"},
    {"asyncio": asyncio, "time": clock, "NetworkError": NetworkError,
     "RetryAfter": RetryAfter, "PROTECTION_PERMISSION_TTL": 900,
     "PROTECTION_VERIFY_INTERVAL": 120})


class FakeBot:
    id = 1
    def __init__(self):
        self.fail = {}
        self.members = {}
        self.calls = 0
    async def get_chat(self, cid):
        self.calls += 1
        if cid in self.fail:
            raise self.fail[cid]
        return types.SimpleNamespace(type="supergroup")
    async def get_chat_member(self, cid, uid):
        return self.members.get(cid, types.SimpleNamespace(status="administrator",
            can_delete_messages=True, can_restrict_members=True))


class ProtectionChecks(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        clock.value = 1000
        self.state = {"enabled": True, "groups": {"-1": {"mode": "ENFORCE"},
                      "-2": {"mode": "ENFORCE"}}, "emergency_stop": False}
        self.locked = False
        self.p = Protection()
        self.p.state = lambda: self.state
        self.p.h = {"_release_locked": lambda: self.locked, "logger": logging.getLogger("test")}
        self.p.armed = set()
        self.p.permission_verified_at = {}
        self.p.permission_retry = {}
        self.p.restore_cursor = 0
        self.p.restore_lock = asyncio.Lock()
        self.p.generation = 0
        self.p.schedule_auto_archive = lambda bot: None
        self.bot = FakeBot()

    async def test_transient_retains_only_verified_and_expires(self):
        self.bot.fail[-2] = NetworkError()
        await self.p.restore_configured_protection(self.bot)
        self.assertEqual(self.p.armed, {-1})
        clock.value += 120
        self.bot.fail[-1] = NetworkError()
        await self.p.restore_configured_protection(self.bot)
        self.assertEqual(self.p.mode(-1), "ENFORCE")
        self.assertNotIn(-2, self.p.active_group_ids())
        clock.value += 781
        self.assertEqual(self.p.mode(-1), "MONITOR")
        self.assertNotIn(-1, self.p.active_group_ids())

    async def test_permissions_lost_immediately(self):
        await self.p.restore_configured_protection(self.bot)
        self.bot.members[-1] = types.SimpleNamespace(status="member")
        clock.value += 120
        await self.p.restore_configured_protection(self.bot)
        self.assertNotIn(-1, self.p.armed)
        self.assertEqual(self.p.mode(-1), "MONITOR")

    async def test_non_network_failure_never_retains_permission(self):
        await self.p.restore_configured_protection(self.bot)
        self.bot.fail[-1] = ValueError("inaccessible")
        clock.value += 120
        await self.p.restore_configured_protection(self.bot)
        self.assertNotIn(-1, self.p.active_group_ids())

    async def test_overlapping_restore_and_stop_during_check(self):
        entered = asyncio.Event()
        release = asyncio.Event()
        original = self.bot.get_chat
        async def delayed(cid):
            entered.set()
            await release.wait()
            return await original(cid)
        self.bot.get_chat = delayed
        first = asyncio.create_task(self.p.restore_configured_protection(self.bot))
        await entered.wait()
        await self.p.restore_configured_protection(self.bot)
        self.state["emergency_stop"] = True
        self.p.generation += 1
        release.set()
        await first
        self.assertFalse(self.p.armed)

    async def test_stop_exclusion_and_lock(self):
        await self.p.restore_configured_protection(self.bot)
        self.state["central_excluded"] = ["-1"]
        self.assertEqual(self.p.mode(-1), "OFF")
        self.state["central_excluded"] = []
        self.assertEqual(self.p.mode(-1), "MONITOR")
        self.state["emergency_stop"] = True
        self.assertFalse(self.p.active_group_ids())
        await self.p.restore_configured_protection(self.bot)
        self.assertFalse(self.p.armed)
        self.state["emergency_stop"] = False
        self.locked = True
        self.assertEqual(self.p.mode(-2), "OFF")

    async def test_backoff_and_cache_reduce_calls(self):
        await self.p.restore_configured_protection(self.bot)
        calls = self.bot.calls
        await self.p.restore_configured_protection(self.bot)
        self.assertEqual(calls, self.bot.calls)
        clock.value += 120
        self.bot.fail[-1] = NetworkError()
        await self.p.restore_configured_protection(self.bot)
        calls = self.bot.calls
        clock.value += 10
        await self.p.restore_configured_protection(self.bot)
        self.assertEqual(calls, self.bot.calls)


class FakeBase:
    def __init__(self, limit):
        self.sem = asyncio.Semaphore(limit)
        self.max_concurrent_updates = limit
    async def process_update(self, update, coroutine):
        async with self.sem:
            await self.do_process_update(update, coroutine)
    async def do_process_update(self, update, coroutine):
        await coroutine


class QueueChecks(unittest.IsolatedAsyncioTestCase):
    async def test_busy_chat_does_not_occupy_other_worker(self):
        telegram = types.ModuleType("telegram")
        ext = types.ModuleType("telegram.ext")
        ext.SimpleUpdateProcessor = FakeBase
        with patch.dict(sys.modules, {"telegram": telegram, "telegram.ext": ext}):
            namespace = {"__name__": "test_processor"}
            exec(compile((ROOT / "r9_update_processor.py").read_text(encoding="utf-8"), "r9_update_processor.py", "exec"), namespace)
        processor = namespace["ChatSerialUpdateProcessor"](2)
        await processor.initialize()
        gate = asyncio.Event()
        second_chat_started = asyncio.Event()
        order = []
        def update(chat, number):
            return types.SimpleNamespace(effective_chat=types.SimpleNamespace(id=chat), update_id=number)
        async def work(name, wait=False):
            order.append(name)
            if name == "b":
                second_chat_started.set()
            if wait:
                await gate.wait()
        tasks = [asyncio.create_task(processor.process_update(update(1, 1), work("a1", True)))]
        await asyncio.sleep(0)
        tasks += [asyncio.create_task(processor.process_update(update(1, i), work("a" + str(i)))) for i in range(2, 7)]
        await asyncio.sleep(0)
        tasks.append(asyncio.create_task(processor.process_update(update(2, 7), work("b"))))
        await asyncio.wait_for(second_chat_started.wait(), 1)
        self.assertEqual(order, ["a1", "b"])
        gate.set()
        await asyncio.gather(*tasks)
        await processor.drain()
        await processor.shutdown()
        self.assertEqual(order[2:], ["a2", "a3", "a4", "a5", "a6"])
        self.assertFalse(processor._chats)


class DailyButtonChecks(unittest.IsolatedAsyncioTestCase):
    async def test_delegate_may_mute_only_with_current_eligibility(self):
        callback_class = extracted_class("group_protection.py", "GroupProtection", {"_callback_once"}, {})
        instance = callback_class()
        eligible = AsyncMock(return_value=True)
        instance.h = {"_release_locked": lambda: False,
                      "daily_reports": types.SimpleNamespace(eligible=eligible)}
        instance.console = types.SimpleNamespace(panels=lambda: {})
        instance.daily_toggle = AsyncMock(return_value=True)
        message = types.SimpleNamespace(chat_id=12, reply_text=AsyncMock())
        query = types.SimpleNamespace(from_user=types.SimpleNamespace(id=12),
                                      data="protect:daily_mute", message=message)
        update = types.SimpleNamespace(callback_query=query)
        context = types.SimpleNamespace(bot=object())
        await instance._callback_once(update, context)
        instance.daily_toggle.assert_awaited_once_with(context.bot, 12, "personal_off")
        instance.daily_toggle.reset_mock()
        eligible.return_value = False
        await instance._callback_once(update, context)
        instance.daily_toggle.assert_not_awaited()


class IdentityChecks(unittest.TestCase):
    def test_numeric_identity_only(self):
        tree = ast.parse((ROOT / "main.py").read_text(encoding="utf-8"))
        node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_owner_display_role")
        namespace = {"os": os, "_is_bot_owner": lambda uid: int(uid) in (1, 2, 3)}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "main.py", "exec"), namespace)
        role = namespace["_owner_display_role"]
        with patch.dict(os.environ, {"OK_ADMIN_DIRECTOR_ID": "1", "OK_TECHNICAL_DIRECTOR_ID": "2"}):
            self.assertEqual(role(1), "الإدارة العليا")
            self.assertEqual(role(2), "المدير التنفيذي")
            self.assertEqual(role(3), "مالك مسجل")
            self.assertEqual(role(4), "")


if __name__ == "__main__":
    unittest.main()
