"""Offline report workflow and subprocess checks using synthetic records."""
import asyncio
import ast
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import report_process
from protection_console import ProtectionConsole
from bot_reports import DailyProtectionReports


class Message:
    def __init__(self):
        self.messages = []
    async def reply_text(self, text, **kwargs):
        self.messages.append((text, kwargs))
        return self
    async def edit_text(self, text, **kwargs):
        self.messages.append((text, kwargs))


class ReportWorkflow(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        p = SimpleNamespace(h={"_release_locked": lambda: False}, markup=lambda rows: rows,
                            group_title=lambda cid: str(cid))
        self.c = ProtectionConsole(p)
        self.c.allowed = AsyncMock(return_value={-1, -2})
        self.message = Message()
        self.query = SimpleNamespace(message=self.message)
        await self.c.export(self.query, object(), 5)
        self.req = self.c.report_requests[5]
        self.token = self.req["token"]
    async def action(self, *parts):
        await self.c.report_action(self.query, object(), 5, ["protect", "reports", self.token, *parts])
    async def test_select_and_preview_required(self):
        await self.action("setkind", "detail")
        await self.action("setperiod", "7")
        await self.action("toggle", "-2", "0")
        self.assertEqual(self.req["kind"], "detail")
        self.assertEqual(self.req["scope"], {-1})
        self.assertAlmostEqual(self.req["end"] - self.req["start"], 7 * 86400)
        await self.action("confirm")
        self.assertFalse(self.c.report_busy)
        self.assertIsNone(self.req["preview"])
    async def test_revoked_scope_cannot_preview(self):
        self.c.allowed.return_value = {-1}
        await self.action("preview")
        self.assertNotIn(5, self.c.report_requests)
        self.assertFalse(self.c.report_busy)
    async def test_custom_dates_and_invalid_order(self):
        await self.action("custom")
        message = SimpleNamespace(text="2025-01-03 2025-01-01", reply_text=AsyncMock())
        update = SimpleNamespace(effective_user=SimpleNamespace(id=5), effective_chat=SimpleNamespace(type="private"), effective_message=message)
        await self.c.input(update, None)
        self.assertIn(5, self.c.report_date_input)
        message.text = "2025-01-01 2025-01-03"
        message.reply_text = self.message.reply_text
        await self.c.input(update, None)
        self.assertEqual(self.req["end"] - self.req["start"], 3 * 86400)
        self.assertNotIn(5, self.c.report_date_input)

    async def test_revoked_during_render_is_not_sent_and_lock_released(self):
        self.c.allowed.side_effect = [{-1, -2}, set()]
        self.c.report_payload = AsyncMock(return_value={"central": []})
        self.c.central_scope = AsyncMock(return_value=set())
        self.c.h["logger"] = logging.getLogger("test")
        self.c.report_busy = True
        bot = SimpleNamespace(send_document=AsyncMock())
        with patch.object(report_process, "render", AsyncMock(return_value={"cases": 1, "data_ms": 1, "pdfs": [b"pdf"]})):
            await self.c._export_report(bot, 5, self.req.copy(), self.message)
        bot.send_document.assert_not_awaited()
        self.assertFalse(self.c.report_lock.locked())
        self.assertFalse(self.c.report_busy)


class WorkerChecks(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_kills_child(self):
        class Process:
            returncode = None
            def __init__(self):
                self.stdin = SimpleNamespace(write=lambda value: None, drain=AsyncMock(), close=lambda: None)
                self.stdout = SimpleNamespace(read=self.read)
                self.killed = False
            async def read(self, amount):
                await asyncio.Event().wait()
            def kill(self):
                self.killed = True
                self.returncode = -1
            async def wait(self):
                return self.returncode
        process = Process()
        with patch.object(report_process.asyncio, "create_subprocess_exec", AsyncMock(return_value=process)):
            with self.assertRaises(asyncio.TimeoutError):
                await report_process.render({}, timeout=.03)
        self.assertTrue(process.killed)

    async def test_real_pdf_and_scope(self):
        now = 1735776000
        def case(cid, stamp, text):
            return {"chat_id": cid, "message_id": 1, "user_id": 9, "at": stamp,
                    "decision": "violation", "results": {"delete": True, "restrict": True},
                    "proof": "proof", "sample": {"text": text}}
        payload = {"state": {"incidents": {"a": case(-1, now, "INSCOPE_EVIDENCE"),
                   "b": case(-2, now, "OUTSIDE_SCOPE"), "c": case(-1, now-500, "OUTSIDE_PERIOD")},
                   "models": {}, "events": []}, "scope": [-1], "central": [-1],
                   "titles": {"-1": "Group"}, "actors": {}, "armed": [],
                   "start": now-10, "end": now+10, "kind": "detail",
                   "identity": {"report_recipient": "Admin", "report_recipient_role": "Owner"}}
        preview = await report_process.render({**payload, "preview": True}, timeout=30)
        self.assertEqual(preview["cases"], 1)
        result = await report_process.render(payload, timeout=60)
        self.assertEqual(result["cases"], 1)
        self.assertTrue(result["pdfs"][0].startswith(b"%PDF-"))
        import pymupdf
        with pymupdf.open(stream=result["pdfs"][0], filetype="pdf") as doc:
            text = " ".join(page.get_text() for page in doc)
        self.assertIn("INSCOPE_EVIDENCE", text)
        self.assertNotIn("OUTSIDE_SCOPE", text)
        self.assertNotIn("OUTSIDE_PERIOD", text)

    async def test_daily_pdf_contains_only_finished_day_details(self):
        stamp = 1735776000
        def case(mid, at):
            return {"chat_id": -1, "message_id": mid, "user_id": 9, "at": at,
                    "decision": "violation", "results": {"delete": True, "restrict": True},
                    "proof": "proof", "sample": {"text": "DAILY_SAMPLE"}}
        payload = {"state": {"incidents": {"a": case(1, stamp), "b": case(2, stamp-86400)}, "models": {}, "events": []},
                   "scope": [-1], "central": [-1], "titles": {"-1": "Group"}, "armed": [-1],
                   "day": "2025-01-02", "kind": "daily", "identity": {"report_recipient": "Admin"}}
        result = await report_process.render(payload, timeout=60)
        self.assertEqual(result["cases"], 1)
        self.assertTrue(result["pdfs"][0].startswith(b"%PDF-"))


class DailyDelivery(unittest.IsolatedAsyncioTestCase):
    async def test_confirmed_and_uncertain_sends_are_not_repeated(self):
        for fail in (False, True):
            cfg = {"first_day": "2025-01-01", "next_day": "2025-01-01"}
            host = {"global_settings": {"ok_daily_protection_reports": cfg},
                    "_release_locked": lambda: False, "_is_bot_owner": lambda uid: True,
                    "BOT_OWNER_IDS": [7], "_admin_delegates": lambda: {}, "logger": logging.getLogger("test")}
            console = SimpleNamespace(report_lock=asyncio.Lock(), report_busy=False,
                central_scope=AsyncMock(return_value={-1}), report_payload=AsyncMock(return_value={}))
            protection = SimpleNamespace(console=console, persist=AsyncMock(return_value=True), markup=lambda rows: rows)
            daily = DailyProtectionReports(host, protection)
            send = AsyncMock(side_effect=TimeoutError() if fail else None, return_value=SimpleNamespace(message_id=4))
            bot = SimpleNamespace(send_document=send)
            result = {"pdfs": [b"%PDF-test"], "pages": 1, "data_ms": 1, "pdf_ms": 1}
            with patch.object(report_process, "render", AsyncMock(return_value=result)):
                now = datetime(2025, 1, 2, 2, tzinfo=timezone.utc)
                await daily.deliver(bot, now=now)
                await daily.deliver(bot, now=now)
            self.assertEqual(send.await_count, 1)
            self.assertEqual(cfg["deliveries"]["2025-01-01"]["7"]["state"], "not_confirmed" if fail else "sent")

    async def test_legacy_missing_history_is_not_resent(self):
        cfg = {"first_day": "2024-01-01", "next_day": "2024-01-01", "recovery_safe_from": "2025-01-01"}
        host = {"global_settings": {"ok_daily_protection_reports": cfg}, "_release_locked": lambda: False,
                "_is_bot_owner": lambda uid: True, "BOT_OWNER_IDS": [7], "_admin_delegates": lambda: {}, "logger": logging.getLogger("test")}
        console = SimpleNamespace(report_lock=asyncio.Lock(), report_busy=False,
                central_scope=AsyncMock(return_value={-1}), report_payload=AsyncMock(return_value={}))
        protection = SimpleNamespace(console=console, persist=AsyncMock(return_value=True), markup=lambda rows: rows)
        bot = SimpleNamespace(send_document=AsyncMock(return_value=SimpleNamespace(message_id=1)))
        result = {"pdfs": [b"%PDF-test"], "pages": 1, "data_ms": 1, "pdf_ms": 1}
        with patch.object(report_process, "render", AsyncMock(return_value=result)):
            await DailyProtectionReports(host, protection).deliver(bot, now=datetime(2025, 1, 2, 2, tzinfo=timezone.utc))
        self.assertNotIn("2024-01-01", cfg["deliveries"])
        self.assertIn("2025-01-01", cfg["deliveries"])


class OfficialIdentity(unittest.TestCase):
    def test_large_report_parts_preserve_every_case(self):
        records = list(range(251))
        parts = report_process.detail_parts(records)
        self.assertEqual([len(part) for part in parts], [100, 100, 51])
        self.assertEqual([item for part in parts for item in part], records)

    def test_names_follow_trusted_numeric_roles(self):
        tree = ast.parse(Path("main.py").read_text(encoding="utf-8"))
        nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in ("_owner_display_role", "_owner_display_name")]
        namespace = {"os": os, "_is_bot_owner": lambda uid: uid in (1, 2, 3)}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "main.py", "exec"), namespace)
        with patch.dict(os.environ, {"OK_ADMIN_DIRECTOR_ID": "1", "OK_TECHNICAL_DIRECTOR_ID": "2"}):
            self.assertEqual(namespace["_owner_display_name"](1), "أبو ثامر الطيب")
            self.assertEqual(namespace["_owner_display_name"](2), "المهندس بدر")
            self.assertEqual(namespace["_owner_display_name"](3), "")
