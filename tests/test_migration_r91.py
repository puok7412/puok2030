import asyncio
import ast
import copy
import hashlib
import json
import logging
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from group_migration import migrate, migrate_data
from protection_records import ProtectionRecords
import telegram_state_files as checkpoints
from telegram.error import ChatMigrated
from telegram.constants import ChatType


class MigrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.state = {"groups": {"-1": {"mode": "ENFORCE"}}, "restrictions": {"-1:9": {"chat_id": -1, "user_id": 9}},
                      "incidents": {"x": {"chat_id": -1, "source": {"generation": 4}}},
                      "models": {"m": {"chat_id": -1}}, "events": [{"chat_id": -1}],
                      "knowledge": {"entries": {"e": {"chat_id": -1, "text": "learned"}}, "auto_entries": {}},
                      "central_excluded": ["-1"], "record_archives": [], "record_archive_exclusions": {}}
        self.host = {"global_settings": {"group_protection": self.state,
                     "protection_access": {"7": {"groups": {"-1": ["details"]}}},
                     "admin_access_delegates": {"7": {"protection_groups": [-1]}}},
                     "known_chats": {-1: {"type": "group", "title": "G"}},
                     "known_chats_admins": {-1: {7: "admin"}}, "group_permissions": {-1: {"blocked_admins": {8}}},
                     "admin_settings": {7: {"disabled_chats": {-1}}},
                     "active_rebroadcasts": {"job": {"in_flight": False, "payload": {"chosen_chats": [-1]}}},
                     "_release_locked": lambda: False, "logger": logging.getLogger("test")}
        self.p = SimpleNamespace(h=self.host, state=lambda: self.state, initialized=lambda: self.state,
                                 knowledge=lambda: self.state["knowledge"], migration_lock=asyncio.Lock(),
                                 migration_pending=set(), generation=4, armed={-1}, decision_locks={},
                                 central_status_cache=None, persist=AsyncMock(return_value=True))
        self.p.records = ProtectionRecords(self.p)

    async def test_preserves_grants_knowledge_exclusions_and_never_autoarms(self):
        await migrate(self.host, self.p, None, -1, -10001)
        self.assertEqual(self.state["groups"]["-10001"]["mode"], "ENFORCE")
        self.assertEqual(self.state["groups"]["-1"]["mode"], "OFF")
        self.assertNotIn(-10001, self.p.armed)
        self.assertIn("-10001", self.state["central_excluded"])
        self.assertEqual(self.host["global_settings"]["protection_access"]["7"]["groups"]["-10001"], ["details"])
        self.assertEqual(self.host["group_permissions"][-10001]["blocked_admins"], {8})
        self.assertIn(-10001, self.host["admin_settings"][7]["disabled_chats"])
        self.assertEqual(self.state["knowledge"]["entries"]["e"]["text"], "learned")
        self.assertEqual(self.state["incidents"]["x"]["original_chat_id"], -1)
        self.assertEqual(self.state["incidents"]["x"]["source"]["generation"], -1)
        self.assertEqual(self.host["active_rebroadcasts"]["job"]["payload"]["chosen_chats"], [-10001])

    async def test_conflicting_permissions_preserve_originals_and_block(self):
        self.host["group_permissions"][-10001] = {"blocked_admins": {10}}
        before = copy.deepcopy(self.state)
        with self.assertRaises(ValueError):
            await migrate(self.host, self.p, None, -1, -10001)
        self.assertEqual(self.state["groups"], before["groups"])
        self.assertIn(-1, self.p.migration_pending)

    async def test_inflight_publication_is_not_retargeted(self):
        record = self.host["active_rebroadcasts"]["job"]
        record["in_flight"] = True
        with self.assertRaises(ValueError):
            await migrate(self.host, self.p, None, -1, -10001)
        self.assertEqual(record["payload"]["chosen_chats"], [-1])
        self.assertNotIn("-10001", self.state["groups"])

    async def test_archive_is_verified_unchanged_and_remapped_only_in_view(self):
        raw = json.dumps({"schema": "ok-protection-records-v1", "incidents": {"old": {"chat_id": -1, "source": {"generation": 4}}},
                          "models": {}, "entries": {"learn": {"chat_id": -1, "text": "evidence"}},
                          "events": [{"incident_id": "old", "chat_id": -1}]}).encode()
        digest = hashlib.sha256(raw).hexdigest()
        ref = {"sha256": digest, "size": len(raw), "file_id": "test", "cases": [["old", -1, 1, 2, 1, 0, 1]],
               "groups": [-1], "ids": "|old|", "lookups": ""}
        self.state["record_archives"] = [ref]
        self.p.h["_download_file_bytes"] = AsyncMock(return_value=raw)
        await migrate(self.host, self.p, None, -1, -10001)
        data = await self.p.records.report_state(None, {-10001}, report_only=True)
        self.assertEqual(data["incidents"]["old"]["chat_id"], -10001)
        self.assertEqual(data["incidents"]["old"]["source"]["generation"], -1)
        self.assertEqual(data["events"][0]["chat_id"], -10001)
        self.assertEqual(ref["groups"], [-1])
        self.assertEqual(hashlib.sha256(raw).hexdigest(), digest)
        self.assertEqual(next(self.p.records.summaries())[1], -10001)

    async def test_failed_checkpoint_blocks_until_confirmed_retry(self):
        self.p.persist.return_value = False
        with self.assertRaises(RuntimeError):
            await migrate(self.host, self.p, None, -1, -10001)
        self.assertIn(-10001, self.p.migration_pending)
        self.p.persist.return_value = True
        await migrate(self.host, self.p, None, -1, -10001)
        self.assertFalse(self.p.migration_pending)
        self.assertEqual(self.state["migration_aliases"]["-1"], -10001)

    async def test_release_lock_during_wait_prevents_migration(self):
        lock = self.p.decision_locks["x"] = asyncio.Lock()
        await lock.acquire()
        task = asyncio.create_task(migrate(self.host, self.p, None, -1, -10001))
        await asyncio.sleep(.05)
        self.host["_release_locked"] = lambda: True
        lock.release()
        with self.assertRaises(RuntimeError):
            await task
        self.assertNotIn("-10001", self.state["groups"])

    async def test_backup_roundtrip_keeps_migration_and_knowledge(self):
        await migrate(self.host, self.p, None, -1, -10001)
        snapshot = {"global_settings": self.host["global_settings"], "known_chats": self.host["known_chats"],
                    "group_permissions": self.host["group_permissions"]}
        domains = checkpoints.split(snapshot)
        restored = checkpoints.combine(domains, {})
        gp = restored["global_settings"]["group_protection"]
        self.assertEqual(gp["migration_aliases"]["-1"], -10001)
        self.assertEqual(gp["knowledge"]["entries"]["e"]["text"], "learned")
        self.assertEqual(restored["global_settings"]["protection_access"]["7"]["groups"]["-10001"], ["details"])

    async def test_service_update_and_verified_error_map_only_confirmed_ids(self):
        tree = ast.parse(Path("main.py").read_text(encoding="utf-8"))
        nodes = [node for node in tree.body if isinstance(node, ast.AsyncFunctionDef)
                 and node.name in ("_group_migration_update", "error_handler")]
        for node in nodes:
            node.returns = None
            for arg in node.args.args:
                arg.annotation = None
        action = AsyncMock()
        namespace = {"_migrate_verified_group": action, "logger": logging.getLogger("test"),
                     "ChatMigrated": ChatMigrated, "ChatType": ChatType}
        exec(compile(ast.Module(body=nodes, type_ignores=[]), "main.py", "exec"), namespace)
        chat = SimpleNamespace(id=-1, type=ChatType.GROUP)
        bot = SimpleNamespace(get_chat=AsyncMock(side_effect=ChatMigrated(-10001)))
        update = SimpleNamespace(effective_chat=chat, effective_message=SimpleNamespace(migrate_to_chat_id=-10001))
        await namespace["_group_migration_update"](update, SimpleNamespace(bot=bot))
        action.assert_awaited_once_with(bot, -1, -10001)
        action.reset_mock()
        await namespace["error_handler"](update, SimpleNamespace(bot=bot, error=ChatMigrated(-10002)))
        action.assert_not_awaited()
