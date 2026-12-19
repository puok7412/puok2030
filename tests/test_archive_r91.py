import asyncio
import copy
import hashlib
import json
from types import SimpleNamespace
import threading
import unittest
from unittest.mock import AsyncMock

from protection_records import ProtectionRecords
import telegram_state_files as checkpoints


class ArchiveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.state = {"record_archives": [], "record_archive_exclusions": {}, "record_overrides": {}}
        p = SimpleNamespace(h={}, state=lambda: self.state, initialized=lambda: self.state,
                            knowledge=lambda: {"entries": {}})
        self.records = ProtectionRecords(p)
        document = {"schema": "ok-protection-records-v1", "incidents": {"id": {"chat_id": -1}},
                    "models": {"m": {"enabled": True}}, "entries": {"e": {"level": "pending"}}}
        self.raw = json.dumps(document).encode()
        self.ref = {"sha256": hashlib.sha256(self.raw).hexdigest(), "size": len(self.raw),
                    "file_id": "test", "cases": [["id", -1, 0, 1, 0, 0, 1]],
                    "groups": [-1], "ids": "|id|", "lookups": ""}
        p.h["_download_file_bytes"] = AsyncMock(return_value=self.raw)

    async def test_checksum_and_latest_overrides(self):
        data = await self.records.load(None, self.ref)
        self.assertTrue(data["models"]["m"]["enabled"])
        self.state["record_overrides"]["models:m"] = {"enabled": False}
        data = await self.records.load(None, self.ref)
        self.assertFalse(data["models"]["m"]["enabled"])
        self.assertTrue(self.records.cache[self.ref["sha256"]]["models"]["m"]["enabled"])
        bad = {**self.ref, "sha256": "0" * 64}
        with self.assertRaises(ValueError):
            await self.records.load(None, bad)

    async def test_cancelled_decode_retains_slot_until_thread_finishes(self):
        entered, release = threading.Event(), threading.Event()
        second_started = threading.Event()
        def slow():
            entered.set()
            release.wait(3)
        def second():
            second_started.set()
        task = asyncio.create_task(self.records._bounded_cpu(slow))
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        next_task = asyncio.create_task(self.records._bounded_cpu(second))
        await asyncio.sleep(.05)
        self.assertFalse(second_started.is_set())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await next_task
        self.assertTrue(second_started.is_set())

    async def test_checkpoint_domain_uses_bounded_decode_and_preserves_checksum(self):
        state = {"knowledge": {"sample": "preserved"}}
        state_hash = checkpoints.digest(state)
        document = {"format": checkpoints.DOMAIN_FORMAT, "domain": "administration", "lineage": "L",
                    "depth": 0, "state_sha256": state_hash, "kind": "full", "state": state}
        raw = checkpoints.encode(document)
        ref = {"file_id": "fake", "sha256": hashlib.sha256(raw).hexdigest(), "depth": 0, "state_sha256": state_hash}
        result = await checkpoints.read_domain(ref, "administration", "L", AsyncMock(return_value=raw),
                                               cpu=self.records._bounded_cpu)
        self.assertEqual(result, state)
        updated = {"knowledge": {"sample": "corrected"}}
        delta = {"format": checkpoints.DOMAIN_FORMAT, "domain": "administration", "lineage": "L",
                 "depth": 1, "state_sha256": checkpoints.digest(updated), "kind": "delta", "base": ref,
                 "put": [[['knowledge', 'sample'], 'corrected']], "delete": []}
        delta_raw = checkpoints.encode(delta)
        delta_ref = {"file_id": "delta", "sha256": hashlib.sha256(delta_raw).hexdigest(), "depth": 1,
                     "state_sha256": checkpoints.digest(updated)}
        files = {"fake": raw, "delta": delta_raw}
        async def download(fid):
            return files[fid]
        self.assertEqual(await checkpoints.read_domain(delta_ref, "administration", "L", download,
                                                       cpu=self.records._bounded_cpu), updated)
        with self.assertRaises(ValueError):
            await checkpoints.read_domain(ref, "administration", "L", AsyncMock(return_value=raw+b"x"),
                                          cpu=self.records._bounded_cpu)
