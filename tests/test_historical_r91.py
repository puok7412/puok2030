"""Historical approval is separate from Telegram action confirmation."""
import asyncio
import logging
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from group_protection import GroupProtection, incident_pending


class HistoricalApproval(unittest.IsolatedAsyncioTestCase):
    async def test_two_admins_cannot_start_overlapping_batches(self):
        p = object.__new__(GroupProtection)
        p.casebatch_jobs = {}
        p.pending = {}
        p.markup = lambda rows: rows
        entered, allow_ui, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def panel(query, text, **kwargs):
            if text.startswith("بدأ"):
                entered.set()
                await allow_ui.wait()
            return True
        launched = []
        async def runner(*args):
            launched.append(args[1])
            await finish.wait()
        p.run_casebatch = runner
        p.h = {"_panel_replace": panel, "_background_task": lambda coro, **kw: asyncio.create_task(coro),
               "logger": logging.getLogger("test")}
        query = SimpleNamespace(message=SimpleNamespace(chat_id=7))
        snapshot = {"items": [("x", "p", False)]}
        first = asyncio.create_task(p.launch_casebatch(query, None, 7, ("a", 7), snapshot, 0, "p"))
        await entered.wait()
        await p.launch_casebatch(query, None, 8, ("b", 8), snapshot, 0, "p")
        self.assertIn(("b", 8), p.pending)
        allow_ui.set()
        await first
        await asyncio.sleep(0)
        self.assertEqual(launched, [7])
        finish.set()
        await asyncio.gather(*tuple(p.casebatch_jobs.values()))

    async def test_batch_waits_for_individual_decision_and_cancellation_releases(self):
        p = object.__new__(GroupProtection)
        p.decision_locks = {"a": asyncio.Lock(), "b": asyncio.Lock()}
        await p.decision_locks["b"].acquire()
        p._close_historical_batch = AsyncMock(return_value=(0, "none"))
        task = asyncio.create_task(p.close_historical_batch(None, 7, [("a", "p"), ("b", "p")]))
        await asyncio.sleep(0)
        self.assertTrue(p.decision_locks["a"].locked())
        self.assertFalse(task.done())
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(p.decision_locks["a"].locked())
        self.assertFalse(p.decision_locks["__historical_batch__"].locked())
        p.decision_locks["b"].release()

    async def test_uncertain_action_is_approved_once_without_claiming_success(self):
        p = object.__new__(GroupProtection)
        p.decision_locks = {}
        p.generation = 1
        item = {"id": "x", "chat_id": -1, "message_id": 1, "proof": "p",
                "decision": "violation", "status": "action_uncertain",
                "results": {"delete": False, "restrict": False},
                "source": {"generation": 1}, "uncertain_operations": {"delete": True}}
        p.sources = {"-1:1": {"proof": "p"}}
        p.records = SimpleNamespace(incident=AsyncMock(return_value=item))
        p.h = {"_release_locked": lambda: False, "logger": logging.getLogger("test")}
        p.authorized = AsyncMock(return_value=True)
        p.actor_name = lambda uid: "reviewer"
        p.learn_context = Mock()
        p.queue_review_refresh = Mock()
        entered, release = asyncio.Event(), asyncio.Event()
        async def persist(*args, **kwargs):
            if kwargs.get("wait_remote"):
                entered.set()
                await release.wait()
            return True
        p.persist = persist
        first = asyncio.create_task(p.close_historical_batch(None, 7, [("x", "p")]))
        await entered.wait()
        second = asyncio.create_task(p.close_historical_batch(None, 8, [("x", "p")]))
        await asyncio.sleep(0)
        self.assertFalse(second.done())
        release.set()
        results = await asyncio.gather(first, second)
        self.assertEqual([value[0] for value in results], [1, 0])
        self.assertFalse(incident_pending(item))
        self.assertEqual(item["results"], {"delete": False, "restrict": False})
        self.assertTrue(item["administrative_closure"]["remote_confirmed"])
        self.assertFalse(item["administrative_closure"]["telegram_delete_verified"])
        self.assertFalse(item["administrative_closure"]["telegram_restrict_verified"])
        p.learn_context.assert_called_once()
