import asyncio
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from telegram.ext import BaseUpdateProcessor, ApplicationBuilder, TypeHandler
from telegram.request import BaseRequest
from r9_update_processor import ChatSerialUpdateProcessor


class DispatchTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.p = ChatSerialUpdateProcessor(2, capacity=8)
        await self.p.initialize()
    async def asyncTearDown(self):
        await self.p.shutdown()

    @staticmethod
    def update(chat, n, query=None):
        return SimpleNamespace(effective_chat=SimpleNamespace(id=chat), update_id=n, callback_query=query)

    async def test_supported_api_chat_order_and_other_chat(self):
        self.assertIs(ChatSerialUpdateProcessor.process_update, BaseUpdateProcessor.process_update)
        gate, other = asyncio.Event(), asyncio.Event()
        order = []
        async def job(name):
            order.append(name)
            if name == "a0": await gate.wait()
            if name == "b": other.set()
        try:
            for n in range(6):
                update = self.update(1, n)
                self.assertTrue(self.p.admit(update, 0))
                await self.p.process_update(update, job("a" + str(n)))
            update = self.update(2, 7)
            self.assertTrue(self.p.admit(update, 0))
            await self.p.process_update(update, job("b"))
            await asyncio.wait_for(other.wait(), 1)
            self.assertEqual(order, ["a0", "b"])
        finally:
            gate.set()
            await self.p.drain()
        self.assertEqual(order[2:], ["a1", "a2", "a3", "a4", "a5"])
        self.assertFalse(self.p._admitted)

    async def test_ack_and_duplicate_decision_while_chat_is_busy(self):
        gate = asyncio.Event()
        first_ack, second_ack = AsyncMock(), AsyncMock()
        message = SimpleNamespace(chat_id=1, message_id=9)
        user = SimpleNamespace(id=1)
        q1 = SimpleNamespace(id="q1", data="protect:decision:123:v", message=message, from_user=user, answer=first_ack)
        q2 = SimpleNamespace(id="q2", data="protect:decision:123:v", message=message, from_user=user, answer=second_ack)
        events = []
        started = asyncio.Event()
        async def work():
            events.append("started")
            started.set()
            await gate.wait()
        try:
            for n, q in enumerate((q1, q2)):
                u = self.update(1, n, q)
                self.assertTrue(self.p.admit(u, 0))
                await self.p.process_update(u, work())
            await asyncio.wait_for(started.wait(), 2)
            await asyncio.gather(*tuple(self.p._ack_tasks))
            first_ack.assert_awaited_once()
            second_ack.assert_awaited_once()
            self.assertEqual(events, ["started"])
        finally:
            gate.set()
            await self.p.drain()
        self.assertEqual(events, ["started"])
        q3 = SimpleNamespace(id="q3", data=q1.data, message=message, from_user=user, answer=AsyncMock())
        u3 = self.update(1, 3, q3)
        self.assertTrue(self.p.admit(u3, 0))
        await self.p.process_update(u3, work())
        await asyncio.gather(*tuple(self.p._ack_tasks))
        self.assertEqual(events, ["started"])

    async def test_admission_is_bounded(self):
        updates = [self.update(n, n) for n in range(9)]
        self.assertEqual([self.p.admit(u, 0) for u in updates], [True]*8 + [False])
        for u in updates: self.p.release(u)


class FakeRequest(BaseRequest):
    async def initialize(self):
        pass
    async def shutdown(self):
        pass
    async def do_request(self, url, method, **kwargs):
        result = {"id": 123, "is_bot": True, "first_name": "Fake"}
        return 200, json.dumps({"ok": True, "result": result}).encode()


class ApplicationLifecycle(unittest.IsolatedAsyncioTestCase):
    async def test_application_queue_and_graceful_drain(self):
        processor = ChatSerialUpdateProcessor(2)
        app = (ApplicationBuilder().token("123:FAKE").request(FakeRequest())
               .updater(None).job_queue(None).concurrent_updates(processor).build())
        order, gate, other = [], asyncio.Event(), asyncio.Event()
        async def handle(update, context):
            order.append(update.update_id)
            if update.update_id == 1: await gate.wait()
            if update.update_id == 3: other.set()
        app.add_handler(TypeHandler(object, handle))
        await app.initialize()
        await app.start()
        try:
            for cid, number in ((1, 1), (1, 2), (2, 3)):
                update = SimpleNamespace(effective_chat=SimpleNamespace(id=cid), effective_user=None,
                                         effective_message=None, update_id=number, callback_query=None)
                self.assertTrue(processor.admit(update, 0))
                app.update_queue.put_nowait(update)
            await asyncio.wait_for(other.wait(), 2)
            self.assertEqual(order, [1, 3])
            gate.set()
            await app.update_queue.join()
            await processor.drain()
            self.assertEqual(order, [1, 3, 2])
        finally:
            gate.set()
            await app.stop()
            await app.shutdown()
