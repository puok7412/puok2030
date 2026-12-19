"""Exercise the processor with the actual installed PTB, entirely offline."""
import asyncio
from types import SimpleNamespace
import unittest

try:
    from r9_update_processor import ChatSerialUpdateProcessor
except ModuleNotFoundError:
    ChatSerialUpdateProcessor = None


@unittest.skipUnless(ChatSerialUpdateProcessor, "python-telegram-bot not installed")
class RealPTBChecks(unittest.IsolatedAsyncioTestCase):
    async def test_chat_waiters_do_not_consume_ptb_semaphore(self):
        processor = ChatSerialUpdateProcessor(2)
        await processor.initialize()
        gate, other = asyncio.Event(), asyncio.Event()
        order = []
        def update(chat):
            return SimpleNamespace(effective_chat=SimpleNamespace(id=chat))
        async def work(name):
            order.append(name)
            if name == "first":
                await gate.wait()
            if name == "other":
                other.set()
        tasks = [asyncio.create_task(processor.process_update(update(1), work("first")))]
        await asyncio.sleep(0)
        tasks += [asyncio.create_task(processor.process_update(update(1), work(str(i)))) for i in range(5)]
        await asyncio.sleep(0)
        tasks += [asyncio.create_task(processor.process_update(update(2), work("other")))]
        try:
            await asyncio.wait_for(other.wait(), 1)
            self.assertEqual(order, ["first", "other"])
        finally:
            gate.set()
            await asyncio.gather(*tasks)
            await processor.drain()
            await processor.shutdown()
        self.assertEqual(order[2:], [str(i) for i in range(5)])
        self.assertFalse(processor._chats)
