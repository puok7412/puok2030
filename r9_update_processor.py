"""PTB-supported bounded dispatcher with FIFO ordering for each chat."""
import asyncio
from collections import deque, OrderedDict
import logging
import time
from telegram.ext import SimpleUpdateProcessor

logger = logging.getLogger(__name__)


class ChatSerialUpdateProcessor(SimpleUpdateProcessor):
    def __init__(self, max_concurrent_updates, capacity=256):
        super().__init__(max_concurrent_updates)
        self.capacity = capacity
        self._admitted = {}
        self._chats = {}
        self._ready = asyncio.Queue()
        self._workers = []
        self._pending = 0
        self._drained = asyncio.Event()
        self._drained.set()
        self._ack_slots = asyncio.Semaphore(2)
        self._ack_tasks = set()
        self._acked = set()
        self._claims = set()
        self._recent_claims = OrderedDict()

    @staticmethod
    def _key(update):
        chat = getattr(update, "effective_chat", None)
        cid = getattr(chat, "id", None)
        if cid is not None:
            return ("chat", int(cid))
        user = getattr(update, "effective_user", None)
        uid = getattr(user, "id", None)
        return ("user", int(uid)) if uid is not None else ("global", 0)

    def admit(self, update, received_at):
        if id(update) in self._admitted:
            return True
        if len(self._admitted) >= self.capacity:
            return False
        self._admitted[id(update)] = received_at
        return True

    def release(self, update):
        self._admitted.pop(id(update), None)

    def was_acknowledged(self, query_id):
        return query_id in self._acked

    @staticmethod
    def _claim(update):
        query = getattr(update, "callback_query", None)
        data = getattr(query, "data", None)
        if not isinstance(data, str):
            return None
        parts = data.split(":")
        # Only one-shot decisions; navigation and selection buttons remain repeatable.
        if len(parts) < 2 or parts[0] != "protect" or not (
                parts[1] in ("casebatch_apply", "histbatch_apply", "decision", "resume", "ca")
                or len(parts) >= 4 and parts[1] == "reports" and parts[3] == "confirm"):
            return None
        user = getattr(getattr(query, "from_user", None), "id", None)
        message = getattr(query, "message", None)
        return (user, getattr(message, "chat_id", None), getattr(message, "message_id", None), data)

    async def _ack(self, query):
        async def send():
            async with self._ack_slots:
                await query.answer()
        try:
            await asyncio.wait_for(send(), timeout=2)
            self._acked.add(query.id)
        except Exception as exc:
            logger.info("callback_initial_ack result=unavailable error=%s", type(exc).__name__)

    async def initialize(self):
        if not self._workers:
            self._workers = [asyncio.create_task(self._worker(), name=f"ok_update_worker_{i}")
                             for i in range(self.max_concurrent_updates)]

    async def do_process_update(self, update, coroutine):
        """PTB's semaphore is held only while placing work in our scheduler."""
        key = self._key(update)
        query = getattr(update, "callback_query", None)
        data = getattr(query, "data", "")
        ack = asyncio.create_task(self._ack(query)) if isinstance(data, str) and data.startswith("protect:") else None
        if ack:
            self._ack_tasks.add(ack)
            ack.add_done_callback(self._ack_tasks.discard)
        claim = self._claim(update)
        if claim is not None and (claim in self._claims or self._recent_claims.get(claim, 0) > time.monotonic()):
            if ack:
                def finish_duplicate(_task):
                    self._acked.discard(query.id)
                    self.release(update)
                ack.add_done_callback(finish_duplicate)
            else:
                self.release(update)
            coroutine.close()
            logger.info("update_duplicate_ignored update_id=%s", getattr(update, "update_id", None))
            return
        if claim is not None:
            self._claims.add(claim)
        received = self._admitted.get(id(update), time.perf_counter())
        self._pending += 1
        self._drained.clear()
        entry = self._chats.get(key)
        if entry is None:
            entry = self._chats[key] = deque()
            self._ready.put_nowait(key)
        entry.append((update, coroutine, received, ack, claim))

    async def _worker(self):
        while True:
            key = await self._ready.get()
            update, coroutine, received, ack, claim = self._chats[key].popleft()
            started = time.perf_counter()
            try:
                if ack and not ack.done():
                    ack.cancel()
                    await asyncio.gather(ack, return_exceptions=True)
                await coroutine
            except asyncio.CancelledError:
                coroutine.close()
                raise
            except Exception:
                logger.exception("update_dispatch_failed update_id=%s", getattr(update, "update_id", None))
            finally:
                query = getattr(update, "callback_query", None)
                if query:
                    self._acked.discard(getattr(query, "id", None))
                if claim is not None:
                    self._claims.discard(claim)
                    self._recent_claims[claim] = time.monotonic() + 2
                    self._recent_claims.move_to_end(claim)
                    while len(self._recent_claims) > self.capacity:
                        self._recent_claims.popitem(last=False)
                self.release(update)
                self._pending -= 1
                if self._chats[key]:
                    self._ready.put_nowait(key)
                else:
                    del self._chats[key]
                self._ready.task_done()
                logger.info("update_timing update_id=%s wait_ms=%.1f execution_ms=%.1f total_ms=%.1f",
                            getattr(update, "update_id", None), (started-received)*1000,
                            (time.perf_counter()-started)*1000, (time.perf_counter()-received)*1000)
                if not self._pending:
                    self._drained.set()

    async def drain(self):
        await self._drained.wait()

    async def shutdown(self):
        await self.drain()
        await asyncio.gather(*tuple(self._ack_tasks), return_exceptions=True)
        for worker in self._workers:
            worker.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        self._acked.clear()
        self._claims.clear()
        self._recent_claims.clear()
