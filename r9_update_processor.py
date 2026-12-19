"""Bounded PTB update concurrency with per-chat ordering."""

import asyncio
import logging
import time

from telegram.ext import SimpleUpdateProcessor

logger = logging.getLogger(__name__)

class ChatSerialUpdateProcessor(SimpleUpdateProcessor):
    """Run independent chats concurrently while preserving order within a chat."""

    def __init__(self, max_concurrent_updates):
        super().__init__(max_concurrent_updates)
        self._chat_locks = {}

    @staticmethod
    def _key(update):
        chat = getattr(update, "effective_chat", None)
        chat_id = getattr(chat, "id", None)
        if chat_id is not None:
            return "chat", int(chat_id)
        user = getattr(update, "effective_user", None)
        user_id = getattr(user, "id", None)
        return ("user", int(user_id)) if user_id is not None else ("global", 0)

    async def process_update(self, update, coroutine):
        # PTB's process_update acquires its global semaphore. Wait for our
        # chat turn first, so one busy chat cannot occupy every worker slot.
        received = time.monotonic()
        key = self._key(update)
        entry = self._chat_locks.get(key)
        if entry is None:
            entry = [self._new_lock(), 0]
            self._chat_locks[key] = entry
        entry[1] += 1
        handed_off = False
        try:
            async with entry[0]:
                chat_ready = time.monotonic()
                async def measured():
                    started = time.monotonic()
                    try:
                        await coroutine
                    finally:
                        logger.info("update_timing update_id=%s chat_wait_ms=%.1f worker_wait_ms=%.1f execution_ms=%.1f total_ms=%.1f",
                                    getattr(update, "update_id", None),
                                    (chat_ready - received) * 1000, (started - chat_ready) * 1000,
                                    (time.monotonic() - started) * 1000,
                                    (time.monotonic() - received) * 1000)
                wrapped = measured()
                try:
                    await super().process_update(update, wrapped)
                    handed_off = True
                finally:
                    # A cancellation while waiting for PTB's semaphore leaves
                    # both coroutine objects unconsumed.
                    wrapped.close()
        finally:
            if not handed_off:
                coroutine.close()
            entry[1] -= 1
            if not entry[1]:
                self._chat_locks.pop(key, None)

    @staticmethod
    def _new_lock():
        return asyncio.Lock()
