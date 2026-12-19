"""Bounded PTB update concurrency with per-chat ordering."""

from telegram.ext import SimpleUpdateProcessor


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

    async def do_process_update(self, update, coroutine):
        key = self._key(update)
        entry = self._chat_locks.get(key)
        if entry is None:
            entry = [self._new_lock(), 0]
            self._chat_locks[key] = entry
        entry[1] += 1
        try:
            async with entry[0]:
                await coroutine
        finally:
            entry[1] -= 1
            if not entry[1]:
                self._chat_locks.pop(key, None)

    @staticmethod
    def _new_lock():
        import asyncio

        return asyncio.Lock()
