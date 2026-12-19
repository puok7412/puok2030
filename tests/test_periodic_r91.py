import asyncio
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from bot_reports import DailyProtectionReports
from protection_console import ProtectionConsole


class PeriodicTests(unittest.IsolatedAsyncioTestCase):
    async def test_console_and_daily_skip_overlapping_work(self):
        host = {"_release_locked": lambda: False}
        protection = SimpleNamespace(h=host)
        console = ProtectionConsole(protection)
        await console.lock.acquire()
        await console.tick(SimpleNamespace())
        console.lock.release()
        daily = DailyProtectionReports(host, protection)
        daily.deliver = AsyncMock()
        await daily.lock.acquire()
        await daily.run(SimpleNamespace(bot=object()))
        daily.lock.release()
        daily.deliver.assert_not_awaited()
