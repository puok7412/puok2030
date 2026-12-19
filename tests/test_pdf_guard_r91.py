import asyncio
import threading
import unittest

import pdf_guard


class PdfGuardTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_job_does_not_allow_overlapping_mupdf_work(self):
        entered, release, second_started = threading.Event(), threading.Event(), threading.Event()
        def first():
            entered.set()
            release.wait(3)
        def second():
            second_started.set()
        first_task = asyncio.create_task(pdf_guard.run(first))
        await asyncio.to_thread(entered.wait, 2)
        first_task.cancel()
        second_task = asyncio.create_task(pdf_guard.run(second))
        await asyncio.sleep(.05)
        self.assertFalse(second_started.is_set())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await first_task
        await second_task
        self.assertTrue(second_started.is_set())
