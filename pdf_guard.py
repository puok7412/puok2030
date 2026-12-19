"""Serialize short in-process MuPDF jobs; security PDFs use a subprocess."""
import asyncio
import functools

_lock = asyncio.Lock()


async def run(fn, *args, **kwargs):
    await asyncio.wait_for(_lock.acquire(), timeout=3)
    try:
        task = asyncio.create_task(asyncio.to_thread(functools.partial(fn, *args, **kwargs)))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # A cancelled thread is still running and must retain its guard.
            await task
            raise
    finally:
        _lock.release()
