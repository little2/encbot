"""Async locks that allow nested acquisition by the same task."""
import asyncio


class TaskReentrantLock:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._owner = None
        self._depth = 0

    async def __aenter__(self):
        task = asyncio.current_task()
        if self._owner is not task:
            await self._lock.acquire()
            self._owner = task
        self._depth += 1
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        if self._owner is not asyncio.current_task():
            raise RuntimeError("Only the owning task can release this lock")
        self._depth -= 1
        if self._depth == 0:
            self._owner = None
            self._lock.release()
