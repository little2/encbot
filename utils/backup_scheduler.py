"""Bound backup work while reserving capacity and priority for interactive recovery."""
import asyncio
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass


@dataclass
class _Waiter:
    future: asyncio.Future
    foreground: bool
    granted: bool = False


class BackupScheduler:
    def __init__(self, max_active=2, foreground_burst=5):
        if max_active < 2 or foreground_burst < 1:
            raise ValueError("Need at least two slots and a positive foreground burst")
        self._max_active = max_active
        self._burst = foreground_burst
        self._foreground = deque()
        self._background = deque()
        self._active_foreground = 0
        self._active_background = 0
        self._foreground_streak = 0

    def foreground(self):
        return self._slot(True)

    def background(self):
        return self._slot(False)

    @asynccontextmanager
    async def _slot(self, foreground):
        waiter = _Waiter(asyncio.get_running_loop().create_future(), foreground)
        queue = self._foreground if foreground else self._background
        queue.append(waiter)
        self._dispatch()
        try:
            await waiter.future
        except BaseException:
            if waiter.granted:
                self._release(foreground)
            else:
                if waiter in queue:
                    queue.remove(waiter)
                self._dispatch()
            raise
        try:
            yield
        finally:
            self._release(foreground)

    def _release(self, foreground):
        if foreground:
            self._active_foreground -= 1
        else:
            self._active_background -= 1
        self._dispatch()

    def _dispatch(self):
        while self._active_foreground + self._active_background < self._max_active:
            background_allowed = (
                self._background and self._active_background == 0
                and (self._active_foreground == 0 or self._foreground_streak >= self._burst)
            )
            if self._foreground and (self._foreground_streak < self._burst or not background_allowed):
                waiter = self._foreground.popleft()
            elif background_allowed:
                waiter = self._background.popleft()
            else:
                return
            if waiter.future.cancelled():
                # No slot was granted; the cancelled caller only needs to leave its queue.
                continue
            waiter.granted = True
            if waiter.foreground:
                self._active_foreground += 1
                self._foreground_streak = min(self._burst, self._foreground_streak + 1)
            else:
                self._active_background += 1
                self._foreground_streak = 0
            waiter.future.set_result(None)
