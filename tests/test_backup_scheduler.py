import asyncio
import unittest

from utils.backup_scheduler import BackupScheduler


class BackupSchedulerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tasks = []
        self.events = []

    async def asyncTearDown(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def start(self, scheduler, name, foreground):
        entered, release = asyncio.Event(), asyncio.Event()

        async def run():
            async with (scheduler.foreground() if foreground else scheduler.background()):
                self.events.append(name)
                entered.set()
                await release.wait()

        task = asyncio.create_task(run())
        self.tasks.append(task)
        await asyncio.sleep(0)
        return task, entered, release

    async def test_slow_background_reserves_a_slot_for_foreground(self):
        scheduler = BackupScheduler()
        background, bg_entered, bg_release = await self.start(scheduler, 'background', False)
        await asyncio.wait_for(bg_entered.wait(), 1)
        foreground, entered, release = await self.start(scheduler, 'foreground', True)
        await asyncio.wait_for(entered.wait(), 1)
        self.assertFalse(background.done())
        release.set()
        await foreground
        bg_release.set()
        await background

    async def test_foreground_overtakes_waiting_background(self):
        scheduler = BackupScheduler()
        first, _, release_first = await self.start(scheduler, 'first', True)
        second, _, release_second = await self.start(scheduler, 'second', True)
        background, bg_entered, bg_release = await self.start(scheduler, 'background', False)
        foreground, fg_entered, fg_release = await self.start(scheduler, 'foreground', True)
        release_first.set()
        await asyncio.wait_for(fg_entered.wait(), 1)
        self.assertFalse(bg_entered.is_set())
        release_second.set()
        fg_release.set()
        await asyncio.gather(first, second, foreground)
        await asyncio.wait_for(bg_entered.wait(), 1)
        bg_release.set()
        await background
        self.assertEqual(self.events, ['first', 'second', 'foreground', 'background'])

    async def test_background_gets_a_turn_after_foreground_burst(self):
        scheduler = BackupScheduler(foreground_burst=2)
        first, _, release_first = await self.start(scheduler, 'first', True)
        second, _, release_second = await self.start(scheduler, 'second', True)
        background, bg_entered, bg_release = await self.start(scheduler, 'background', False)
        foreground, fg_entered, fg_release = await self.start(scheduler, 'foreground', True)
        release_first.set()
        await asyncio.wait_for(bg_entered.wait(), 1)
        self.assertFalse(fg_entered.is_set())
        release_second.set()
        await asyncio.wait_for(fg_entered.wait(), 1)
        bg_release.set()
        fg_release.set()
        await asyncio.gather(first, second, background, foreground)

    async def test_only_one_background_job_is_active(self):
        scheduler = BackupScheduler()
        first, _, release_first = await self.start(scheduler, 'first', False)
        second, entered_second, release_second = await self.start(scheduler, 'second', False)
        self.assertFalse(entered_second.is_set())
        release_first.set()
        await asyncio.wait_for(entered_second.wait(), 1)
        release_second.set()
        await asyncio.gather(first, second)

    async def test_cancelled_waiter_does_not_block_following_work(self):
        scheduler = BackupScheduler()
        first, _, release_first = await self.start(scheduler, 'first', True)
        second, _, release_second = await self.start(scheduler, 'second', True)
        cancelled, _, _ = await self.start(scheduler, 'cancelled', True)
        cancelled.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await cancelled
        following, entered, release = await self.start(scheduler, 'following', True)
        release_first.set()
        await asyncio.wait_for(entered.wait(), 1)
        release_second.set()
        release.set()
        await asyncio.gather(first, second, following)

    async def test_cancellation_after_slot_grant_returns_capacity(self):
        scheduler = BackupScheduler()
        async with scheduler.foreground(), scheduler.foreground():
            task = asyncio.create_task(self.acquire_once(scheduler))
            self.tasks.append(task)
            await asyncio.sleep(0)
        # Cancellation can race with dispatch granting the waiting task its slot.
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        async with scheduler.foreground(), scheduler.foreground():
            pass

    @staticmethod
    async def acquire_once(scheduler):
        async with scheduler.foreground():
            pass
