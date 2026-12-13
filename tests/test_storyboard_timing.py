import asyncio
from contextvars import copy_context
from concurrent.futures import ThreadPoolExecutor
import logging
import unittest
from unittest.mock import patch

from media_storyboard.timing import get_logger, stage_timer, log_telegram_timing


class StoryboardTimingTests(unittest.TestCase):
    def test_default_info_logging_and_elapsed_time(self):
        self.assertTrue(get_logger('test').isEnabledFor(logging.INFO))
        with self.assertLogs('storyboard', level='INFO') as logs:
            with patch('media_storyboard.timing.perf_counter', side_effect=[10, 12.345]):
                with stage_timer('等待投稿分镜', file_unique_id='uid'):
                    pass
        self.assertEqual(len(logs.output), 1)
        self.assertIn('完成 stage=等待投稿分镜 file_unique_id=uid', logs.output[0])
        self.assertIn('elapsed_s=2.345 outcome=成功', logs.output[-1])

    def test_internal_stages_and_http_details_are_debug_only(self):
        with self.assertNoLogs('storyboard', level='INFO'):
            for stage in ('视频探测', '批量抽帧', '首帧快速探测与抽取'):
                with stage_timer(stage, file_unique_id='uid'):
                    pass
            for event in ('HTTP阶段', 'HTTP汇总', '完成'):
                for outcome in ('成功', '失败', '取消'):
                    log_telegram_timing(event, stage='限流等待', elapsed_s=1, outcome=outcome)
            for stage in ('单帧抽取', '快速探测抽帧'):
                with self.assertRaises(ValueError):
                    with stage_timer(stage, file_unique_id='uid'):
                        raise ValueError('fallback will handle this')

    def test_retry_remains_visible(self):
        with self.assertLogs('storyboard', level='INFO') as logs:
            log_telegram_timing('重试', attempt=2)
        self.assertEqual(len(logs.output), 1)

    def test_failure_and_cancellation_are_logged_and_propagated(self):
        for error, outcome in [(ValueError('invalid'), '失败'), (asyncio.CancelledError(), '取消')]:
            with self.subTest(outcome=outcome), self.assertLogs('storyboard', level='INFO') as logs:
                with self.assertRaises(type(error)):
                    with stage_timer('上传投稿预览', file_unique_id='uid'):
                        raise error
            self.assertIn(f'outcome={outcome}', logs.output[-1])
            self.assertIn('elapsed_s=', logs.output[-1])

    def test_parallel_frame_context_retains_video_id_and_resets_afterward(self):
        def worker():
            with stage_timer('单帧抽取'):
                pass

        with self.assertLogs('storyboard', level='DEBUG') as logs:
            with stage_timer('FFmpeg执行', file_unique_id='video-uid'):
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pool.submit(copy_context().run, worker).result()
            with stage_timer('后续任务'):
                pass
        frame_logs = [line for line in logs.output if 'stage=单帧抽取' in line]
        self.assertEqual(len(frame_logs), 2)
        self.assertTrue(all('file_unique_id=video-uid' in line for line in frame_logs))
        self.assertIn('file_unique_id=-', logs.output[-1])
