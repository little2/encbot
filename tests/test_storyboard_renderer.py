"""Real FFmpeg/Range integration with a synthetic MP4 and fake MTProto transport."""
import asyncio
from datetime import datetime, timezone
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from PIL import Image
from telethon.tl.types import Document

from media_storyboard import StoryboardConfig, StoryboardService
from media_storyboard.vthumb import SourceInfo
from media_storyboard import vthumb


class ContactFrameProbeTests(unittest.TestCase):
    def test_fast_probe_precedes_input_and_needs_no_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'frame.jpg'

            def render(args, timeout):
                self.assertLess(args.index('-probesize'), args.index('-i'))
                self.assertEqual(args[args.index('-probesize') + 1], '262144')
                self.assertLessEqual(timeout, 10)
                Image.new('RGB', (16, 16), 'blue').save(output)

            with patch.object(vthumb, 'run_process', side_effect=render) as run:
                self.assertTrue(vthumb.extract_one_frame('source', 12, output, 20))
            run.assert_called_once()

    def test_fast_error_timeout_and_empty_output_fall_back_at_same_timestamp(self):
        for failure in ('error', 'timeout', 'empty'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'frame.jpg'
                calls = []

                def render(args, timeout):
                    calls.append(args)
                    if len(calls) == 1:
                        output.write_bytes(b'partial')
                        if failure == 'error':
                            raise subprocess.CalledProcessError(1, args)
                        if failure == 'timeout':
                            raise subprocess.TimeoutExpired(args, timeout)
                        return
                    self.assertNotIn('-probesize', args)
                    self.assertFalse(output.exists())
                    self.assertLessEqual(timeout, 20)
                    self.assertEqual(args[args.index('-ss') + 1], '12.000')
                    Image.new('RGB', (16, 16), 'blue').save(output)

                with patch.object(vthumb, 'run_process', side_effect=render):
                    self.assertTrue(vthumb.extract_one_frame('source', 12, output, 20))
                self.assertEqual(len(calls), 2)

    def test_fast_timeout_does_not_extend_total_frame_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'frame.jpg'
            with patch.object(vthumb, 'perf_counter', side_effect=[100, 100, 121]), \
                    patch.object(vthumb, 'run_process', side_effect=subprocess.TimeoutExpired('ffmpeg', 10)) as run:
                self.assertFalse(vthumb.extract_one_frame('source', 12, output, 20))
            run.assert_called_once()


class FirstFrameProbeTests(unittest.TestCase):
    def test_candidates_stop_at_first_valid_frame_or_fail_after_25(self):
        cases = [(['valid'], [15]), (['uniform', 'valid'], [15, 18]),
                 (['missing', 'uniform', 'valid'], [15, 18, 25]),
                 (['uniform', 'missing', 'uniform'], [15, 18, 25])]
        for outcomes, expected in cases:
            with self.subTest(outcomes=outcomes), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'frame.png'
                source = SourceInfo(url='video', filename='video.mp4', size=100)
                attempts = []

                def extract(source, output, *, timestamp, **kwargs):
                    self.assertFalse(output.exists())
                    kind = outcomes[len(attempts)]
                    attempts.append(timestamp)
                    if kind == 'missing':
                        raise RuntimeError('no frame')
                    image = Image.new('RGB', (64, 64), 'black')
                    if kind == 'valid':
                        image.paste('white', (0, 0, 32, 64))
                    image.save(output)

                with patch.object(StoryboardService, '_extract_preview_frame', side_effect=extract):
                    if 'valid' in outcomes:
                        self.assertEqual(StoryboardService._render_first_frame(
                            source, output, width=480, timeout=20), output)
                    else:
                        with self.assertRaisesRegex(RuntimeError, '15, 18 or 25'):
                            StoryboardService._render_first_frame(source, output, width=480, timeout=20)
                        self.assertFalse(output.exists())
                self.assertEqual(attempts, expected)

    def test_uniform_detection_rejects_dominant_color_with_small_overlay(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'frame.png'
            for overlay_width, expected in [(0, True), (4, True), (24, False)]:
                with self.subTest(overlay_width=overlay_width):
                    image = Image.new('RGB', (64, 64), (10, 12, 11))
                    image.paste('white', (0, 0, overlay_width, 64))
                    image.save(output)
                    self.assertEqual(StoryboardService._is_uniform_preview(output), expected)

    def test_candidates_share_deadline_and_reserve_time_for_later_attempts(self):
        with tempfile.TemporaryDirectory() as directory:
            source = SourceInfo(url='video', filename='video.mp4', size=100)
            output = Path(directory) / 'frame.png'
            with patch('media_storyboard.service.perf_counter', side_effect=[100, 100, 110, 120]), \
                    patch.object(StoryboardService, '_extract_preview_frame', side_effect=RuntimeError()) as extract:
                with self.assertRaisesRegex(RuntimeError, '15, 18 or 25'):
                    StoryboardService._render_first_frame(source, output, width=480, timeout=30)
            self.assertEqual([call.kwargs['timeout'] for call in extract.call_args_list], [10, 10, 10])

    def test_missing_frames_only_try_15_18_and_25(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'frame.png'
            source = SourceInfo(url='short.mp4', filename='short.mp4', size=100)
            with patch('media_storyboard.service.subprocess.run') as run:
                with self.assertRaisesRegex(RuntimeError, '15, 18 or 25'):
                    StoryboardService._render_first_frame(source, output, width=480, timeout=20)
            self.assertEqual([call.args[0][call.args[0].index('-ss') + 1] for call in run.call_args_list],
                             ['15.000', '15.000', '18.000', '18.000', '25.000', '25.000'])

    def test_fallback_does_not_extend_total_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'frame.png'
            source = SourceInfo(url='http://127.0.0.1/source', filename='video.mp4', size=100)
            with patch('media_storyboard.service.perf_counter', side_effect=[100, 121]), \
                    patch('media_storyboard.service.subprocess.run',
                          side_effect=subprocess.TimeoutExpired('ffmpeg', 10)) as run:
                with self.assertRaises(subprocess.TimeoutExpired):
                    StoryboardService._extract_preview_frame(source, output, width=480, timeout=20, timestamp=15)
            run.assert_called_once()

    def test_fast_probe_options_precede_input_and_succeed_without_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'frame.png'
            source = SourceInfo(url='http://127.0.0.1/source', filename='video.mp4', size=100)

            def render(args, **kwargs):
                self.assertEqual(args[args.index('-ss') + 1], '15.000')
                self.assertLess(args.index('-probesize'), args.index('-i'))
                self.assertEqual(args[args.index('-probesize') + 1], '262144')
                self.assertEqual(args[args.index('-analyzeduration') + 1], '500000')
                self.assertLessEqual(kwargs['timeout'], 10)
                Image.new('RGB', (16, 16)).save(output)

            with patch('media_storyboard.service.subprocess.run', side_effect=render) as run:
                StoryboardService._extract_preview_frame(source, output, width=480, timeout=20, timestamp=15)
            run.assert_called_once()

    def test_failed_timed_out_or_empty_fast_probe_retries_original_options(self):
        for failure in ('error', 'timeout', 'empty'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / 'frame.png'
                source = SourceInfo(url='http://127.0.0.1/source', filename='video.mp4', size=100)
                calls = []

                def render(args, **kwargs):
                    calls.append(args)
                    self.assertEqual(args[args.index('-ss') + 1], '15.000')
                    if len(calls) == 1:
                        output.write_bytes(b'partial' if failure != 'empty' else b'')
                        if failure == 'error':
                            raise subprocess.CalledProcessError(1, args)
                        if failure == 'timeout':
                            raise subprocess.TimeoutExpired(args, kwargs['timeout'])
                        return
                    self.assertNotIn('-probesize', args)
                    self.assertNotIn('-analyzeduration', args)
                    self.assertFalse(output.exists())
                    self.assertGreater(kwargs['timeout'], 0)
                    self.assertLessEqual(kwargs['timeout'], 20)
                    Image.new('RGB', (16, 16), 'red').save(output)

                with patch('media_storyboard.service.subprocess.run', side_effect=render):
                    StoryboardService._extract_preview_frame(source, output, width=480, timeout=20, timestamp=15)
                self.assertEqual(len(calls), 2)
                with Image.open(output) as image:
                    self.assertEqual(image.format, 'PNG')


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'requires FFmpeg')
class StoryboardRendererTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_uniform_15_and_18_second_frames_fall_back_to_25(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture, output = root / 'fallback.mp4', root / 'preview.png'
            await asyncio.to_thread(subprocess.run, [
                'ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                '-i', 'color=black:size=160x90:rate=1:duration=25[b];'
                      'testsrc2=size=160x90:rate=1:duration=2[t];[b][t]concat=n=2:v=1:a=0',
                '-c:v', 'mpeg4', str(fixture),
            ], check=True, capture_output=True)
            await asyncio.to_thread(
                StoryboardService._render_first_frame,
                SourceInfo(str(fixture), fixture.name, fixture.stat().st_size),
                output, width=480, timeout=30,
            )
            self.assertFalse(StoryboardService._is_uniform_preview(output))
            with Image.open(output) as image:
                self.assertEqual(image.size, (160, 90))

    async def test_frames_only_keeps_static_tiles_without_retries_or_text(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = root / 'static.mp4'
            output = root / 'sheet.jpg'
            await asyncio.to_thread(subprocess.run, [
                'ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                '-i', 'color=blue:size=640x360:rate=12:duration=2',
                '-c:v', 'mpeg4', '-movflags', '+faststart', str(fixture),
            ], check=True, capture_output=True)
            with patch.object(vthumb, 'run_process', wraps=vthumb.run_process) as run, \
                    patch.object(vthumb, 'load_font', side_effect=AssertionError('text is disabled')):
                await asyncio.to_thread(
                    vthumb.create_contact_sheet,
                    SourceInfo(str(fixture), fixture.name, fixture.stat().st_size), output,
                    count=4, cols=2, width=640, timeout=15, theme=vthumb.THEME_FRAMES_ONLY,
                )
            commands = [call.args[0] for call in run.call_args_list if call.args[0][0] == 'ffmpeg']
            self.assertEqual(len(commands), 4)
            for args in commands:
                self.assertEqual(args[args.index('-vf') + 1], "scale='min(iw,306)':-2")
            with Image.open(output) as image:
                self.assertEqual(image.format, 'JPEG')
                self.assertEqual(image.width, 640)
                # All four positions remain present even for an entirely static video.
                for x in (image.width // 4, image.width * 3 // 4):
                    for y in (image.height // 4, image.height * 3 // 4):
                        red, green, blue = image.convert('RGB').getpixel((x, y))
                        self.assertGreater(blue, 220)
                        self.assertLess(red, 25)
                        self.assertLess(green, 25)

    async def test_first_frame_fits_480_in_both_orientations_without_upscaling(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for source_size, expected_size in [('960x540', (480, 270)),
                                               ('640x960', (320, 480)),
                                               ('160x90', (160, 90))]:
                with self.subTest(source_size=source_size):
                    fixture = root / f'{source_size}.mp4'
                    output = root / f'{source_size}.png'
                    await asyncio.to_thread(subprocess.run, [
                        'ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                        '-i', f'testsrc2=size={source_size}:rate=1:duration=16',
                        '-c:v', 'mpeg4', str(fixture),
                    ], check=True, capture_output=True)
                    await asyncio.to_thread(
                        StoryboardService._render_first_frame,
                        SourceInfo(url=str(fixture), filename=fixture.name, size=fixture.stat().st_size),
                        output, width=1280, timeout=15,
                    )
                    with Image.open(output) as image:
                        self.assertEqual(image.size, expected_size)

    async def test_real_range_reader_and_renderer_then_offline_cache_hit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = root / 'fixture.mp4'
            await asyncio.to_thread(subprocess.run, [
                'ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
                '-i', 'color=red:size=320x180:rate=12:duration=1[r];'
                      'color=blue:size=320x180:rate=12:duration=15[b];'
                      '[r][b]concat=n=2:v=1:a=0,drawbox=x=160:y=0:w=160:h=180:color=green:t=fill',
                '-t', '16', '-c:v', 'mpeg4',
                '-movflags', '+faststart', str(fixture),
            ], check=True, capture_output=True)
            data = fixture.read_bytes()
            message = SimpleNamespace(
                document=Document(id=123, access_hash=456, file_reference=b'ref',
                                  date=datetime.now(timezone.utc), mime_type='video/mp4',
                                  size=len(data), dc_id=2, attributes=[]),
                file=SimpleNamespace(size=len(data), name='fixture.mp4', mime_type='video/mp4'),
                video=True,
            )
            offsets = []
            async def iter_download(media, **kwargs):
                self.assertIs(media, message.document)
                offsets.append(kwargs['offset'])
                self.assertEqual(kwargs['offset'] % (512 * 1024), 0)
                self.assertEqual(kwargs['limit'], 1)
                start = kwargs['offset']
                yield data[start:start + kwargs['chunk_size']]
            client = SimpleNamespace(get_messages=AsyncMock(return_value=message), iter_download=iter_download)
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
                port = probe.getsockname()[1]
            service = StoryboardService(client, StoryboardConfig(
                cache_dir=root / 'cache', range_port=port, max_concurrent_jobs=1, ffmpeg_timeout=15,
            ))
            try:
                result = await service.generate_from_storage(-100, 5, file_unique_id='synthetic',
                                                              count=4, cols=2, width=640)
                with Image.open(result.path) as image:
                    self.assertEqual(image.format, 'PNG')
                    self.assertEqual(image.width, 640)
                jpeg = await service.generate_from_storage(
                    -100, 5, file_unique_id='synthetic', count=4, cols=2, width=640, theme='frames_only',
                )
                self.assertEqual(jpeg.path.suffix, '.jpg')
                with Image.open(jpeg.path) as image:
                    self.assertEqual(image.format, 'JPEG')
                cached_jpeg = await service.get_cached_result(
                    file_unique_id='synthetic', count=4, cols=2, width=640, theme='frames_only',
                )
                self.assertEqual(cached_jpeg.path, jpeg.path)
                self.assertGreater(result.fetched_bytes, 0)
                self.assertTrue(offsets)
                first = await service.generate_from_storage(
                    -100, 5, file_unique_id='synthetic', count=1, cols=1, width=640,
                    first_frame_only=True,
                )
                self.assertNotEqual(first.cache_key, result.cache_key)
                self.assertFalse(first.cache_hit)
                with Image.open(first.path) as image:
                    self.assertEqual(image.format, 'PNG')
                    self.assertEqual(image.size, (320, 180))
                    # The opening second is red; second 15 is blue. No sheet header.
                    for position in [(0, 0), (80, 90), (150, 179)]:
                        red, green, blue = image.convert('RGB').getpixel(position)
                        self.assertLess(red, 15)
                        self.assertLess(green, 15)
                        self.assertGreater(blue, 240)
                client.get_messages.side_effect = AssertionError('cache hit must not contact Telegram')
                cached_first = await service.get_cached_result(
                    file_unique_id='synthetic', count=1, cols=1, width=640, first_frame_only=True,
                )
                self.assertEqual(cached_first.path, first.path)
                cached_first = await service.generate_from_storage(
                    -100, 5, file_unique_id='synthetic', count=1, cols=1, width=640,
                    first_frame_only=True,
                )
                self.assertTrue(cached_first.cache_hit)
                self.assertEqual(cached_first.fetched_bytes, 0)
                second = await service.generate_from_storage(-100, 5, file_unique_id='synthetic',
                                                              count=4, cols=2, width=640)
                self.assertTrue(second.cache_hit)
                self.assertEqual(second.fetched_bytes, 0)
                self.assertEqual(second.path, result.path)
                self.assertFalse(service.range_server.registrations)
                # Only the deliberately generated fixture, never a downloaded source file.
                self.assertEqual(list(root.rglob('*.mp4')), [fixture])
                print(f'STORYBOARD synthetic MP4: source={len(data)} fetched={result.fetched_bytes} cache_hit_fetched=0')
            finally:
                await service.stop()
